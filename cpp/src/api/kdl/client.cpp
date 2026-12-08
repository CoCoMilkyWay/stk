#include "api/kdl/client.hpp"
#include "misc/netlog.hpp"
#include "nlohmann/json.hpp"

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <openssl/ssl.h>

#include <cassert>
#include <chrono>
#include <utility>

namespace kdl {

namespace beast = boost::beast;
namespace http = boost::beast::http;
namespace ssl = boost::asio::ssl;
using tcp = boost::asio::ip::tcp;
using json = nlohmann::json;

namespace {

// 共用的 TLS 上下文 (CA 证书只读一次; 建好后多线程只读)
ssl::context &tls() {
  static ssl::context c = [] {
    ssl::context x(ssl::context::tls_client);
    x.set_default_verify_paths();
    x.set_verify_mode(ssl::verify_peer);
    return x;
  }();
  return c;
}

} // namespace

Client::Client(std::string id, std::string key) : id_(std::move(id)), key_(std::move(key)) { assert(!id_.empty() && !key_.empty()); }

Client::Client() : Client(kSecretId, kSecretKey) {}

std::nullopt_t Client::fail(std::string why) {
  netlog::fail("kdl", kHost, why);
  why_ = std::move(why);
  return std::nullopt;
}

std::optional<std::string> Client::get(const std::string &target) {
  boost::asio::io_context ioc;
  ssl::stream<beast::tcp_stream> s(ioc, tls());
  [[maybe_unused]] const long sni = SSL_set_tlsext_host_name(s.native_handle(), const_cast<char *>(kHost));
  assert(sni == 1);
  s.set_verify_callback(ssl::host_name_verification(kHost));
  const std::chrono::steady_clock::time_point until = std::chrono::steady_clock::now() + std::chrono::seconds(kTimeoutSeconds);
  // 一步异步操作跑到完 (同 sina::Client::fetch): 到 until 未完 tcp_stream 即关连接, 以 timeout 错完成
  const auto step = [&](auto &&start) {
    beast::error_code ec;
    bool done = false;
    beast::get_lowest_layer(s).expires_at(until);
    start([&](beast::error_code e, auto &&...) { ec = e, done = true; });
    ioc.restart();
    while (!done)
      ioc.run_one();
    return ec;
  };
  beast::error_code ec;
  const tcp::resolver::results_type eps = tcp::resolver(ioc).resolve(kHost, "443", ec);
  if (!ec)
    ec = step([&](auto h) { beast::get_lowest_layer(s).async_connect(eps, h); });
  if (!ec)
    ec = step([&](auto h) { s.async_handshake(ssl::stream_base::client, h); });
  http::request<http::empty_body> req{http::verb::get, target, 11};
  req.set(http::field::host, kHost);
  req.set(http::field::user_agent, "Mozilla/5.0");
  beast::flat_buffer buf;
  http::response<http::string_body> res;
  if (!ec)
    ec = step([&](auto h) { http::async_write(s, req, h); });
  if (!ec)
    ec = step([&](auto h) { http::async_read(s, buf, res, h); });
  if (ec)
    return fail(ec.message());
  if (res.result() != http::status::ok)
    return fail("HTTP " + std::to_string(res.result_int()) + " " + netlog::clip(res.body()));
  return std::move(res.body());
}

// 回包 {"code": 0, "data": {"proxy_list": ["ip:port,可用秒"], 余量, …}}; code ≠ 0 = 提不出 (msg 是原因).
//   可用秒 = 该 IP 自提取起的实际可用时长 (固定时长 / 浮动时长的订单都照它); 余量 = order_left_count (按IP付费) / today_left_count (包月集中提取) / 都没有 (均匀提取) = -1
std::optional<Got> Client::extract() {
  const std::optional<std::string> b = get("/api/getdps/?secret_id=" + id_ + "&signature=" + key_ + "&num=1&format=json&f_et=1");
  if (!b)
    return std::nullopt;
  const json j = json::parse(*b, nullptr, false);
  assert(!j.is_discarded() && j.is_object() && j.contains("code") && "kdl: getdps 回包不是 {code, …}");
  if (const int code = j["code"].get<int>(); code != 0)
    return fail("getdps code " + std::to_string(code) + ": " + netlog::clip(j.value("msg", "")));
  const json &d = j.at("data");
  const json &list = d.at("proxy_list");
  assert(list.is_array() && list.size() == 1u && "kdl: getdps 提一个却回了别的个数");
  const std::string e = list[0].get<std::string>();
  const size_t c = e.find(','), colon = e.find(':');
  assert(colon != std::string::npos && c != std::string::npos && colon < c && "kdl: 提取结果不是 ip:port,可用秒");
  const int secs = std::stoi(e.substr(c + 1));
  assert(secs > 0);
  return Got{e.substr(0, c), secs, d.contains("order_left_count") ? d["order_left_count"].get<int>() : d.value("today_left_count", -1)};
}

} // namespace kdl
