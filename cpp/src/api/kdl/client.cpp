#include "api/kdl/client.hpp"
#include "misc/http.hpp"
#include "misc/netlog.hpp"
#include "nlohmann/json.hpp"

#include <cassert>
#include <utility>

namespace kdl {

using json = nlohmann::json;

Client::Client(std::string id, std::string key) : id_(std::move(id)), key_(std::move(key)) { assert(!id_.empty() && !key_.empty()); }

Client::Client() : Client(kSecretId, kSecretKey) {}

std::nullopt_t Client::fail(std::string why) {
  netlog::fail("kdl", kHost, why);
  why_ = std::move(why);
  return std::nullopt;
}

// 回包 {"code": 0, "data": {"proxy_list": ["ip:port,可用秒"], 余量, …}}; code ≠ 0 = 提不出 (msg 是原因).
//   可用秒 = 该 IP 自提取起的实际可用时长 (固定时长 / 浮动时长的订单都照它); 余量 = order_left_count (按IP付费) / today_left_count (包月集中提取) / 都没有 (均匀提取) = -1
std::optional<Got> Client::extract() {
  const misc::http::Res r = misc::http::Conn(kHost, true).send({.target = "/api/getdps/?secret_id=" + id_ + "&signature=" + key_ + "&num=1&format=json&f_et=1", .timeout = kTimeoutSeconds});
  if (!r.ok())
    return fail(r.why);
  if (r.status != 200)
    return fail("HTTP " + std::to_string(r.status) + " " + netlog::clip(r.body));
  const json j = json::parse(r.body, nullptr, false);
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
