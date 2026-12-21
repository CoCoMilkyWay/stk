#include "lib/base/net/Http.hpp"
#include "lib/base/net/NetLog.hpp"

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <dlfcn.h>
#include <openssl/tls1.h>
#include <zlib.h>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <thread>

namespace base::http {

namespace beast = boost::beast;
namespace bh = boost::beast::http;
namespace asio = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = asio::ip::tcp;
using Clock = std::chrono::steady_clock;

namespace {

// 全部连接共用的 TLS 上下文 (CA 证书只读一次; 建好后多线程只读)
ssl::context &tls_ctx() {
  static ssl::context c = [] {
    Dl_info i{};
    [[maybe_unused]] const bool own_crypto =
        dladdr(dlsym(RTLD_DEFAULT, "X509_STORE_CTX_get_ex_data"), &i) != 0 && std::string_view(i.dli_fname).find("libcrypto") != std::string_view::npos;
    assert(own_crypto && "OpenSSL 符号被别的库抢占: 须先链 OpenSSL 再链 arrow");
    ssl::context x(ssl::context::tls_client);
    x.set_default_verify_paths();
    x.set_verify_mode(ssl::verify_peer);
    return x;
  }();
  return c;
}

// 解不开 (回包截断 / 坏) → 空
std::optional<std::string> gunzip(const std::string &in) {
  z_stream zs{};
  [[maybe_unused]] const int init = inflateInit2(&zs, 16 + MAX_WBITS);
  assert(init == Z_OK);
  zs.next_in = reinterpret_cast<Bytef *>(const_cast<char *>(in.data()));
  zs.avail_in = static_cast<uInt>(in.size());
  std::string out;
  int rc = Z_OK;
  while (rc != Z_STREAM_END) {
    const size_t at = out.size();
    out.resize(at + std::max<size_t>(in.size() * 4, 1 << 16));
    zs.next_out = reinterpret_cast<Bytef *>(out.data() + at);
    zs.avail_out = static_cast<uInt>(out.size() - at);
    rc = inflate(&zs, Z_NO_FLUSH);
    out.resize(out.size() - zs.avail_out);
    if (rc != Z_OK && rc != Z_STREAM_END) {
      inflateEnd(&zs);
      return std::nullopt;
    }
  }
  inflateEnd(&zs);
  return out;
}

} // namespace

struct Conn::Impl {
  const std::string host;
  const bool tls;
  const std::atomic<bool> *const cancel;
  asio::io_context ioc;
  std::optional<beast::tcp_stream> raw;
  std::optional<ssl::stream<beast::tcp_stream &>> sec; // tls: 套在 raw 上
  Clock::time_point until{}, used{};                   // 本步截止 / 连接末次收齐回包 (复用判闲置)
  beast::error_code ec;                                // 末步的错

  Impl(std::string h, bool t, const std::atomic<bool> *c) : host(std::move(h)), tls(t), cancel(c) {}
  ~Impl() { close(); }

  void close() {
    sec.reset();
    if (!raw)
      return;
    beast::error_code e;
    [[maybe_unused]] auto r = raw->socket().shutdown(tcp::socket::shutdown_both, e);
    raw.reset();
  }

  // 一步异步操作跑到完: 到 until 未完 tcp_stream 即关连接 (timeout 错); 取消旗置了即撤
  template <class Start>
  Err step(Start &&start, Err kind, std::string &why) {
    bool done = false, cancelled = false;
    raw->expires_at(until);
    start([&](beast::error_code e, auto &&...) { ec = e, done = true; });
    ioc.restart();
    while (!done) {
      ioc.run_for(std::chrono::milliseconds(kTickMs));
      if (!done && !cancelled && cancel && cancel->load(std::memory_order_relaxed))
        cancelled = true, raw->cancel();
    }
    if (cancelled)
      return Err::Cancel;
    if (ec)
      why = ec.message();
    return ec ? kind : Err::None;
  }
  // 请求发出后的一步 (TLS 层 / 裸连接): op(stream, handler)
  template <class Op>
  Err rw(Op &&op, std::string &why) {
    return sec ? step([&](auto h) { op(*sec, h); }, Err::Lost, why) : step([&](auto h) { op(*raw, h); }, Err::Lost, why);
  }

  // 连上 (经代理 = 连代理; TLS 目标先开隧道) 并握手. 代理拒绝隧道 = r.status (None)
  Err dial(const std::optional<Proxy> &via, Res &r) {
    raw.emplace(ioc);
    beast::error_code e;
    const tcp::resolver::results_type eps = tcp::resolver(ioc).resolve(via ? via->host : host, std::to_string(via ? via->port : tls ? 443
                                                                                                                                    : 80),
                                                                       e);
    if (e) {
      r.why = e.message();
      return Err::Unsent;
    }
    if (const Err x = step([&](auto h) { raw->async_connect(eps, h); }, Err::Unsent, r.why); x != Err::None || !tls)
      return x;
    if (via) {
      const std::string target = host + ":443";
      bh::request<bh::empty_body> req{bh::verb::connect, target, 11};
      req.set(bh::field::host, target);
      if (!via->auth.empty())
        req.set(bh::field::proxy_authorization, via->auth);
      beast::flat_buffer buf;
      bh::response_parser<bh::empty_body> p;
      p.skip(true);
      if (const Err x = step([&](auto h) { bh::async_write(*raw, req, h); }, Err::Unsent, r.why); x != Err::None)
        return x;
      if (const Err x = step([&](auto h) { bh::async_read_header(*raw, buf, p, h); }, Err::Unsent, r.why); x != Err::None)
        return x;
      if (p.get().result_int() != 200) {
        r.status = p.get().result_int(), r.why = "代理拒绝 CONNECT " + target;
        return Err::None;
      }
      if (buf.size() != 0) {
        r.why = "代理在 TLS 握手前多发了字节";
        return Err::Unsent;
      }
    }
    sec.emplace(*raw, tls_ctx());
    [[maybe_unused]] const long sni = SSL_set_tlsext_host_name(sec->native_handle(), const_cast<char *>(host.c_str()));
    assert(sni == 1);
    sec->set_verify_callback(ssl::host_name_verification(host));
    return step([&](auto h) { sec->async_handshake(ssl::stream_base::client, h); }, Err::Unsent, r.why);
  }
};

Conn::Conn(std::string host, bool tls, const std::atomic<bool> *cancel) : impl_(std::make_unique<Impl>(std::move(host), tls, cancel)) {}
Conn::~Conn() = default;
Conn::Conn(Conn &&) noexcept = default;
Conn &Conn::operator=(Conn &&) noexcept = default;

Res Conn::send(const Req &q, const std::optional<Proxy> &via, const Sink &sink) {
  assert(q.timeout > 0 && !(q.gzip && sink));
  Impl &c = *impl_;
  const bool absolute = via && !c.tls; // 明文目标经代理: 绝对 URI
  bh::request<bh::string_body> req{q.method == Verb::Post ? bh::verb::post : bh::verb::get, absolute ? "http://" + c.host + q.target : q.target, 11};
  req.set(bh::field::host, c.host);
  req.set(bh::field::user_agent, "Mozilla/5.0");
  if (absolute && !via->auth.empty())
    req.set(bh::field::proxy_authorization, via->auth);
  if (q.gzip)
    req.set(bh::field::accept_encoding, "gzip");
  if (!q.body.empty()) {
    req.set(bh::field::content_type, "application/json");
    req.body() = q.body;
  }
  for (const auto &[k, v] : q.headers)
    req.set(k, v);
  req.keep_alive(!via);
  req.prepare_payload();
  const auto extend = [&] { c.until = Clock::now() + std::chrono::seconds(q.timeout); };
  while (true) {
    const bool reused = c.raw && !via && Clock::now() - c.used <= std::chrono::seconds(kIdle);
    extend();
    Res r;
    if (!reused) {
      c.close();
      if (r.err = c.dial(via, r); !r.ok() || r.status) {
        c.close();
        return r;
      }
    }
    beast::flat_buffer buf;
    bh::response_parser<bh::string_body> p;
    p.body_limit(boost::none);
    r.err = c.rw([&](auto &s, auto h) { bh::async_write(s, req, h); }, r.why);
    if (r.ok())
      r.err = c.rw([&](auto &s, auto h) { bh::async_read_header(s, buf, p, h); }, r.why);
    if (r.ok() && sink && p.get().result_int() / 100 == 2) {
      for (bool more = true; r.ok() && more && !p.is_done();) {
        r.err = c.rw([&](auto &s, auto h) { bh::async_read_some(s, buf, p, h); }, r.why);
        if (std::string &piece = p.get().body(); r.ok() && !piece.empty()) {
          extend();
          more = sink(piece);
          piece.clear();
        }
      }
    } else if (r.ok()) {
      r.err = c.rw([&](auto &s, auto h) { bh::async_read(s, buf, p, h); }, r.why);
    }
    if (!r.ok()) {
      c.close();
      if (reused && !p.is_header_done() && r.err == Err::Lost && c.ec != beast::error::timeout) // 复用的连接被对端关了: 换新连接重发
        continue;
      return r;
    }
    if (p.is_done() && p.get().keep_alive() && !via)
      c.used = Clock::now();
    else
      c.close();
    r.status = p.get().result_int();
    r.body = std::move(p.get().body());
    if (const auto enc = p.get()[bh::field::content_encoding]; q.gzip && !enc.empty()) {
      std::optional<std::string> plain = enc == "gzip" ? gunzip(r.body) : std::nullopt;
      if (!plain)
        return {.err = Err::Lost, .status = r.status, .why = "回包解不开 (" + std::string(enc.data(), enc.size()) + ")"};
      r.body = std::move(*plain);
    }
    return r;
  }
}

bool pause(std::string_view src, std::string_view what, std::string_view why, int attempt, int secs, const std::atomic<bool> *cancel) {
  netlog::retry(src, what, why, attempt, secs);
  const auto stop = [&] { return cancel && cancel->load(std::memory_order_relaxed); };
  for (int i = 0; i < secs * 1000 / kTickMs && !stop(); ++i)
    std::this_thread::sleep_for(std::chrono::milliseconds(kTickMs));
  return !stop();
}

} // namespace base::http
