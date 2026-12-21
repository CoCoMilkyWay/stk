#pragma once

// HTTP/1.1 客户端传输 (kdl / sina / tushare / agent 后端共用): 一条连接 Conn + 一次请求 send; 客户端只写协议本身.
//   连接: 直连可复用 (对端保活且闲置 ≤ kIdle; 复用的连接被对端关了即换新连接重发一次), 经代理一请求一连接 (快代理同一连接上的下一个请求回 400)
//   代理: HTTP 正向代理, 按目标分两形 —— 明文目标写绝对 URI + Proxy-Authorization / TLS 目标先 CONNECT 隧道; 代理的拒绝照 HTTP 状态回 (同明文目标经代理)
//   TLS: SNI + 校验对端证书与主机名 (系统 CA)
//   限时: 自发起至 timeout 秒内无交付即断 (连接 / 握手 / 写 / 读同一截止; 流式每交付一片即顺延) —— 非流 = 整个请求一个截止, 流 = 每片一个; DNS 解析不计
//   取消: 每 kTickMs 看一次取消旗, 置了即断
//   流式: 给了 sink 且 2xx = 正文逐片交给 sink (false = 停读, 连接随之弃), Res::body 空; 非 2xx 照旧整读进 body (错误说明)
//   重试: 只有上述复用连接的重发; 其余 (频率超限 / 限流 / 断流续传) 看回包才判得了, 归协议, 等待经 pause
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace base::http {

inline constexpr int kIdle = 10;    // 复用连接的闲置上限 [s] (对端会关闲连接)
inline constexpr int kTickMs = 200; // 取消旗的查看间隔 [ms]

struct Proxy {
  std::string host;
  int port = 0;
  std::string auth; // Proxy-Authorization 的值 (空 = 不鉴权)
};

enum class Verb : uint8_t { Get,
                            Post };

enum class Err : uint8_t { None,
                           Unsent, // 请求一字节未出 (DNS / 连接 / 隧道 / TLS 握手): 非幂等也可重发
                           Lost,   // 发出后断 / 超时 / 回包坏 (gzip 解不开)
                           Cancel };

using Headers = std::vector<std::pair<std::string, std::string>>;

struct Req {
  Verb method = Verb::Get;
  std::string target, body; // body 非空 = 正文 (Content-Type 缺省 application/json, headers 里另给即换: 如表单)
  Headers headers = {};     // 协议头 (Host / User-Agent / Content-Length / 保活由 Conn 定)
  bool gzip = false;        // 要 gzip 并就地解开 (不与流式同用)
  int timeout = 0;          // [s] 见文件头
};

struct Res {
  Err err = Err::None;
  unsigned status = 0;
  std::string body, why; // why = 传输错的原因 (err ≠ None) / 代理拒绝隧道 (status = 代理的, body 空)
  bool ok() const { return err == Err::None; }
};

using Sink = std::function<bool(std::string_view)>; // 正文一片; false = 停读

// 到 host 的一条连接 (tls: 443 / 否则 80), 单线程用; cancel 须比本对象活得久 (空 = 不可取消)
class Conn {
public:
  Conn(std::string host, bool tls, const std::atomic<bool> *cancel = nullptr);
  ~Conn();
  Conn(Conn &&) noexcept;
  Conn &operator=(Conn &&) noexcept;

  Res send(const Req &q, const std::optional<Proxy> &via = std::nullopt, const Sink &sink = {});

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

// 重试前的等待: netlog::retry 一行 + 等 secs 秒 (每 kTickMs 看一次取消旗); false = 等中被取消
bool pause(std::string_view src, std::string_view what, std::string_view why, int attempt, int secs, const std::atomic<bool> *cancel = nullptr);

} // namespace base::http
