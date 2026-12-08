#pragma once

#include <optional>
#include <string>

namespace kdl {

inline constexpr const char *kHost = "dps.kdlapi.com"; // 私密代理 API (只认 https)
inline constexpr int kTimeoutSeconds = 10;             // 单次连接 + 握手 + 读写整体时长

// 一次提取: 出口 "ip:port" / 自提取起可用 [s] (f_et; 按IP付费专业版 = 订单的固定时长) / 订单余量 [个]
struct Got {
  std::string addr;
  int secs = 0, left = 0;
};

// 快代理私密代理 API 客户端 (按IP付费订单) — 与 sina / tushare::Client 对仗: 纯传输, 不知落盘.
//   签名 = 明文 SecretKey (订单开着 "密钥明文验证"); 一次调用 = 一条 HTTPS 连接一试, 不重试:
//   网络错 / 非 200 / code ≠ 0 (余量用完等) → 空, 原因记进 why (同时 netlog 一行); 回包认得但字段不符 → assert
class Client {
public:
  Client(std::string id, std::string key); // 订单的 SecretId / SecretKey

  std::optional<Got> extract();                   // getdps: 提一个
  const std::string &why() const { return why_; } // 末次失败的原因

private:
  std::optional<std::string> get(const std::string &target); // GET 回包正文
  std::nullopt_t fail(std::string why);                      // 记一行 → 空

  std::string id_, key_, why_;
};

} // namespace kdl
