#pragma once

#include <map>
#include <optional>
#include <string>
#include <vector>

namespace data::api::kdl {

// 快代理私密代理 (按IP付费 / 包月订单同一接口) — 与 bigquant / tushare 对仗: 凭据 / 端点一律编译期常量.
// 凭据: 订单 API 密钥 (SecretId / SecretKey; 订单开着 "密钥明文验证": SecretKey 即签名) + 代理鉴权 (用户名 / 密码, 经代理的请求带 Proxy-Authorization)
inline constexpr const char *kSecretId = "of074opv0x7s4vr3uph9";
inline constexpr const char *kSecretKey = "0za1w356wdgc8lwwzjvrsu17h5zqcg6g";
inline constexpr const char *kUser = "d4918651621";
inline constexpr const char *kPass = "r2bg1z4p";
inline constexpr const char *kHost = "dps.kdlapi.com"; // 私密代理 API (只认 https)
inline constexpr int kTimeoutSecs = 10;                // 一次请求的限时 (lib/base/net/Http)

// 一次提取: 出口 "ip:port" / 自提取起可用 [s] (f_et: 该 IP 的实际时长, 不论订单是固定还是浮动时长) / 余量 [个] (-1 = 该型订单不报) /
//   余量的口径 (daily = 今日还能提的, 包月集中提取; 否 = 整张订单还剩的, 按IP付费)
struct Got {
  std::string addr;
  int secs = 0, left = -1;
  bool daily = false;
};

// 快代理 API 客户端 — 与 bigquant / tushare::Client 对仗: 纯传输, 不知落盘.
//   一次调用 = 一条 HTTPS 连接一试, 不重试: 网络错 / 非 200 / code ≠ 0 (余量用完等) → 空, 原因记进 why (同时 netlog 一行); 回包认得但字段不符 → assert
class Client {
public:
  // 缺省构造: 密钥取 kSecretId / kSecretKey
  Client();
  // 显式指定 (测试 / 换订单)
  Client(std::string id, std::string key);

  std::optional<Got> extract();                                                          // getdps: 提一个
  std::optional<int> left();                                                             // getipbalance: 余量 [个] (口径同 Got::left: 订单 / 今日), 不耗 IP
  std::optional<std::map<std::string, int>> secs(const std::vector<std::string> &addrs); // getdpsvalidtime: 各 "ip:port" 还可用 [s] (不认识 / 已过期 = 0), 不耗 IP
  const std::string &why() const { return why_; }                                        // 末次失败的原因

private:
  std::nullopt_t fail(std::string why); // 记一行 → 空

  std::string id_, key_, why_;
};

} // namespace data::api::kdl
