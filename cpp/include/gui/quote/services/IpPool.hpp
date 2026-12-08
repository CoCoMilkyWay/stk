// 代理 IP 池 (快代理私密代理, 按IP付费): A 股一路 (StockService) 的各连接经它出网 (sina::Relay); 外盘 / 实盘直连.
//   一个出口全部连接共用, 直连优先: 无可用 IP (起时 / 到期 / 判坏) 即先直连, 直连判坏才提 IP (有请求要发才提; 盘外不发请求即不耗 IP);
//     即每换一次 IP 之前都先试一回直连, 本机没被封就不花钱.
//   可用 = 未到期 (提取回包带可用时长 f_et, 到期前 kMargin 即弃, 在途请求不撞上到期) ∧ 未判坏;
//     判坏 (直连 / IP 同一判据) = 新浪 403 / 代理不认此 IP 立即, 网络错等 (sina::Via::Flaky) 连续 kStrikes 次 (其间一次成了即清); 代理限流不怪出口;
//     连坏 (成过一次即清零) 到第 2 个起, 提下一个前先等 kCool · 2^(n − 2), 至多 kCoolCap (新浪整体不通时不白烧 IP); 提取失败隔 kRetry 再试.
//   提取一次只一个线程在提 (不持锁), 别的线程等它提完照用.
//   落盘 output/config/market/IP_pool.json (一份): 人填的密钥 (订单 SecretId / SecretKey + 代理用户名 / 密码) + 状态
//     (当前出口 / 其提取与到期时刻 / 今日已提 / 其中判坏 / 订单余量); 状态每变即整份原子重写 (密钥原样写回);
//     构造即读回, 未到期的出口照用 (重启不另耗 IP). 件不在 = 写一份空模板; secret_id 空 = 不开池 (直连)
#pragma once

#include "api/kdl/client.hpp"
#include "api/sina/client.hpp"
#include "gui/quote/Quote.hpp" // IpStatus
#include "misc/date.hpp"

#include <condition_variable>
#include <cstdint>
#include <ctime>
#include <mutex>
#include <optional>
#include <string>

namespace GUI::Quote {

class IpPool final : public sina::Relay {
public:
  static constexpr int kMargin = 10;   // 到期前这么久即弃 [s]
  static constexpr int kStrikes = 2;   // 连续几次 Flaky 判坏
  static constexpr int kCool = 5;      // 连坏的提取间隔起点 [s]
  static constexpr int kCoolCap = 300; // 连坏的提取间隔上限 [s]
  static constexpr int kRetry = 10;    // 提取失败再试的间隔 [s]

  IpPool(); // 读回 IP_pool.json (不在 = 写模板)
  IpPool(const IpPool &) = delete;
  IpPool &operator=(const IpPool &) = delete;

  sina::Relay *relay() { return kdl_ ? this : nullptr; } // 给连接的: 未开池 = 空 (直连)
  IpStatus status() const;                               // 任意线程

  std::optional<sina::Hop> hop() override;
  void report(uint64_t id, sina::Via v) override;

private:
  bool live(std::time_t now) const { return !addr_.empty() && now < expire_ - kMargin; }
  sina::Hop out() const;      // 当前出口 (须 live)
  void drop(std::time_t now); // 判坏: 弃当前出口, 连坏计数 + 冷却, 落盘
  void roll(misc::Ymd today); // 换日: 今日计数清零
  void save() const;          // 整份写回 IP_pool.json

  std::string id_, key_, user_, pass_; // 密钥 (人填)
  std::string auth_;                   // Proxy-Authorization 的值
  std::optional<kdl::Client> kdl_;     // 空 = 未开池

  // 以下 mu_
  mutable std::mutex mu_;
  std::condition_variable cv_; // 提取完 (fetching_ 落下)
  bool fetching_ = false;      // 有线程在提
  bool direct_ = true;         // 无 IP 时: 直连 (未判坏); 否则下次请求提 IP
  std::string addr_;           // 当前 IP "ip:port"; 空 = 无
  std::time_t got_ = 0, expire_ = 0;
  uint64_t seq_ = 0;       // 当前出口的序号 (Hop::id; 换出口 (提 IP / 弃 IP / 直连判坏) +1)
  int strikes_ = 0;        // 当前出口连续 Flaky 数
  int chain_ = 0;          // 连坏数 (成过一次即清零)
  std::time_t hold_ = 0;   // 此前不提 (冷却 / 提取失败)
  misc::Ymd date_ = 0;     // 今日计数所属日
  int used_ = 0, bad_ = 0; // 今日已提 / 其中判坏
  int left_ = -1;          // 订单余量
  std::string why_;        // 末次提取失败的原因
};

} // namespace GUI::Quote
