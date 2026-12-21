// 代理 IP 池 (快代理私密代理, 凭据 / 端点见 data/api/Kdl.hpp; 进程内一份 ip_pool()): 盘口快照 (hq.sinajs.cn: A 股 / 外盘 / 实盘取价, 封起来是一起封) 经它出网 (sina::Relay);
//   分钟 K / 外盘 K 直连.
//   一个出口全部连接共用, 三态 (Mode): 直连 → (直连判坏) 待提 → (有请求要发即提; 盘外不发请求即不耗 IP) IP → (到期 / 判坏) 直连 …
//     即每换一次 IP 之前都先试一回直连, 本机没被封就不花钱.
//   提取开关 allow (设置「提取代理」, 默认关): 关 = 不碰快代理 API (不提取 / 不核对), 待提即回直连 (隔 kRetry 一试); 盘上读回的未到期 IP 照用
//   可用 = 未到期 (时长不写死: 每个 IP 照提取回包的可用时长 f_et (订单换成更长 / 更短 / 浮动时长都照它); 到期前留余量即弃, 在途请求不撞上到期) ∧ 未判坏;
//     IP 实际早于时长失效 / 被封, 由判坏兜住;
//     判坏 (直连 / IP 同一判据) 按请求方 (一条连接 = 一个 sina::Client, 构造即登记) 计: 新浪 403 / 代理不认此 IP 立即;
//       网络错 / 回包认不得等 (sina::Via::Flaky) = 某请求方在当前出口上连败 (本请求方成一次即清, 别的请求方成了不清; 换出口即重计) 满 kWindow,
//       且 (这段连败尚未归咎过出口 ∨ 当前出口无一请求成过): 换了出口它仍败而别的请求方通着 = 它自己的问题, 不再换 (一段连败至多误换一次);
//       代理限流不怪出口.
//     请求方不退避 (没取到即刻再问), 坏出口靠此判据换掉;
//     连坏 (成过一次即清零) 到第 2 个起, 提下一个前先等 kCool · 2^(n − 2), 至多 kCoolCap (新浪整体不通时不白烧 IP); 提取失败隔 kRetry 再试.
//   提取一次只一个线程在提 (不持锁), 别的线程等它提完照用. 换了出口即告诉登记过的请求方 (listen), 等着的即刻重试.
//   当前出口 (IP / 直连) 的请求数 / 其中成功随出口清零, 进状态.
//   落盘 output/data/quote/ip_pool.json (本机运行态, 不进库): 当前 IP / 其提取与到期时刻 / 其请求数与成功数 / 今日已提 / 其中判坏 / 余量及其口径 (订单 / 今日);
//     状态每变即整份原子重写 (只请求计数变至多隔 10s 一写); 构造即读回, 未到期的 IP 照用 (重启不另耗 IP);
//     首个请求前向快代理核对一次 (同提取, 不耗 IP): 读回的 IP 的剩余时长 (kdl secs, 以它为准) + 余量 (kdl left; 不必等到提取才知道)
#pragma once

#include "data/api/Kdl.hpp"
#include "data/api/Sina.hpp"
#include "lib/base/time/Date.hpp"
#include "market/quote/base/Quote.hpp" // IpStatus

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <ctime>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace market::quote {

class IpPool final : public data::api::sina::Relay {
public:
  static constexpr int kMargin = 10;      // 到期前至多这么久即弃 [s]
  static constexpr int kMarginShare = 10; // 余量至多占可用时长的 1 / 此 (1 分钟的 IP 提前 6s 弃)
  static constexpr int kWindow = 5;       // 自首个网络错起这么久内都不通即判坏 [s]
  static constexpr int kCool = 5;         // 连坏的提取间隔起点 [s]
  static constexpr int kCoolCap = 300;    // 连坏的提取间隔上限 [s]
  static constexpr int kRetry = 10;       // 提取失败再试的间隔 [s]

  IpPool(const IpPool &) = delete;
  IpPool &operator=(const IpPool &) = delete;

  data::api::sina::Relay *relay() { return this; } // 给连接的
  void allow(bool on);                             // 提取开关 (任意线程; 每帧照设置交)
  void query();                                    // 查余量 (不耗 IP, 不看开关; 任意线程, 后台一问, 结果进 status().left; 已在提 / 在查即不另起)
  IpStatus status() const;                         // 任意线程
  // 登记: 换了出口 (提到 IP / 弃 IP / 直连判坏) 即调 f (不持本池的锁; 等着的请求方即刻重试); 返回凭据, unlisten 撤 (撤后不再调)
  int listen(std::function<void()> f);
  void unlisten(int ear);

  uint64_t join() override;
  void leave(uint64_t who) override;
  std::optional<data::api::sina::Hop> hop() override;
  void report(uint64_t who, uint64_t id, data::api::sina::Via v) override;

private:
  // 一个请求方的连败
  struct Lane {
    std::chrono::steady_clock::time_point fail{}; // 在当前出口上连败的起点 ({} = 无; 本请求方成了 / 换出口即清)
    bool blamed = false;                          // 这段连败已归咎过出口 (本请求方成了即清)
  };
  enum class Mode : uint8_t { Direct, // 直连 (未判坏)
                              Want,   // 直连判坏, 下次请求提 IP
                              Ip };   // 经 IP addr_ (到期前)
  friend IpPool &ip_pool();
  IpPool(); // 读回 ip_pool.json (不在 = 起手直连)

  // IP 可用: 未到 到期 − 余量 (余量 = 可用时长的 1 / kMarginShare, 至多 kMargin: 长短时长的 IP 同一判据)
  bool live(std::time_t now) const { return mode_ == Mode::Ip && now < expire_ - std::min<std::time_t>(kMargin, (expire_ - got_) / kMarginShare); }
  data::api::sina::Hop out() const;   // 当前出口 (Mode::Want 无)
  void turn(Mode m, std::time_t now); // 换出口: 记起用时刻, 序号 +1, 其请求计数与各请求方的连败起点清零, 落盘
  void drop(std::time_t now);         // IP 判坏: 连坏计数 + 冷却, 回直连
  void roll(base::Ymd today);         // 换日: 今日计数清零
  void save() const;                  // 整份写回 ip_pool.json
  void moved();                       // 调各登记 (不持 mu_)

  const std::string auth_;     // Proxy-Authorization 的值 (kdl::kUser / kPass)
  data::api::kdl::Client kdl_; // 提取 (只提取中的那个线程在用: fetching_)

  std::mutex ear_mu_;                                       // 以下两项
  std::vector<std::pair<int, std::function<void()>>> ears_; // 登记 (凭据, f)
  int ear_ = 0;                                             // 下一个凭据

  // 以下 mu_
  mutable std::mutex mu_;
  std::condition_variable cv_; // 提取完 (fetching_ 落下)
  bool fetching_ = false;      // 有线程在提 / 在核对
  bool checked_ = false;       // 已核对过 (首个 hop: 盘上读回的 IP 的剩余时长 + 余量; 开关开着才核对)
  bool allow_ = false;         // 提取开关
  Mode mode_ = Mode::Direct;
  std::string addr_;                         // 当前 IP "ip:port" (Mode::Ip; 余态空)
  std::time_t got_ = 0, expire_ = 0;         // 当前出口起用 (IP = 提取) / IP 到期的时刻 (Mode::Ip)
  uint64_t seq_ = 0;                         // 当前出口的序号 (Hop::id)
  int sent_ = 0, ok_ = 0;                    // 当前出口已报结局的请求 / 其中成功
  std::unordered_map<uint64_t, Lane> lanes_; // 登记的请求方 (标识 → 连败)
  uint64_t lane_ = 0;                        // 末个请求方标识
  int chain_ = 0;                            // 连坏数 (成过一次即清零)
  std::time_t hold_ = 0;                     // 此前不提 (冷却 / 提取失败)
  base::Ymd date_ = 0;                       // 今日计数所属日
  int used_ = 0, bad_ = 0;                   // 今日已提 / 其中判坏
  int left_ = -1;                            // 余量 (末次提取的回包)
  bool daily_ = false;                       // 余量是今日的 (否 = 整张订单的)
  std::string why_;                          // 末次提取失败的原因
  mutable std::time_t saved_ = 0;            // 末次落盘
};

// 进程内唯一的池 (首用即读回 ip_pool.json; 不析构: 实盘取价的分离线程收尾时可能还在用)
IpPool &ip_pool();

} // namespace market::quote
