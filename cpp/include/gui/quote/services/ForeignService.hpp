// 外盘的一路 (见 Foreign.hpp; 与 A 股当日一路 QuoteService 对仗): 品种表全部品种的原始 1 分钟根, 近日窗常驻内存 + 盘上缓存, 有变即发布一份 ForeignView.
//   取数 (新浪, 一拍一试, 取不到就是这一拍没有; 缺的由下一拍的 1 分钟 K 补回):
//     快照线程: 每 kTick 一批全部品种 (hq.sinajs.cn) → 快照时刻所在槽 (未定稿的才写): 开取先, 高 / 低取极, 收取后;
//     日 K 线程: 每自然日一轮各品种日 K 全史 (整份换, 不落盘: 每次起都重取; 回包大, 单独一线程不挡分钟; 没取齐每 kDailyRetry 再试);
//     1 分钟 K 线程: 每 kBarTick 一轮各品种 1 分钟 K (外盘期货 / 国内期货约 1023 根, 全球指数 = 当日分时):
//       回包 [首根, 定稿线] 内各槽定稿 (有根写根, 无根 = 确知无根), 定稿线后的根暂写; 定稿线 = 此刻 − kSettle.
//     开关程序之间的空档: 1 分钟 K 补得到 (外盘期货约 17 小时) 的精确, 更早的只有日 K (价格库按日内线性插值投影).
//   盘上缓存 (同 QuoteService: 定长整份映射 misc::Mapped, 改一处当场写一处 misc::store; 进程被杀 / 崩溃不丢):
//     output/data/foreign/live.bin = 近日窗 (今天及其前 kWindow − 1 个自然日); 起时 / 过零点读回窗内的日, 出窗的日原样转作往日归档 YYYYMMDD.bin, 再重写成本次布局.
//   发布: ForeignView = 近日窗各日 (未变的品种与上一份共享) + 各品种日 K + 末快照的昨收 + 往日变的次数 (今天之前的根 / 日 K; 价格库的历史投影随它).
//   状态 (FeedStatus, 与新浪一路同形): 快照末次取到的时刻 / 本轮分钟 K 待取 · 已取 / 缺口 = 本次起后尚未取到 (或末次没取到) 1 分钟 K 的品种
//     (其间的分钟只有快照) / 盘上缓存; GUI 现取 (持 mu_, 只拷数).
//   线程: 快照 1 + 1 分钟 K 1 + 日 K 1, 随对象.
#pragma once

#include "api/sina/client.hpp"
#include "gui/quote/Foreign.hpp"
#include "misc/mapped.hpp"

#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <ctime>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace GUI::Quote {

class ForeignService {
public:
  static constexpr int kTick = 3;         // 快照间隔 [s]
  static constexpr int kBarTick = 60;     // 1 分钟 K 一轮的间隔 [s]
  static constexpr int kDailyRetry = 300; // 日 K 线程查看换日 / 重试没取齐的间隔 [s]
  static constexpr int kStall = 15;       // 快照距今超 kTick + 此 [s] 即算停滞 (界面告警)
  static constexpr double kEma = 0.05;    // 分钟 K 用时 (FeedStatus::net_ms / lock_ms) 的指数均值权

  ForeignService(); // 当场读回盘上缓存并发布首份, 再起线程
  ~ForeignService();
  ForeignService(const ForeignService &) = delete;
  ForeignService &operator=(const ForeignService &) = delete;

  std::shared_ptr<const ForeignView> view() const; // 末份 (恒非空)
  FeedStatus status() const;

private:
  using Window = std::array<Strip, kForeigns>; // 窗内一日 [品种]

  void ticker(); // 快照线程
  void barker(); // 1 分钟 K 线程
  void dayer();  // 日 K 线程
  // 以下须持 mu_
  void roll(misc::Ymd today);   // 窗对到今天: 出窗的日转归档, 重写盘上布局 (起时 / 过零点)
  void relayout();              // 本次窗 → 新的盘上件 (写满再换上)
  int index(misc::Ymd d) const; // 窗内第几日; 窗外 → −1
  // 改一槽的唯一入口: f(Strip &, size_t 槽) → 有变; 有变即落盘 + 记脏
  template <class F>
  bool touch(size_t k, Wall w, F &&f);
  void take(const std::vector<sina::Tick> &ts);                                // 快照
  void take_1m(size_t k, const std::vector<sina::FutBar> &bars, Wall settled); // 1 分钟 K (定稿 / 暂写)
  void take_daily(size_t k, const std::vector<sina::FutBar> &bars);            // 日 K 全史 (整份换)
  void publish();                                                              // 有脏即发一份

  mutable std::mutex mu_;
  std::condition_variable rest_; // 两线程的节拍间歇: 停
  bool stop_ = false;
  misc::Ymd first_ = 0;                            // 窗首日
  std::vector<Window> win_;                        // [kWindow]
  std::vector<std::array<bool, kForeigns>> dirty_; // [窗内日][品种] 上次发布后变了
  misc::Mapped map_;
  uint64_t past_ = 0;                                                     // ForeignView::past
  std::array<float, kForeigns> ref_{};                                    // ForeignView::ref (末快照的昨收; 快照时刻陈旧也记)
  bool ref_dirty_ = false;                                                // ref_ 上次发布后变了
  std::array<std::shared_ptr<const std::vector<DayK>>, kForeigns> daily_; // ForeignView::daily
  bool daily_dirty_ = false;                                              // daily_ 上次发布后变了
  std::shared_ptr<const ForeignView> view_;                               // mu_
  // 状态 (FeedStatus; mu_)
  misc::Ymd date_ = 0;                                                            // 快照末次取到的本机日 (0 = 尚未取到)
  int sec_ = 0;                                                                   // 同上 [当日秒]
  std::chrono::steady_clock::time_point seen_ = std::chrono::steady_clock::now(); // 同上 (未取到过 = 服务起时)
  size_t pending_ = 0, fetched_ = 0;                                              // 本轮分钟 K 待取 (含在取) / 累计已取
  std::array<bool, kForeigns> lag_;                                               // [品种] 本次起后尚未取到 / 末次没取到 1 分钟 K
  double net_ms_ = 0, lock_ms_ = 0;                                               // FeedStatus::net_ms / lock_ms
  std::time_t saved_ = 0;                                                         // 盘上缓存的末次写入时刻

  std::thread ticker_, barker_, dayer_;
};

} // namespace GUI::Quote
