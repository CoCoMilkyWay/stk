// 外盘的一路 (见 Foreign.hpp; 与 A 股当日一路 QuoteService 对仗): 品种表全部品种的各级 K, 常驻内存 + 盘上件, 有变即发布一份 ForeignView.
//   取数 (新浪, 一拍一试, 取不到就是这一拍没有; 缺的由下一拍补回):
//     快照线程: 每 kTick 一批全部品种 (hq.sinajs.cn) → 此刻所在分钟的 1 分钟暂根 (开取先, 高 / 低取极, 收取后; 1 分钟 K 到了即盖); 末快照的昨收另记;
//     1 分钟 K 线程: 每 kBarTick 一轮各品种 1 分钟 K (外盘期货 / 国内期货约 1023 根, 全球指数 = 当日分时);
//     粗 K 线程: 5 / 15 / 30 / 60 分钟 K 起时一轮再每 kCoarseTick 一轮, 日 K 每自然日一轮 (各源有的级才取; 回包大, 单独一线程不挡 1 分钟).
//   盘上件: output/data/foreign/<级>/<码>.bin = 该品种该级的全部根 (只并不删; 并入有变即整份写回; 1 分钟暂根不写).
//   发布: ForeignView = 各级 K (未变的与上一份共享) + 近日窗的合成分钟 (未变的品种共享) + 末快照的昨收 + 今天之前 / 近日窗之前的值变的次数.
//   状态 (FeedStatus, 与新浪一路同形): 快照末次取到的时刻 / 本轮 1 分钟 K 待取 · 已取 / 缺口 = 本次起后尚未取到 (或末次没取到) 1 分钟 K 的品种
//     (其间的分钟只有快照与粗 K 插值) / 盘上件; GUI 现取 (持 mu_, 只拷数).
//   线程: 快照 1 + 1 分钟 K 1 + 粗 K 1, 随对象.
#pragma once

#include "api/sina/client.hpp"
#include "gui/quote/Foreign.hpp"

#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <ctime>
#include <memory>
#include <mutex>
#include <span>
#include <thread>
#include <vector>

namespace GUI::Quote {

class ForeignService {
public:
  static constexpr int kTick = 3;          // 快照间隔 [s]
  static constexpr int kBarTick = 60;      // 1 分钟 K 一轮的间隔 [s]
  static constexpr int kCoarseTick = 3600; // 5 ~ 60 分钟 K 一轮的间隔 [s]
  static constexpr int kCoarseCheck = 60;  // 粗 K 线程查看到点 / 换日的间隔 [s]
  static constexpr int kStall = 15;        // 快照距今超 kTick + 此 [s] 即算停滞 (界面告警)
  static constexpr double kEma = 0.05;     // 1 分钟 K 用时 (FeedStatus::net_ms / lock_ms) 的指数均值权

  ForeignService(); // 当场读回盘上件并发布首份, 再起线程
  ~ForeignService();
  ForeignService(const ForeignService &) = delete;
  ForeignService &operator=(const ForeignService &) = delete;

  std::shared_ptr<const ForeignView> view() const; // 末份 (恒非空)
  FeedStatus status() const;

private:
  void ticker(); // 快照线程
  void barker(); // 1 分钟 K 线程
  void coarse(); // 粗 K 线程
  // 以下须持 mu_
  void take(const std::vector<sina::Tick> &ts);                        // 快照 → 1 分钟暂根
  void take(size_t k, Lvl l, const std::vector<sina::FutBar> &bars);   // 一级 K 并入 + 落盘
  void merge(size_t k, Lvl l, std::span<const LvlBar> got, bool save); // 并入的唯一入口: 有变即记脏 (+ 落盘)
  void publish();                                                      // 有脏即发一份

  mutable std::mutex mu_;
  std::condition_variable rest_; // 各线程的节拍间歇: 停
  bool stop_ = false;
  std::array<std::array<KLine, kLvls>, kForeigns> k_;      // [品种][级]
  std::array<std::array<bool, kLvls>, kForeigns> dirty_{}; // 上次发布后变了
  uint32_t low_ = UINT32_MAX;                              // 上次发布后变了的最早 t
  uint64_t past_ = 0, old_ = 0;                            // ForeignView::past / old
  std::array<float, kForeigns> ref_{};                     // ForeignView::ref (末快照的昨收; 快照时刻陈旧也记)
  bool ref_dirty_ = false;                                 // ref_ 上次发布后变了
  std::shared_ptr<const ForeignView> view_;                // mu_
  // 状态 (FeedStatus; mu_)
  misc::Ymd date_ = 0;                                                            // 快照末次取到的本机日 (0 = 尚未取到)
  int sec_ = 0;                                                                   // 同上 [当日秒]
  std::chrono::steady_clock::time_point seen_ = std::chrono::steady_clock::now(); // 同上 (未取到过 = 服务起时)
  size_t pending_ = 0, fetched_ = 0;                                              // 本轮 1 分钟 K 待取 (含在取) / 累计已取
  std::array<bool, kForeigns> lag_;                                               // [品种] 本次起后尚未取到 / 末次没取到 1 分钟 K
  std::array<FeedPart, kLvls> part_;                                              // [级] 取数口的状态 (FeedStatus::parts)
  std::array<std::array<bool, kForeigns>, kLvls> miss_{};                         // [级][品种] 末次没取到
  double net_ms_ = 0, lock_ms_ = 0;                                               // FeedStatus::net_ms / lock_ms
  size_t bytes_ = 0;                                                              // 盘上件总长
  std::time_t saved_ = 0;                                                         // 盘上件的末次写入时刻

  std::thread ticker_, barker_, coarse_;
};

} // namespace GUI::Quote
