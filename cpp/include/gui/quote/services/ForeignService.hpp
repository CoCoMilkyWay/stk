// 外盘的当日一路 (见 Foreign.hpp; 与 A 股一路 StockService 对仗, 同一发布骨架见 Quote.hpp Route): 品种表全部品种的各级 K, 常驻内存 + 盘上件, 有变即发布一份 ForeignView.
//   取数 (新浪, 一拍一试, 取不到就是这一拍没有; 缺的由下一拍补回):
//     快照线程: 每 kTick 一批全部品种 (hq.sinajs.cn) → 此刻所在分钟的暂根 (ForeignView::tick: 自同刻的 1 分钟根起, 高 / 低取极, 收取后;
//       1 分钟 K 取到该刻即撤); 末快照的昨收另记;
//     1 分钟 K 线程: 每 kBarTick 一轮各品种 1 分钟 K (外盘期货 / 国内期货约 1023 根, 全球指数 = 当日分时);
//     粗 K 线程: 5 / 15 / 30 / 60 分钟 K 起时一轮再每 kCoarseTick 一轮, 日 K 每自然日一轮 (各源有的级才取; 回包大, 单独一线程不挡 1 分钟).
//     两条 K 线程同一轮法 (round): 有该级的品种各取一次, 回包当场并入、记进该级取数口的状态.
//     三条取数线程只并入 (持 mu_)、记脏、唤醒发布线程, 从不等合成.
//   盘上件: output/data/foreign/<级>/<码>.bin = 该品种该级的全部根 (只并不删; 并入只追加变了的根, 起时读回有追加段即并好整份重写; 暂根不写).
//   发布线程: 有变 (并入 / 暂根 / 昨收 / 换日) 即发, 两次之间至少 kPubGap; 持 mu_ 只拷出变了的级 (KLine 块链: 只拷块指针) 与暂根 / 昨收, 合成不持 mu_:
//     ForeignView = 各级 K (未变的与上一份共享) + 暂根 + 近日窗的合成分钟 (K / 暂根未变的品种共享) + 末快照的昨收
//     + 今天之前 / 近日窗之前的值变的次数 (只数真变了的根).
//   状态 (FeedStatus, 与新浪一路同形): 快照末次取到的时刻 / 各级 K 的取数口 (本轮待取 · 已取 · 缺 = 末次没取到的品种) / 用时 / 盘上件; 随改动写副本 (pub_mu_), GUI 取不碰 mu_.
//   线程: 快照 1 + 1 分钟 K 1 + 粗 K 1 + 发布 1, 随对象.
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
#include <optional>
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

  ForeignService(); // 当场读回盘上件并发布首份, 再起线程
  ~ForeignService();
  ForeignService(const ForeignService &) = delete;
  ForeignService &operator=(const ForeignService &) = delete;

  std::shared_ptr<const ForeignView> view() const; // 末份 (恒非空)
  FeedStatus status() const;

private:
  struct Hosts; // 外盘各族的 host 各一条连接 (一线程一份)

  void ticker();    // 快照线程
  void barker();    // 1 分钟 K 线程
  void coarse();    // 粗 K 线程
  void publisher(); // 发布线程: 有变即发布, 两次之间至少 kPubGap
  void publish();   // 有变 → 一份 ForeignView; 不持 mu_ 调
  // 级 l 一轮: 有该级的品种各取一次, 回包当场并入; nullopt = 停, 否则 = 全取到
  std::optional<bool> round(Hosts &h, Lvl l);
  // 以下须持 mu_
  bool stale() const { return dirty_ || misc::today_ymd() != win_; }
  void post();                                                       // 状态副本 → status_
  void take(const std::vector<sina::Tick> &ts);                      // 快照 → 暂根 / 昨收
  void take(size_t k, Lvl l, const std::vector<sina::FutBar> &bars); // 一级 K 并入
  void merge(size_t k, Lvl l, std::span<const LvlBar> got);          // 并入的唯一入口: 变了的根记脏 + 追加落盘

  mutable std::mutex mu_;
  std::condition_variable wake_; // 发布线程: 有变待发布 / 停
  std::condition_variable rest_; // 各线程的节拍间歇: 停
  bool stop_ = false;
  std::array<std::array<KLine, kLvls>, kForeigns> k_;        // [品种][级]
  std::array<std::array<bool, kLvls>, kForeigns> changed_{}; // [品种][级] 上次发布后变了
  std::array<LvlBar, kForeigns> tick_{};                     // ForeignView::tick
  std::array<float, kForeigns> ref_{};                       // ForeignView::ref (末快照的昨收; 快照时刻陈旧也记)
  std::array<bool, kForeigns> ticked_{};                     // [品种] 暂根 / 昨收上次发布后变了
  bool dirty_ = false;                                       // 上次发布后有变 (以上任一)
  misc::Ymd win_ = 0;                                        // 上次发布的近日窗末日 (换日即待发布)
  uint32_t low_ = UINT32_MAX;                                // 上次发布后变了的根的最早 t
  uint64_t past_ = 0, old_ = 0;                              // ForeignView::past / old
  // 状态 (FeedStatus; mu_)
  misc::Ymd date_ = 0;                                                            // 快照末次取到的本机日 (0 = 尚未取到)
  int sec_ = 0;                                                                   // 同上 [当日秒]
  std::chrono::steady_clock::time_point seen_ = std::chrono::steady_clock::now(); // 同上 (未取到过 = 服务起时)
  std::array<FeedPart, kLvls> part_;                                              // [级] 取数口 (FeedStatus::parts)
  std::array<std::array<bool, kForeigns>, kLvls> miss_{};                         // [级][品种] 末次没取到
  Lap lap_;                                                                       // FeedStatus::lap
  size_t bytes_ = 0;                                                              // 盘上件总长
  std::time_t saved_ = 0;                                                         // 盘上件的末次写入时刻
  mutable std::mutex pub_mu_;                                                     // 以下: GUI 取
  FeedStatus status_;
  std::shared_ptr<const ForeignView> view_;

  std::thread ticker_, barker_, coarse_, pub_;
};

} // namespace GUI::Quote
