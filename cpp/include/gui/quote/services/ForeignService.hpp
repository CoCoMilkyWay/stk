// 外盘的当日一路 (见 Foreign.hpp; 与 A 股一路 StockService 对仗, 同一骨架 Route.hpp): 品种表全部品种的各级 K, 常驻内存 + 盘上件, 有变即发布一份 ForeignView (latest()).
//   取数 (新浪, 一拍一试, 取不到就是这一拍没有; 缺的由下一拍补回):
//     快照线程 (snap; 一批): 每 kTick 一批全部品种 (hq.sinajs.cn) → 此刻所在分钟的暂根 (ForeignView::tick: 自同刻的 1 分钟根起, 高 / 低取极, 收取后;
//       1 分钟 K 取到该刻即撤); 末快照的昨收另记;
//     K 线程 (fill): 两条同一轮法, 各管一段级 ([1 分钟] ⇄ [5 分钟, 日]: 粗 K 回包大, 不挡 1 分钟); 各级按节拍 kLvlTick 到点一轮 (round):
//       有该级的品种各取一次, 回包当场并入; 1 分钟 K 外盘期货 / 国内期货约 1023 根, 全球指数 = 当日分时; 一轮没取全 → kRetry 后再来
//       (新浪偶发空回包, 同一码重取即有). 1 分钟一轮逐品种串行, 全表一轮超 kLvlTick (未处理: 按族 / 主机并发, 或按时段表 Session.hpp 只轮在市的, 收盘后留一段补末根).
//     取数线程只经骨架的 edit 并入 (持 mu_)、记脏, 从不等合成; 改 K 只经 touch (⇄ A 股的 touch: 变了的根落盘 + 记脏).
//   盘上件 (load ⇄ store; 格式在 .cpp): output/data/foreign/<级>/<码>.bin = 该品种该级的全部根 (只并不删; 并入只追加变了的根, 该级原为空则整份写;
//     起时读回有追加段即并好整份重写; 暂根不写).
//   发布: 有变 (并入 / 暂根 / 昨收 / 换日) 即发; 持 mu_ 只拷出变了的级 (KLine 块链: 只拷块指针) 与暂根 / 昨收, 合成不持 mu_:
//     ForeignView = 各级 K (未变的与上一份共享) + 暂根 + 近日窗的合成分钟 (K / 暂根未变的品种共享) + 末快照的昨收
//     + 今天之前 / 近日窗之前的值变的次数 (只数真变了的根).
//   状态 (RouteStatus, 与 A 股一路同形): 本路段 = 快照末次取到的本机时刻 / 各所 × 各级的更新格 (本轮已取 · 缺 = 末次没取到的品种).
//   线程: 快照 1 + K 2 + 发布 1, 随对象.
#pragma once

#include "api/sina/client.hpp"
#include "gui/quote/Foreign.hpp"
#include "gui/quote/services/Route.hpp"

#include <array>
#include <chrono>
#include <cstdint>
#include <optional>
#include <span>
#include <thread>
#include <vector>

namespace GUI::Quote {

class ForeignService : public Route<ForeignService, ForeignView> {
  friend Route<ForeignService, ForeignView>;

public:
  static constexpr const char *kPubName = "ForeignPublish";
  static constexpr int kTick = 3;                                         // 快照间隔 [s]
  static constexpr int kLvlTick[kLvls] = {60, 3600, 3600, 3600, 3600, 0}; // 各级 K 一轮的间隔 [s]; 0 = 每自然日
  static constexpr int kRetry = 60;                                       // 一轮没取全 → 再来的间隔 [s]
  static constexpr Lvl kCoarse = kL5m;                                    // K 线程的分段: [kL1m, kCoarse) ⇄ [kCoarse, kLvls)

  ForeignService(); // 当场读回盘上件并发布首份 (latest 恒非空), 再起线程
  ~ForeignService();

  static std::chrono::seconds tick() { return std::chrono::seconds(kTick); } // 此刻的快照节拍

private:
  struct Hosts; // 外盘各族的 host 各一条连接 (一线程一份)

  void snap();               // 快照线程
  void fill(Lvl lo, Lvl hi); // K 线程: 级 [lo, hi)
  void publish();            // 有变 → 一份 ForeignView; 发布线程 (或起线程之前) 调
  // 级 l 一轮: 有该级的品种各取一次, 回包当场并入; nullopt = 停, 否则 = 全取到
  std::optional<bool> round(Hosts &h, Lvl l);
  // 以下须持 mu_
  bool stale() const { return dirty_ || misc::today_ymd() != win_; }
  void state(RouteStatus &s) const;
  // 改 k_[k][l] 的唯一入口 (⇄ A 股的 touch): got (t 升序) 并入; 变了的根落盘, 记变了的级与最早 t, 记脏
  void touch(size_t k, Lvl l, std::span<const LvlBar> got);
  void take(const std::vector<sina::Tick> &ts);                             // 快照并入 (暂根 / 昨收)
  void take(size_t k, Lvl l, const std::vector<sina::FutBar> &bars);        // 品种 k 取到的级 l K 并入
  void load();                                                              // 盘上件 → k_ (构造时)
  void store(size_t k, Lvl l, std::span<const LvlBar> changed, bool fresh); // k_[k][l] 变了的根 → 盘上件 (追加; fresh = 并入前为空: 整份写)

  // 以下 mu_ (骨架的; dirty_ = 上次发布后以下任一有变)
  std::array<std::array<KLine, kLvls>, kForeigns> k_;        // [品种][级]
  std::array<std::array<bool, kLvls>, kForeigns> changed_{}; // [品种][级] 上次发布后变了
  std::array<LvlBar, kForeigns> tick_{};                     // ForeignView::tick
  std::array<float, kForeigns> ref_{};                       // ForeignView::ref (末快照的昨收; 快照时刻陈旧也记)
  std::array<bool, kForeigns> ticked_{};                     // [品种] 暂根 / 昨收上次发布后变了
  misc::Ymd win_ = 0;                                        // 上次发布的近日窗末日 (换日即待发布)
  uint32_t low_ = UINT32_MAX;                                // 上次发布后变了的根的最早 t
  uint64_t past_ = 0, old_ = 0;                              // ForeignView::past / old
  // 状态 (RouteStatus 的本路段; mu_)
  misc::Ymd date_ = 0;                                    // 快照末次取到的本机日 (0 = 尚未取到)
  int sec_ = 0;                                           // 同上 [当日秒]
  std::array<std::array<bool, kForeigns>, kLvls> miss_{}; // [级][品种] 末次没取到
  std::array<std::array<bool, kForeigns>, kLvls> got_{};  // [级][品种] 本轮已取 (轮起清空)

  std::thread snap_;
  std::array<std::thread, 2> fills_; // [段] K 线程
};

} // namespace GUI::Quote
