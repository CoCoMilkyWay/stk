// 外盘的当日一路 (见 Foreign.hpp; 与 A 股一路 StockService 对仗, 同一骨架 Route.hpp): 品种表全部品种的各级 K, 常驻内存 + 盘上件, 有变即发布一份 Live (latest();
//   只填外盘的部分: days[kForeign] + 原始根 extra.foreign).
//   取数 (新浪, 一拍一试, 取不到就是这一拍没有; 缺的由下一拍补回); 在不在市一律按时段表 (Session.hpp; 段尾延 kSlack: 段末未全核 / 末根与结算价晚到):
//     快照线程 (snap; 一批): 每 kTick 一批此刻在市的品种 + 尚无昨收的 (休市的快照不变, 不取) (hq.sinajs.cn, 经代理池 IpPool.hpp, 与 A 股快照共用出口) →
//       此刻所在分钟的暂根 (ForeignView::tick: 自同刻的 1 分钟根起, 高 / 低取极, 收取后; 1 分钟 K 取到该刻即撤); 末快照的昨收另记;
//     K 线程 (fill; kFillers 条, 一条各 host 各一条连接, ⇄ A 股的分钟 K 线程): 每 kPoll 扫一遍, 到点的 (品种, 级) 入队 (级由细到粗, 级内按表序; 在队 / 在取的不重入),
//       各条逐个取, 回包当场并入; 粗级 (≥ kCoarse: 回包大) 同时在取至多 kFillers / 2, 不挡 1 分钟;
//       按条数取的族 (外汇 / 美元 / 数字币) 只取 自末根 (1 分钟 K) / 断链待补起点 (粗分钟 K) 盖到此刻 的根数 (⇄ A 股分钟 K 的 n), 从未取到 = 取满:
//       到点 = 从未取到 / 1 分钟 K 距末次取到满 kMinTick ∧ 其间 (含末次时未定稿的那段) 开过市 / 粗分钟 K 有断链待补 / 日 K 其间过了一个有交易的收盘 (+ kSlack);
//       断链 (合成只在细级无点处用粗根 ⇒ 1 分钟 K 接得上时粗分钟 K 不取): 1 分钟 K 回包首根晚于原末根 = 其间没盯住, 待补起点 = 原末根, 交给粗一级;
//         粗级取到首根不晚于待补起点 = 补上, 否则接着交给再粗一级 (分钟级都够不着的由日 K 兜);
//       没取到的只它隔 kRetry 再试 (新浪偶发空回包, 同一码重取即有). 1 分钟 K 外盘期货 / 国内期货约 1023 根, 全球指数 = 当日分时.
//     取数线程只经骨架的 edit 并入 (持 mu_)、记脏, 从不等合成; 改 K 只经 touch (⇄ A 股的 touch: 变了的根落盘 + 记脏).
//   盘上件 (load ⇄ store; 格式在 .cpp): output/data/foreign/<级>/<码>.bin = 该品种该级的全部根 (只并不删; 并入只追加变了的根, 该级原为空则整份写;
//     起时读回追加段只在内存并好, 长过基段 1/8 (至少一块) / 末根写到一半才整份重写; 暂根不写)
//     + seen.bin = 各 (品种, 级) 末次取到的时刻 + 断链待补起点 (⇄ A 股 live.bin 的待补区间: 进度随根落盘, 重启照它续, 不重拉;
//     先交出断链, 再落根, 末了记时刻、清本级待补; 一格 8 字节原位写 ⇒ 崩在其间只多取一次; 按码认, 品种表增删都对得上;
//     码表同本次 (逐行同码) 即就地续用, 否则按本次品种表重写 (⇄ A 股 live.bin 同布局就地续用)).
//     盘上目录随对象独占 (misc::DirLock: 另一进程正用着即断言).
//   发布: 有变 (并入 / 暂根 / 昨收 / 换日 / 交接) 即发; 持 mu_ 只拷出变了的级 (KLine 块链: 只拷块指针) 与暂根 / 昨收 / 交接, 合成不持 mu_:
//     原始根 ForeignView = 各级 K (未变的与上一份共享) + 暂根 + 近日窗的合成分钟 + 末快照的昨收 + 今天之前 / 近日窗之前的值变的次数 (只数真变了的根);
//     合成分钟各品种只重合受波及的日 (余与上一份共享): 根 / 暂根自 t 起变了 ⇒ 锚点只在 t 前一个日 K 跨度 (粗根取舍的最大跨度) 之内变,
//     其前末个 1 分钟根 (恒为锚点) 之前的槽两端锚点都没变 ⇒ 自该根所在日起重合 (无此根 = 全窗; 在途的根钉在此刻 ⇒ t 取不晚于此刻); 昨收不进合成.
//     当日 [品种] = foreign_today: 交接 (PriceLib 每次定下即 bind: ForeignHandoff, ⇄ A 股一路的 BasketHandoff) 的末日之后已开窗的那日合到此刻, 前收 = 交接的末日收;
//       未交接 = 此刻已过完的末日, 前收取近日窗 / 昨收; 与上一份逐品种比 (same_day), 同值沿用其指针 (⇄ A 股一路的个股 / 篮子).
//   状态 (RouteStatus, 与 A 股一路同形): 本路段 = 快照末次取到的本机时刻 / 各所 × 各级的更新格 (到点待取 (含在取) · 缺 = 有断链待补的品种 · 失败 = 末次没取到的品种).
//   线程: 快照 1 + K kFillers + 发布 1, 随对象.
#pragma once

#include "api/sina/client.hpp"
#include "gui/quote/Foreign.hpp"
#include "gui/quote/services/IpPool.hpp"
#include "gui/quote/services/Route.hpp"
#include "misc/mapped.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <ctime>
#include <deque>
#include <span>
#include <thread>
#include <utility>
#include <vector>

namespace GUI::Quote {

struct ForeignHandoff;

class ForeignService : public Route<ForeignService, Live> {
  friend Route<ForeignService, Live>;

public:
  static constexpr const char *kPubName = "ForeignPublish";
  static constexpr int kTick = 3;      // 快照间隔 [s]
  static constexpr int kMinTick = 60;  // 1 分钟 K 距末次取到满此再取 [s] (其间休市不取)
  static constexpr int kRetry = 60;    // 没取到 → 再试的间隔 [s]
  static constexpr int kPoll = 5;      // K 线程扫到点的间隔 [s]
  static constexpr int kSlack = 10;    // 时段表的余量 [分]: 段尾 / 收盘后再盯这么久
  static constexpr int kFillers = 8;   // K 线程数
  static constexpr Lvl kCoarse = kL5m; // 粗级 [kCoarse, kLvls): 同时在取至多 kFillers / 2

  ForeignService(); // 当场读回盘上件并发布首份 (latest 恒非空), 再起线程
  ~ForeignService();

  void bind(const ForeignHandoff &h); // 交接换上, 催发 (PriceLib 定下交接即调; ⇄ StockService::bind)

private:
  struct Hosts; // 外盘各族的 host 各一条连接 (一线程一份)

  void snap();    // 快照线程
  void fill();    // K 线程
  void publish(); // 有变 → 一份 Live (原始根 + 当日); 发布线程 (或起线程之前) 调
  // 以下须持 mu_
  bool stale() const { return dirty_ || misc::today_ymd() != win_; }
  void state(RouteStatus &s) const;
  std::chrono::seconds tick() const { return std::chrono::seconds(kTick); }                                         // 此刻的快照节拍
  std::chrono::seconds retry(int fails) const { return ip_pool().on() ? std::chrono::seconds(0) : backoff(fails); } // 快照连败: 开了代理池不退避, 否则翻倍退避
  void scan(std::time_t now);                                                                                       // 到点的 (品种, 级) 入队 (不在队 / 在取的), 唤醒 K 线程
  void mark(size_t k, uint32_t t) { since_[k] = since_[k] ? std::min(since_[k], t) : t, dirty_ = true; }            // 品种 k 的根 / 暂根自 t 起变了
  // 改 k_[k][l] 的唯一入口 (⇄ A 股的 touch): got (t 升序) 并入; 变了的根落盘, 记变了的级与最早 t, 记脏
  void touch(size_t k, Lvl l, std::span<const LvlBar> got);
  void take(const std::vector<sina::Tick> &ts);                             // 快照并入 (暂根 / 昨收)
  void take(size_t k, Lvl l, const std::vector<sina::FutBar> &bars);        // 品种 k 取到的级 l K 并入 (没补上的断链先交给粗一级)
  void relay(size_t k, Lvl l, uint32_t g);                                  // 断链待补起点 g 交给 k 比 l 粗的下一分钟级 (无则日 K 兜): gap_ + seen.bin 一格
  void stamp(size_t k, Lvl l, std::time_t t);                               // 记 (k, l) 末次取到 t、清其待补: fetched_ / gap_ + seen.bin 两格 (该次的根落盘之后)
  void load();                                                              // 盘上件 → k_ / fetched_, seen.bin 码表同本次即就地映射, 否则按本次品种表重写并映射 (构造时)
  void store(size_t k, Lvl l, std::span<const LvlBar> changed, bool fresh); // k_[k][l] 变了的根 → 盘上件 (追加; fresh = 并入前为空: 整份写)

  misc::DirLock own_; // 盘上目录 (构造即独占)
  int ear_ = -1;      // 在代理池的登记 (换了出口即 kick)
  // 以下 mu_ (骨架的; dirty_ = 上次发布后以下任一有变)
  std::array<std::array<KLine, kLvls>, kForeigns> k_;               // [品种][级]
  std::array<std::array<bool, kLvls>, kForeigns> changed_{};        // [品种][级] 上次发布后变了
  std::array<LvlBar, kForeigns> tick_{};                            // ForeignView::tick
  std::array<float, kForeigns> ref_{};                              // ForeignView::ref (末快照的昨收; 快照时刻陈旧也记)
  std::array<uint32_t, kForeigns> since_{};                         // [品种] 上次发布后变了的根 / 暂根的最早 t (0 = 没变): 近日窗受波及的日重合
  misc::Ymd win_ = 0;                                               // 上次发布的近日窗末日 (换日即待发布)
  uint32_t low_ = UINT32_MAX;                                       // 上次发布后变了的根的最早 t
  uint64_t past_ = 0, old_ = 0;                                     // ForeignView::past / old
  std::shared_ptr<const ForeignHandoff> hand_;                      // 交接; 空 = 未 bind
  std::array<std::array<std::time_t, kLvls>, kForeigns> fetched_{}; // [品种][级] 末次取到 (请求发出的本机时刻; 0 = 从未 / 盘上无根)
  std::array<std::array<uint32_t, kLvls>, kForeigns> gap_{};        // [品种][级] 断链待补起点 (墙钟绝对分: 细级覆盖止于此; 0 = 无; 只粗分钟级有)
  std::array<std::array<std::time_t, kLvls>, kForeigns> retry_{};   // [品种][级] 没取到: 此前不再试
  std::condition_variable cv_;                                      // K 线程: 有可取 / 到扫的时刻 / 停
  std::deque<std::pair<size_t, Lvl>> todo_;                         // 待取的 (品种, 级): 级由细到粗
  size_t coarse_ = 0;                                               // 粗级在取数
  Clock::time_point scan_{};                                        // 下次扫到点的时刻
  misc::Mapped map_;                                                // seen.bin 的映射
  // 状态 (RouteStatus 的本路段; mu_)
  misc::Ymd date_ = 0;                                    // 快照末次取到的本机日 (0 = 尚未取到)
  int sec_ = 0;                                           // 同上 [当日秒]
  std::array<std::array<bool, kForeigns>, kLvls> miss_{}; // [级][品种] 末次没取到
  std::array<std::array<bool, kForeigns>, kLvls> due_{};  // [级][品种] 到点待取 (含在取)

  std::thread snap_;
  std::vector<std::thread> fillers_;
};

} // namespace GUI::Quote
