// Study — 事件研究 (持有视角): 事件 (beta/engine/risk/Event.hpp) × all.bar 日行 (原料带 features/engine/pool/Select.hpp + 直读几列) → 各条件的收益期限结构 / 卖出期限结构 / 理想 CAR / 首个可卖日
//   基准行 b = 首个能对事件作出反应的交易日的前一交易日 (b 收盘时已持有): 首篇发布时刻 ≥ 15:00 → 不晚于发布日的末个交易日; 否则 (盘前 / 盘中 / 只有日期的 0 点) → 早于发布日的末个交易日
//     (巨潮把当晚披露的公告记在次一交易日的 0 点); 反应日 (b + 1) 不在库内 / 不在 all.bar 轴的事件不计
//   期限 kTerms = T+1开 (次日开盘) + T+1 … T+kMaxDays (第 N 日收盘), 逐日 = 名义平仓时点; 收益期限结构三条线 (一律超额):
//     毛 = 名义价点 (理想, 不看可成交): T+1开 = 次日开盘 / 前收, T+N = 后复权收盘之比 (= 理想 CAR 第 N 日)
//     净 · 首个可交易 = 名义价点卖不出 (封跌停 / 停牌) 顺延到之后首个可卖的时刻, 日线近似: 逐日先看开盘 (> 跌停 → 开盘价),
//       再看盘中 (最高 > 跌停 → 按跌停价, 即打开跌停的那一刻)
//     净 · 首个可交易收盘 = 名义价点卖不出时, 名义平仓日起首个收盘价点可卖的交易日收盘
//     两净都在 settle_of 日仍卖不出时按其收盘结清 (同标签: 基准行起 kSettle 日, 更长的期限 = 名义平仓日 + kDeferDays), 再减卖出一侧税佣 (Config::fee)
//   超额 = 减基准同期收益, 基准 = 同组成员同期收益的截面中位 (Bench): 组 = 基准行当日的成员 (全A 在市 / 池成员) 按基准行前 kVolDays 日波动率分五档, 事件股落哪档比哪档
//     (随机抽股的超额中位 = 0, 波动拖累一并扣掉; 等权平均作基准时个股收益右偏 ⇒ 超额中位天然为负, 越长越高波动越负)
//     毛 / 首个可交易 = 到名义平仓时点 (T+1开 = 成员隔夜收益的中位), 首个可交易收盘 = 名义价点可卖到名义时点, 否则到实际卖出日收盘
//   卖出期限结构: 名义价点的 可卖 (有成交 ∧ 未封跌停; T+1开 = 开盘 > 跌停, T+N = 收盘价点可卖) ⇄ 停牌 两率 (互斥, 余下 = 封跌停)
//   首个可卖日 = b 之后首个 有成交 ∧ 最高 > 跌停 的交易日是第几日; 价一律取 f16 落盘值 (跌停上方一档可能与跌停同值, 判可卖偏严)
//   CAR = 理想路径: 自行 b 收盘起的后复权收盘累计超额收益 (不看可成交; 基准同上), 窗 [−kPre, kMaxDays] 日
//   分类 (各条件, 按毛的中位曲线 (smooth 平滑) 的谷底 = 预期最大跌幅; 全市场计入不足 kMinEvents 件的条件不分类, 按全市场数 ⇒ 小池里次数少的不因此滤掉):
//     强度 = 谷底 ≤ kStrongDrop 强 / ≤ kMidDrop 中 / 否则弱; 联合条件单看本池 T+20 分布, 按 hold 解除
//     危险 = 次日可卖率 (基准行次日 有成交 ∧ 最高 > 跌停) < kSevereSell
//   风险解除 (强度 ≥ 中): 两个都满足的最早期限 —— 预期剩余最大跌幅 (毛的中位曲线此后的最低点到此期之差) < kReleaseLeft ⇄ 卖出期限结构 (界面卖出图) 里卖不出 (封跌停 + 停牌)
//     的占比自此到 T+kMaxDays 都 ≤ kReleaseBlock (无读数的期不算); 卖不出一直下不来 = 期限末仍未解除 (kH)
//   卖出方案 (强度 ≥ 中): T+d开 / T+d收 (d ≤ kPlanDays) = 名义在第 d 日开盘 / 收盘卖 × 卖不出的顺延法 (首个可交易 / 首个可交易收盘); 各方案的 净超额中位 取最高 = 最优,
//     其顺延法 = 该条件的卖法 (界面的净线只画它, 两种顺延法不单列); 最优方案名义点的毛 (理想) ⇄ 预期卖出 = 照最优方案执行的实际卖出时点的中位 + 到它累计已卖出的占比
//   窗 (资产, 基准行) 上的直读 / 基准组 / 持有路径只算一次, 各条件的事件只引用; 页面取全分布, 训练按事件日分期共取毛中位, 只为中强条件求卖出方案
#pragma once

#include "beta/engine/risk/Event.hpp"
#include "features/engine/pool/Select.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/rule/Fee.hpp"
#include "lib/rule/Label.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

namespace beta::risk {

inline constexpr float kNaN = std::numeric_limits<float>::quiet_NaN();

// 期限 (横轴序): [0] = T+1开, [N] = T+N
struct Term {
  int n;     // 名义平仓日 = 基准行起第 n 个交易日
  bool open; // 名义价点 = 该日开盘 (否则收盘)
};
inline constexpr int kMaxDays = 250;
inline constexpr int kH = kMaxDays + 1;
inline constexpr std::array<Term, kH> kTerms = [] {
  std::array<Term, kH> t{};
  t[0] = {1, true};
  for (int n = 1; n <= kMaxDays; ++n)
    t[static_cast<size_t>(n)] = {n, false};
  return t;
}();
inline constexpr int kPre = 5, kPost = 25;       // CAR 窗 [−kPre, kMaxDays]; 首个可卖日看到第 kPost 日
inline constexpr int kSettle = rule::kChainDays; // 卖不出的结清: 基准行起第 kSettle 个交易日收盘 (同标签)
// 期限 t 卖不出的结清日 (基准行起第几个交易日)
constexpr int settle_of(const Term &t) { return t.n + rule::kDeferDays > kSettle ? t.n + rule::kDeferDays : kSettle; }
inline constexpr int kCarW = kPre + kMaxDays + 1;
inline constexpr int kW = (settle_of(kTerms.back()) > kPost ? settle_of(kTerms.back()) : kPost) + 1; // 直读窗 = 行 [b, b + kW)

// 一行的直读 (原值; 不在库内 = NaN / 0)
struct Cell {
  float open = kNaN, high = kNaN; // 当日开盘 / 最高 (不复权)
  float lim = kNaN;               // 次日适用跌停价 (无限制 = NaN)
  float pre = kNaN;               // 次日除权后前收 (> 0 = 在市)
  uint8_t ts = 0;                 // 当日有成交
  uint8_t eo = 0;                 // 收盘价点可成交码 (factor::stat::kEoBuy | kEoSell; 无成交 = 0)
};

// 窗 = (资产, 基准行) 一对: 同一对的事件 (多为一篇命中几个条件) 共一窗, 窗上的一切 (直读 / 基准组 / 持有路径) 只算一次
inline constexpr uint32_t kNoWin = UINT32_MAX;
struct Windows {
  std::shared_ptr<const Events> events;
  std::shared_ptr<const features::pool::Strip> strip;
  std::vector<uint32_t> win;                 // [事件] 窗 (不在库内 = kNoWin)
  std::vector<int32_t> wb;                   // [窗] 基准行
  std::vector<uint16_t> ws;                  // [窗] all.bar 轴下标
  std::vector<Cell> cell;                    // [窗 · kW]
  std::vector<float> night;                  // [行 · A] 当日隔夜收益 = 开盘 / 前收 − 1 (未读的行 / 无成交 = NaN)
  std::vector<float> vol;                    // [行 · A] 近 kVolDays 日波动率, 各池共用
  base::Csr<uint32_t> by_base;               // 基准行 → 反应日在市的窗
  std::array<uint32_t, kCondCount> market{}; // 全市场计入的事件数
  size_t wins() const { return wb.size(); }
  const Cell &at(size_t v, int k) const { return cell[v * kW + static_cast<size_t>(k)]; } // 窗 v; k = 行 − 基准行 ∈ [0, kW)
};
// 各事件的窗: 只读窗所覆盖的行 (进度 Loading = 行数); 取消 / 库判废 → nullptr
std::shared_ptr<const Windows> windows(const features::store::Lib &lib, std::shared_ptr<const features::pool::Strip> t, std::shared_ptr<const Events> ev,
                                       const std::atomic<bool> &cancel, base::Progress &prog);

// 基准: 逐个用到的基准行 b, 成员 (全A = pk 空: 行 b 在市 / 池 p 行 b 当日成员) 按波动率 (b 之前 kVolDays 日后复权日对数收益的标准差, 不足 kVolMin 日 = 缺) 分 kVolBins 档
//   + 全体一组 (波动缺的事件股比它); 每组: 自 b 收盘起到第 k 日收盘 (k ∈ [−kPre, kW)) ⇄ 到第 d 日开盘 (d ∈ [1, kPlanDays]) 的后复权收益中位
inline constexpr int kVolDays = 60, kVolMin = 40, kVolBins = 5;
inline constexpr int kGroups = kVolBins + 1, kAllGroup = kVolBins;
inline constexpr int kBk = kPre + kW;     // 收盘基准的 k 槽数 (下标 = k + kPre)
inline constexpr int kPlanDays = 20;      // 卖出方案看到第几日
inline constexpr int kBo = kPlanDays + 1; // 开盘基准的 d 槽数 (下标 = d; 0 不用)
struct Baseline {
  float ret[kBk], open[kBo];
  float at(int k) const { return ret[k + kPre]; }
};
struct Bench {
  std::vector<std::unique_ptr<Baseline>> groups; // [行 · kGroups] 只建有计入窗的组
  std::vector<const Baseline *> of;              // [窗] 未计入 = 空
};
features::PoolId member_pool(features::PoolId p); // 成员相同的池取池表里第一份
Bench bench(const Windows &w, const features::pool::Picks *pk, features::PoolId p, base::exec::ForkJoin &ex);

enum Line : int { kFirst, // 净 · 首个可交易
                  kClose, // 净 · 首个可交易收盘
                  kLines };
// 名义价点的成交状态
enum Fill : int8_t { kFillNa = -1, // 不在库内 / 名义日已不在市 (退市; 不进可卖 / 封跌停 / 停牌三率)
                     kFillOk,      // 可卖
                     kFillLimit,   // 封跌停
                     kFillHalt };  // 停牌

// 池 p 在行 r 的成员 (pk 空 = 全A在市): 依次 fn(a) ⇄ a 是否成员 (基准组 / 暴跌的池筛 / 找新条件的暴跌窗同一份)
template <class Fn>
void each_member(const features::pool::Strip &t, const features::pool::Picks *pk, features::PoolId p, size_t r, Fn &&fn) {
  if (pk) {
    for (const features::pool::Aid a : pk->of(p, t.dates[r]))
      fn(static_cast<size_t>(a));
    return;
  }
  const size_t A = t.A();
  for (size_t a = 0; a < A; ++a)
    if (t.cls[r * A + a] != features::pool::kOut)
      fn(a);
}
inline bool member(const features::pool::Strip &t, const features::pool::Picks *pk, features::PoolId p, size_t r, size_t a) {
  return pk ? std::ranges::binary_search(pk->of(p, t.dates[r]), static_cast<features::pool::Aid>(a)) : t.cls[r * t.A() + a] != features::pool::kOut;
}

struct Filter {
  features::PoolId pool = features::kAllPool; // 全市场 = 不按池筛, 基准全A
  rule::Fee fee;
  bool operator==(const Filter &) const = default;
};

struct Dist {
  uint32_t n = 0;
  float mean = kNaN, med = kNaN, p5 = kNaN, p25 = kNaN, p75 = kNaN, p95 = kNaN;
  float neg = kNaN; // 负收益占比
};

// 首个可卖日的档: 1 / 2 / 3 / 4–5 / 6–10 / 10 日以上 (含窗内都不可卖)
inline constexpr int kSellBins = 6;
inline constexpr const char *kSellBinNames[kSellBins] = {"1", "2", "3", "4-5", "6-10", ">10"};
constexpr int sell_bin(int k) { return k == 1 ? 0 : k == 2          ? 1
                                                : k == 3            ? 2
                                                : k >= 4 && k <= 5  ? 3
                                                : k >= 6 && k <= 10 ? 4
                                                                    : 5; }
// 卖出方案: 下标 p → 第 plan_day(p) 日 开盘 / 收盘 名义卖 × 卖不出的顺延法 plan_line(p) (kFirst 首个可交易 / kClose 首个可交易收盘)
inline constexpr int kPlans = 4 * kPlanDays;
constexpr int plan_day(int p) { return p / 4 + 1; }
constexpr bool plan_open(int p) { return p / 2 % 2 == 0; }
constexpr Line plan_line(int p) { return p % 2 ? kClose : kFirst; }
// 名义点 (第 d 日 开盘 / 收盘, d ≤ kPlanDays) 的下标: 方案 p 的名义点 = ideal_of(p) (与顺延法无关)
inline constexpr int kIdeal = 2 * kPlanDays;
constexpr int ideal_of(int p) { return 2 * (plan_day(p) - 1) + (plan_open(p) ? 0 : 1); }
// 实际卖出时点 (时间序): 基准行起第 k 日 开盘 ⇄ 收盘 (盘中打开跌停按跌停价卖的记作当日收); −1 = 不可算
constexpr int8_t exit_slot(int k, bool close) { return static_cast<int8_t>(2 * k + (close ? 1 : 0)); }
constexpr int exit_day(int8_t s) { return s / 2; }
constexpr bool exit_close(int8_t s) { return s % 2; }
static_assert(exit_slot(rule::kChainDays + kPlanDays + rule::kDeferDays, true) < INT8_MAX, "exit_slot 是 8 位");

// 分类
inline constexpr uint32_t kMinEvents = 50;                      // 全市场计入不足它的条件不分类 (界面不列)
inline constexpr float kStrongDrop = -0.10f, kMidDrop = -0.05f;
inline constexpr float kJointNeg = 0.70f;                       // 联合条件: 本池 T+20 跑输率下限
inline constexpr float kSevereSell = 0.6f;                      // 危险: 次日可卖率低于它
inline constexpr float kReleaseLeft = 0.03f;                    // 解除: 预期剩余最大跌幅低于它
inline constexpr float kReleaseBlock = 0.1f;                    // 解除: 卖不出的占比自此都不高于它
// 期限曲线的平滑 (逐日中位在长期限上事件少而抖; 分类与显示同一份): 期 h 取 [h − k, h + k] 内有限值的中位, k = ⌊日数 / 10⌋ (T+10 之前与 T+1开 不动)
void smooth(const float *y, float *out);

enum Band : int { kBandMed,
                  kBandLo, // 25%
                  kBandHi, // 75%
                  kBands };

// 重叠: 计入事件的窗与别的条件共用 = 共窗 (多为同一篇命中几个条件); 独占 = 不与任何别的条件共窗 → 独占事件的读数 (谷底期限的毛超额中位) = 剥掉同篇别的条件后本条件自己的份
inline constexpr size_t kOverlapTop = 8; // 共窗最多的别的条件列几个

struct CondStat {
  uint32_t events = 0;  // 计入的事件
  uint32_t outside = 0; // 不在库内的 (不受池筛)
  uint32_t market = 0;  // 全市场全期计入的 (不受池 / 期筛; 分类门槛 kMinEvents 按它)
  Dist gross[kH];       // 毛超额分布
  float net[kH];        // 最优卖法逐期净超额中位
  float curve[2][kH];   // 收益图的显示曲线 (smooth 平滑后的中位; 统计时算一次, 界面每帧只画): [0] = 毛 / [1] = 净 (最优方案的卖法; 无方案 = NaN)
  float ok[kH];         // 名义价点可卖率 (无事件 = NaN)
  float halt[kH];       // 名义价点停牌率
  uint32_t sell_n = 0;  // 首个可卖日可判的事件数 (窗未被库末截断)
  uint32_t sell[kSellBins] = {};
  float car[kBands][kCarW];                    // 理想路径
  std::vector<std::pair<int, uint32_t>> years; // 事件日年 → 事件数 (升序)
  // 分类 + 卖出方案
  float drop = kNaN; // 毛的中位曲线 (平滑) 谷底
  int trough = -1;   // 谷底所在期限下标 (−1 = 无)
  Strength strength = kWeak;
  int release = -1, release_left = -1, release_block = -1; // 风险解除的期限下标 = max(预期剩余最大跌幅 < kReleaseLeft 的, 卖不出自此 ≤ kReleaseBlock 的); −1 = 不进风控 (强度弱), kH = 期限末仍未解除
  float open1 = kNaN;                                      // 次日开盘的超额中位 (= 毛 T+1开)
  float sell1 = kNaN;                                      // 次日可卖率
  bool severe = false;                                     // 危险
  float plan[kPlans];                                      // 各方案的净超额中位 (减卖出税佣)
  int best = -1;                                           // 最优方案 (强度 < 中 / 无 = −1); plan_line(best) = 该条件的卖法
  float ideal = kNaN;                                      // 最优方案名义点的毛超额中位 (理想: 名义点即卖得掉)
  // 预期卖出 = 照最优方案执行 (名义点卖不出按其卖法顺延) 实际卖出时点的中位 (exit_slot; −1 = 无) ⇄ 到该时点累计已卖出的占比
  int8_t expect = -1;
  float expect_rate = kNaN;
  // 重叠
  uint32_t solo = 0;                                // 独占的事件
  float solo_med = kNaN;                            // 独占事件的中位
  std::vector<std::pair<CondId, uint32_t>> overlap; // 共窗最多的别的条件 → 共窗事件数 (降序, 至多 kOverlapTop)
};

// 一窗的持有路径 (与条件无关: 同窗的各条件事件共用)
struct Holding {
  float gross[kH]; // 名义价点的毛超额
  Fill fill[kH];   // 名义价点的成交
  int8_t sell;     // 首个可卖日 (0 = 窗内都不可卖, −1 = 窗被库末截断)
};
struct Plans {
  float plan[kPlans]; // 各方案的净超额
};
struct Path : Holding, Plans {
  float net[kLines][kH];
  int8_t exit[kPlans]; // 各方案的实际卖出时点 (exit_slot; 不可算 = −1)
  float ideal[kIdeal]; // 各名义点的毛超额
  float pre[kPre + 1]; // 理想 CAR 的第 −kPre … 0 日 (其后第 k 日 = 毛 T+k)
};
static_assert(kTerms[1].n == 1 && !kTerms[1].open && kTerms[kMaxDays].n == kMaxDays, "CAR: 期限 h ≥ 1 = 第 h 日收盘");

// 持有路径 (与期无关: 同池各期的统计共用一份)
struct Paths {
  std::vector<uint32_t> slot; // [窗] → path 下标 (未计入任何事件的窗 = kNoWin)
  std::unique_ptr<Path[]> path;
};
struct Study {
  std::vector<CondStat> conds;                                                                           // [条件]
  std::vector<uint32_t> rows;                                                                            // 计入的事件 (Events::events 下标), 条件序 (条件内事件日升序)
  uint32_t lo[kCondCount + 1]{};                                                                         // 条件 c 的行 = rows[lo[c], lo[c + 1])
  std::shared_ptr<const Paths> paths;                                                                    // 页面留存
  const Path &path_of(const Windows &w, uint32_t e) const { return paths->path[paths->slot[w.win[e]]]; } // 计入的事件 e 的路径
};
Study study(const Windows &w, const Bench &bm, const rule::Fee &fee, base::exec::ForkJoin &ex);

inline constexpr base::Ymd kSplit = 20210101;
enum PeriodId : int { kAll,
                      kIn,
                      kOut,
                      kPeriodN };
constexpr PeriodId period_of(base::Ymd d) { return d < kSplit ? kIn : kOut; }
struct PeriodStat {
  uint32_t events = 0;
  float drop = kNaN;
};
struct Studies {
  Study full;
  std::array<PeriodStat, kCondCount> in, out;
};
struct StudyTime {
  double path = 0, stats = 0;
};
Studies fit_study(const Windows &w, const Bench &bm, const rule::Fee &fee, const Study *have, base::exec::ForkJoin &ex, StudyTime &time);

} // namespace beta::risk
