// Study — 事件研究 (持有视角): 事件 (beta/risk/Event.hpp) × all.bar 日行 (原料带 features/pool/Select.hpp + 直读几列) → 各条件的收益期限结构 / 卖出期限结构 / 理想 CAR / 首个可卖日
//   基准行 b = 首个能对事件作出反应的交易日的前一交易日 (b 收盘时已持有): 首篇发布时刻 ≥ 15:00 → 不晚于发布日的末个交易日; 否则 (盘前 / 盘中 / 只有日期的 0 点) → 早于发布日的末个交易日
//     (巨潮把当晚披露的公告记在次一交易日的 0 点); 反应日 (b + 1) 不在库内 / 不在 all.bar 轴的事件不计
//   期限 kTerms = T+1O (次日开盘) + T+1 … T+kMaxDays (第 N 日收盘), 逐日 = 名义平仓时点; 收益期限结构三条线 (一律超额):
//     毛 = 名义价点 (理想, 不看可成交): T+1O = 次日开盘 / 前收, T+N = 后复权收盘之比 (= 理想 CAR 第 N 日)
//     净 · 首个可交易 = 名义价点卖不出 (封跌停 / 停牌) 顺延到之后首个可卖的时刻, 日线近似: 逐日先看开盘 (> 跌停 → 开盘价),
//       再看盘中 (最高 > 跌停 → 按跌停价, 即打开跌停的那一刻)
//     净 · 首个可交易收盘 = 名义平仓日起首个收盘价点可卖的交易日收盘 (T+1O 自次日收盘起)
//     两净都在 settle_of 日仍卖不出时按其收盘结清 (同标签: 基准行起 kSettle 日, 更长的期限 = 名义平仓日 + kDeferDays), 再减卖出一侧税佣 (Config::fee)
//   超额 = 减基准同期收益 (基准 = 全A / 池成员 等权, Bench): 毛 / 首个可交易 = 到名义平仓时点 (T+1O = 基准隔夜), 首个可交易收盘 = 到实际卖出日收盘
//   卖出期限结构: 名义价点的 可卖 (有成交 ∧ 未封跌停; T+1O = 开盘 > 跌停, T+N = 收盘价点可卖) ⇄ 停牌 两率 (互斥, 余下 = 封跌停)
//   首个可卖日 = b 之后首个 有成交 ∧ 最高 > 跌停 的交易日是第几日; 价一律取 f16 落盘值 (跌停上方一档可能与跌停同值, 判可卖偏严)
//   CAR = 理想路径: 自行 b 收盘起的后复权收盘累计超额收益 (不看可成交), 窗 [−kPre, kMaxDays] 日
#pragma once

#include "beta/risk/Event.hpp"
#include "features/pool/Select.hpp"
#include "lib/rule/Fee.hpp"
#include "lib/rule/Label.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

namespace beta::risk {

inline constexpr float kNaN = std::numeric_limits<float>::quiet_NaN();

// 期限 (横轴序): [0] = T+1O, [N] = T+N
struct Term {
  int n;     // 名义平仓日 = 基准行起第 n 个交易日
  bool open; // 名义价点 = 该日开盘 (否则收盘)
};
inline constexpr int kMaxDays = 100;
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
inline constexpr int kAfterClose = 15 * 60;                                                          // 发布时刻 ≥ 它 = 收盘后

// 一行的直读 (原值; 不在库内 = NaN / 0)
struct Cell {
  float open = kNaN, high = kNaN; // 当日开盘 / 最高 (不复权)
  float lim = kNaN;               // 次日适用跌停价 (无限制 = NaN)
  float pre = kNaN;               // 次日除权后前收 (> 0 = 在市)
  uint8_t ts = 0;                 // 当日有成交
  uint8_t eo = 0;                 // 收盘价点可成交码 (factor::stat::kEoBuy | kEoSell; 无成交 = 0)
};

struct Windows {
  std::shared_ptr<const Events> events;
  std::shared_ptr<const features::pool::Strip> strip;
  std::vector<int32_t> b;                                                                 // [事件] 基准行 (−1 = 不在库内)
  std::vector<uint16_t> sub;                                                              // [事件] all.bar 轴下标
  std::vector<Cell> cell;                                                                 // [事件 · kW]
  std::vector<float> night;                                                               // [行 · A] 当日隔夜收益 = 开盘 / 前收 − 1 (未读的行 / 无成交 = NaN)
  const Cell &at(size_t e, int k) const { return cell[e * kW + static_cast<size_t>(k)]; } // k = 行 − b ∈ [0, kW)
};
// 各事件的窗: 只读窗所覆盖的行 (进度: 行数); 取消 / 库判废 → nullptr
std::shared_ptr<const Windows> windows(const features::store::Lib &lib, std::shared_ptr<const features::pool::Strip> t, std::shared_ptr<const Events> ev,
                                       const features::pool::Cancel *cancel, const features::pool::Tick &tick);

// 基准 [原料带行] (成员 = 全A (pk 空: 前一行在市) / 池 p 当日成员, 等权): 收盘指数 (首行 1, 逐日 × (1 + 后复权收盘日收益均值)) + 当日隔夜收益均值
struct Bench {
  std::vector<double> close;
  std::vector<float> night;
};
Bench bench(const Windows &w, const features::pool::Picks *pk, features::PoolId p);

enum Line : int { kGross, // 毛 (理想)
                  kFirst, // 净 · 首个可交易
                  kClose, // 净 · 首个可交易收盘
                  kLines };
// 名义价点的成交状态
enum Fill : int8_t { kFillNa = -1, // 不在库内
                     kFillOk,      // 可卖
                     kFillLimit,   // 封跌停
                     kFillHalt };  // 停牌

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
enum Band : int { kBandMed,
                  kBandLo, // 25%
                  kBandHi, // 75%
                  kBands };

struct CondStat {
  uint32_t events = 0;  // 计入的事件
  uint32_t outside = 0; // 不在库内的 (不受池筛)
  Dist d[kLines][kH];
  float ok[kH];        // 名义价点可卖率 (无事件 = NaN)
  float halt[kH];      // 名义价点停牌率
  uint32_t sell_n = 0; // 首个可卖日可判的事件数 (窗未被库末截断)
  uint32_t sell[kSellBins] = {};
  float car[kBands][kCarW];                    // 理想路径
  std::vector<std::pair<int, uint32_t>> years; // 事件日年 → 事件数 (升序)
};

struct Row {
  uint32_t ev = 0;     // Events::events 下标
  float y[kLines][kH]; // 超额收益 (不可算 = NaN)
  Fill fill[kH];       // 名义价点的成交
  int8_t sell = -1;    // 首个可卖日 (0 = 窗内都不可卖, −1 = 窗被库末截断)
};

struct Study {
  std::vector<CondStat> conds;   // [条件]
  std::vector<Row> rows;         // 计入的事件, 条件序 (条件内事件日升序)
  uint32_t lo[kCondCount + 1]{}; // 条件 c 的行 = rows[lo[c], lo[c + 1])
};
Study study(const Windows &w, const Bench &bench, const features::pool::Picks *pk, const Filter &f);

} // namespace beta::risk
