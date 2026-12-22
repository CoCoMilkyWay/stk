// Study — 事件研究: 事件 (beta/risk/Event.hpp) × all.bar 日行 (原料带 features/pool/Select.hpp + 直读几列) → 各条件的收益分布 / CAR / 次日开盘与首个可卖日
//   基准行 b = 不晚于发布日的末个交易日 r0 + 对齐偏移 shift (0 = 发布日收盘后才可知, 巨潮多为当晚披露 ⇄ −1 = 发布日盘前已知); 早于库首日 / 晚于库末日 / 不在 all.bar 轴的事件不计
//   视角: 持有 = 行 b 收盘已持有, 自 b 起算 ⇄ 买入 = 行 b + 1 收盘建仓 (反应过后再买), 自 b + 1 起算
//   期限 = 日层的持有期 (lib/rule/Label.hpp HOLDS_AT_L_1day) = 名义平仓时点; 收益一律可成交, 名义时点卖不出 (封跌停 / 停牌) 按卖出法顺延:
//     首个可交易 = 名义时点之后首个可卖价点 = 标签 lb_<h> (分钟价点, 标签协议表 2)
//     首个可交易收盘 = 名义平仓日起首个收盘价点可卖的交易日收盘 (T+1O 自次日收盘起)
//     两法都在基准行起 kSettle 个交易日仍卖不出时按其收盘结清 (同标签); 再减税佣 (Config::fee; 持有 = 卖出一侧, 买入 = 两侧); 买入另须建仓价点可买
//   超额 = 减基准同期收益 (基准 = 全A / 池成员 的后复权收盘日收益等权, bench): 首个可交易收盘 = 到实际卖出日, 首个可交易 = 到名义平仓日 (T+1O 无开盘基准 → 不算)
//   次日开盘可卖 = 次日有成交 ∧ 开盘 > 跌停; 首个可卖日 = b 之后首个 有成交 ∧ 最高 > 跌停 的交易日是第几日 (价取 f16 落盘值: 跌停上方一档可能与跌停同值, 偏严)
//   CAR = 理想路径: 自行 b 收盘起的后复权收盘累计收益 (不看可成交; 原始 / 超额), 窗 [−kPre, kCar] 日
#pragma once

#include "beta/risk/Event.hpp"
#include "features/pool/Select.hpp"
#include "lib/rule/Fee.hpp"
#include "lib/rule/Label.hpp"
#include "lib/rule/Sec.hpp"

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <span>
#include <utility>
#include <vector>

namespace beta::risk {

inline constexpr float kNaN = std::numeric_limits<float>::quiet_NaN();

inline constexpr rule::HoldId kHolds[] = {rule::kHoldT1O, rule::kHoldT1, rule::kHoldT2, rule::kHoldT3, rule::kHoldT5, rule::kHoldT20};
inline constexpr int kH = static_cast<int>(std::size(kHolds));
inline constexpr int kPre = 5, kCar = 20, kPost = 25; // CAR 窗 [−kPre, kCar]; 首个可卖日看到第 kPost 日
inline constexpr int kSettle = rule::kChainDays;      // 卖不出的结清: 基准行起第 kSettle 个交易日收盘 (同标签)
inline constexpr int kCarW = kPre + kCar + 1;
inline constexpr int kLo = -kPre - 1, kHi = (kPost > kSettle ? kPost : kSettle) + 2; // 窗 = 行 [r0 + kLo, r0 + kHi] (容对齐偏移 −1 与买入视角 +1)
inline constexpr int kW = kHi - kLo + 1;
inline constexpr int kLabLo = -1, kLabs = 3; // 标签只取行 [r0 − 1, r0 + 1] (两视角 × 两偏移的基准行)

// 一行的直读 (原值; 不在库内 = NaN / 0)
struct Cell {
  float open = kNaN, high = kNaN; // 当日开盘 / 最高 (不复权)
  float lim = kNaN;               // 次日适用跌停价 (无限制 = NaN)
  float pre = kNaN;               // 次日除权后前收 (> 0 = 在市)
  uint8_t ts = 0;                 // 当日有成交
  uint8_t eo = 0;                 // 收盘价点可成交码 (factor::stat::kEoBuy | kEoSell; 无成交 = 0)
};
struct Lab {
  float lv[kH] = {kNaN, kNaN, kNaN, kNaN, kNaN, kNaN}; // lb_<h> (门控外 / 非有限 = NaN)
};
static_assert(kH == 6);

struct Windows {
  std::shared_ptr<const Events> events;
  std::shared_ptr<const features::pool::Strip> strip;
  std::vector<int32_t> r0;                                                                      // [事件] 不晚于发布日的末个原料带行 (−1 = 不在库内)
  std::vector<uint16_t> sub;                                                                    // [事件] all.bar 轴下标
  std::vector<Cell> cell;                                                                       // [事件 · kW]
  std::vector<Lab> lab;                                                                         // [事件 · kLabs]
  const Cell &at(size_t e, int k) const { return cell[e * kW + static_cast<size_t>(k - kLo)]; } // k = 行 − r0
  const Lab &lab_at(size_t e, int k) const { return lab[e * kLabs + static_cast<size_t>(k - kLabLo)]; }
};
// 各事件的窗: 只读窗所覆盖的行 (进度: 行数); 取消 / 库判废 → nullptr
std::shared_ptr<const Windows> windows(const features::store::Lib &lib, std::shared_ptr<const features::pool::Strip> t, std::shared_ptr<const Events> ev,
                                       const features::pool::Cancel *cancel, const features::pool::Tick &tick);

// 基准指数 [原料带行]: 首行 1, 逐日 × (1 + 当日成员后复权收盘日收益的等权均值); 成员 = 全A (pk 空: 前一行在市) / 池 p 当日成员
std::vector<double> bench(const features::pool::Strip &t, const features::pool::Picks *pk, features::PoolId p);

enum View : int { kViewHold,
                  kViewBuy,
                  kViews };
enum Exit : int { kExitFirst, // 首个可交易
                  kExitClose, // 首个可交易收盘
                  kExits };
enum Ref : int { kRaw,
                 kExcess,
                 kRefs };
enum Period : int { kPeriodAll,
                    kPeriodIn,
                    kPeriodOut,
                    kPeriods };

struct Filter {
  features::PoolId pool = features::kAllPool; // 全市场 = 不按池筛, 基准全A
  int split = 2022;                           // 样本切分年: 事件日年 < split = 样本内
  int period = kPeriodAll;
  uint8_t boards = static_cast<uint8_t>((1u << rule::kBoardCount) - 2); // 位 = rule::Board (缺省除未知全开)
  int shift = 0;                                                        // 对齐偏移 (0 / −1)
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
  uint32_t events = 0;  // 过滤后计入的事件
  uint32_t outside = 0; // 不在库内的 (不受过滤)
  Dist d[kViews][kExits][kRefs][kH];
  uint32_t next_n = 0;             // 次日在库内的事件数 (下两项的分母)
  float stuck = kNaN, susp = kNaN; // 次日开盘不可卖 (跌停或停牌) / 次日停牌 占比
  uint32_t sell_n = 0;             // 首个可卖日可判的事件数 (窗未被库末截断)
  uint32_t sell[kSellBins] = {};
  float car[kRefs][kBands][kCarW];             // 理想路径
  std::vector<std::pair<int, uint32_t>> years; // 事件日年 → 事件数 (升序)
};

struct Row {
  uint32_t ev = 0;                    // Events::events 下标
  float y[kViews][kExits][kRefs][kH]; // 可成交收益 (不可算 = NaN)
  int8_t sell = -1;                   // 首个可卖日 (0 = 窗内都不可卖, −1 = 窗被库末截断)
  int8_t stuck = -1;                  // 次日: 0 = 开盘可卖 / 1 = 开盘跌停 / 2 = 停牌 (−1 = 次日不在库内)
};

struct Study {
  std::vector<CondStat> conds;   // [条件]
  std::vector<Row> rows;         // 计入的事件, 条件序 (条件内事件日升序)
  uint32_t lo[kCondCount + 1]{}; // 条件 c 的行 = rows[lo[c], lo[c + 1])
};
Study study(const Windows &w, std::span<const double> bench, const features::pool::Picks *pk, const Filter &f);

} // namespace beta::risk
