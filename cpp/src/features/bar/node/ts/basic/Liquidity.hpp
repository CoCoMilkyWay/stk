#pragma once

// =============================================================================
// Liquidity - 流动性窗口量 (Bar 档; 成本模型 alpha/cost/Model.hpp 的逐股窗口输入, 也是普通特征)
// =============================================================================
//   Range30m (onMinute): hl_30m = 近 30 个连续竞价分钟 (本行及以前, 当日内; 撮合 / 竞价段的行不进窗) 里有成交的 bar 的 ln(高 / 低) 均值;
//                        窗内无成交 → NaN. 日内态, 跨日清零 (不进 snap)
//   LiqDay   (onClose):  窗口集 kDayWins (DayWin.hpp) 各窗 = 近 N 个交易日 (含当日) 有成交日的均值, 窗内有成交日 < N / 2 → NaN:
//                        amount_{N}d   日成交额 (元)
//                        hl_{N}d    ln(日高 / 日低)
//                        illiq_{N}d Amihud 非流动性 |r_D| / 日成交额 (亿元); r_D = 后复权收盘对上一有成交日 (首个有成交日无 r, 不计)
//                        日窗跨天进 snap; 停牌 / 无成交日占窗不计
//   本 TU (features/compute/FeedBar.cpp) precise-math: 有限性用 isfinite 判.
// =============================================================================

#include "base/container/Ring.hpp"
#include "features/node/stat/DayWin.hpp"
#include "features/schema/Input.hpp"

#include <cmath>
#include <cstddef>

namespace features::node {

class Range30m {
  static constexpr size_t kWin = 30;
  static constexpr uint32_t kContRow = 15; // L_1min 行 15 = 09:30 起的首个连续竞价分钟

public:
  enum Out : size_t { value,
                      kCount };
  float y[kCount] = {};

  explicit Range30m(const MinuteData &md) : md_(md) {}

  inline void compute() {
    if (md_.index < kContRow) {
      y[value] = kNaN;
      return;
    }
    const bool t = md_.traded() && md_.low > 0.0f;
    const float x = t ? std::log(md_.high / md_.low) : 0.0f;
    if (win_.size() == kWin && win_[0] >= 0.0f)
      sum_ -= win_[0], --n_;
    win_.push_back(t ? x : -1.0f); // −1 = 无成交
    if (t)
      sum_ += x, ++n_;
    y[value] = n_ > 0 ? static_cast<float>(sum_ / n_) : kNaN;
  }

  inline void reset() {
    win_.clear();
    sum_ = 0.0;
    n_ = 0;
  }

private:
  const MinuteData &md_;
  base::Ring<float, kWin> win_; // 窗内各分钟 ln(高 / 低); −1 = 无成交
  double sum_ = 0.0;
  int n_ = 0;
};

class LiqDay {
  enum Series : size_t { kAmt,
                         kHl,
                         kIlliq,
                         kSeries };

public:
  enum Out : size_t { amt_5d,
                      amt_20d,
                      amt_60d,
                      amt_120d,
                      amt_250d,
                      hl_5d,
                      hl_20d,
                      hl_60d,
                      hl_120d,
                      hl_250d,
                      illiq_5d,
                      illiq_20d,
                      illiq_60d,
                      illiq_120d,
                      illiq_250d,
                      kCount };
  static_assert(kCount == kSeries * kDayWinCount, "LiqDay: 三量 × 窗口集");
  float y[kCount] = {};

  LiqDay(const BinData &day, const Port &close) : day_(day), close_(close) {}

  inline void compute() {
    const bool t = day_.traded() && day_.low > 0.0f;
    float x[kSeries] = {kNaN, kNaN, kNaN};
    if (t) {
      const double amount = day_.bid_amount + day_.ask_amount;
      const float p = close_;
      x[kAmt] = static_cast<float>(amount);
      x[kHl] = std::log(day_.high / day_.low);
      if (std::isfinite(prev_))
        x[kIlliq] = static_cast<float>(std::fabs(static_cast<double>(p) / prev_ - 1.0) / (amount * 1e-8));
      prev_ = p;
    }
    win_.push(x);
    for (size_t k = 0; k < kSeries; ++k)
      for (size_t w = 0; w < kDayWinCount; ++w)
        y[k * kDayWinCount + w] = win_.mean(k, w);
  }

  template <class Ar>
  void snap(Ar &ar) {
    win_.snap(ar);
    ar(prev_);
  }

private:
  const BinData &day_;
  const Port &close_;   // AdjDay 后复权收盘 (同域 onClose, 拓扑序在前, 即本日值)
  DayWin<kSeries> win_; // 成交额 / 振幅 / 非流动性 (无成交 = NaN)
  float prev_ = kNaN;   // 上一有成交日后复权收盘
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 features/schema/Schema.hpp) ----
#define NODE_Range30m(N) N(Range30m, (Range30m), (minute_data), onMinute)
#define NODE_LiqDay(N) N(LiqDay, (LiqDay), (day_data, AdjDay.out(AdjDay.close)), onClose)

#define FIELDS_L_1min_Range30m(X, CAT1) \
  X(hl_30m, CAT1, AUTO, "Range 30m", "近30分钟振幅", "近30个连续竞价分钟里有成交的分钟K的ln(高/低)均值(当日内; 无成交→NaN)", R"(\overline{\ln(H/L)}_{30m})", TS(Range30m, value, None))

#define LIQDAY_ROWS(X, CAT1, D)                                                                                                                                                                                       \
  X(amt_##D##d, CAT1, AUTO, "Amount " #D "d", #D "日均成交额", "近" #D "个交易日(含当日)有成交日的日成交额均值(元; 有成交日<" #D "/2→NaN)", R"(\overline{\mathrm{Amt}}_{()" #D R"(d)})", TS(LiqDay, amt_##D##d, Log)) \
  X(hl_##D##d, CAT1, AUTO, "Range " #D "d", #D "日均振幅", "近" #D "个交易日(含当日)有成交日的ln(日高/日低)均值(有成交日<" #D "/2→NaN)", R"(\overline{\ln(H/L)}_{()" #D R"(d)})", TS(LiqDay, hl_##D##d, None))        \
  X(illiq_##D##d, CAT1, AUTO, "Illiquidity " #D "d", #D "日非流动性", "Amihud: 近" #D "个交易日有成交日的|后复权日收益|/日成交额(亿元)均值(有效日<" #D "/2→NaN)", R"(\overline{|r_D| / \mathrm{Amt}_D}_{()" #D R"(d)})", TS(LiqDay, illiq_##D##d, None))

#define FIELDS_L_1day_LiqDay(X, CAT1) \
  LIQDAY_ROWS(X, CAT1, 5)             \
  LIQDAY_ROWS(X, CAT1, 20)            \
  LIQDAY_ROWS(X, CAT1, 60)            \
  LIQDAY_ROWS(X, CAT1, 120)           \
  LIQDAY_ROWS(X, CAT1, 250)

} // namespace features::node
