#pragma once

// =============================================================================
// Liquidity - 流动性窗口量 (Bar 档; 成本模型 cost/Model.hpp 的逐股窗口输入, 也是普通特征)
// =============================================================================
//   Range30m (onMinute): hl_30m = 近 30 个连续竞价分钟 (本行及以前, 当日内; 撮合 / 竞价段的行不进窗) 里有成交的 bar 的 ln(高 / 低) 均值;
//                        窗内无成交 → NaN. 日内态, 跨日清零 (不进 snap)
//   LiqDay   (onClose):  amt_20d / hl_20d = 近 20 个交易日 (含当日) 有成交日的日成交额 / ln(日高 / 日低) 均值; 窗内有成交日 < 10 → NaN.
//                        日环跨天进 snap; 停牌 / 无成交日占窗不计
//   本 TU (worker/compute/FeedBar.cpp) precise-math: 有限性用 isfinite 判.
// =============================================================================

#include "define/CBuffer.hpp"
#include "features/DataDefine.hpp"

#include <cmath>
#include <cstddef>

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
  CBuffer<float, kWin> win_; // 窗内各分钟 ln(高 / 低); −1 = 无成交
  double sum_ = 0.0;
  int n_ = 0;
};

class LiqDay {
  static constexpr size_t kWin = 20, kMin = 10;

public:
  enum Out : size_t { amt,
                      hl,
                      kCount };
  float y[kCount] = {};

  explicit LiqDay(const BinData &day) : day_(day) {}

  inline void compute() {
    const bool t = day_.traded() && day_.low > 0.0f;
    if (amt_.size() == kWin) {
      if (std::isfinite(amt_[0]))
        sa_ -= amt_[0], sh_ -= hl_[0], --n_;
    }
    amt_.push_back(t ? static_cast<float>(day_.bid_amount + day_.ask_amount) : kNaN);
    hl_.push_back(t ? std::log(day_.high / day_.low) : kNaN);
    if (t)
      sa_ += amt_.back(), sh_ += hl_.back(), ++n_;
    y[amt] = n_ >= kMin ? static_cast<float>(sa_ / n_) : kNaN;
    y[hl] = n_ >= kMin ? static_cast<float>(sh_ / n_) : kNaN;
  }

  template <class Ar>
  void snap(Ar &ar) {
    ar(amt_);
    ar(hl_);
    ar(sa_);
    ar(sh_);
    ar(n_);
  }

private:
  const BinData &day_;
  CBuffer<float, kWin> amt_, hl_; // 近 20 日 (无成交 = NaN)
  double sa_ = 0.0, sh_ = 0.0;
  int n_ = 0;
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 FeaturesDefine.hpp) ----
#define NODE_Range30m(N) N(Range30m, (Range30m), (minute_data), onMinute)
#define NODE_LiqDay(N) N(LiqDay, (LiqDay), (day_data), onClose)

#define FIELDS_L_1min_Range30m(X, CAT1) \
  X(hl_30m, CAT1, AUTO, "Range 30m", "近30分钟振幅", "近30个连续竞价分钟里有成交的分钟K的ln(高/低)均值(当日内; 无成交→NaN)", R"(\overline{\ln(H/L)}_{30m})", TS(Range30m, value, None))

#define FIELDS_L_1day_LiqDay(X, CAT1)                                                                                                                                                              \
  X(amt_20d, CAT1, AUTO, "Amount 20d", "20日均成交额", "近20个交易日(含当日)有成交日的日成交额均值(元; 有成交日<10→NaN)", R"(\overline{\mathrm{Amt}}_{20d})", TS(LiqDay, amt, Log))           \
  X(hl_20d, CAT1, AUTO, "Range 20d", "20日均振幅", "近20个交易日(含当日)有成交日的ln(日高/日低)均值(有成交日<10→NaN)", R"(\overline{\ln(H/L)}_{20d})", TS(LiqDay, hl, None))
