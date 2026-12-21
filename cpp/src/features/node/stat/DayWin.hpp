#pragma once

// =============================================================================
// 日频长窗 (Bar 档日频节点共用): 窗口集 + 成窗判据 + 两种走法
// =============================================================================
//   窗口集 kDayWins = {5, 20, 60, 120, 250} 交易日, 窗 = 近 N 个交易日 (含当日); NaN = 当日不计 (停牌 / 无成交 / 无定义) 但照常占窗;
//   成窗 day_win_ok: 窗内有效日 ≥ N / 2, 否则该窗出 NaN.
//   两种走法:
//     · 增量 DayWin<S> (LiqDay / Turnover): S 条日序列各窗有效值的均值, 各窗和 = double 增量 (进出各一次), 进 snap
//     · 回扫 scan_day_wins (LongWin / DayRet): 由新到旧一遍扫, 每跨过一个窗长即结算该窗 (极值 / 位置 / 两遍矩等非可减量)
//   只被 precise-math TU (features/compute/FeedBar.cpp) 用: 有限性用 isfinite 判.
// =============================================================================

#include "base/container/Ring.hpp"
#include "features/schema/Input.hpp"

#include <cmath>
#include <cstddef>
#include <cstdint>

namespace features::node {

inline constexpr size_t kDayWins[] = {5, 20, 60, 120, 250};
inline constexpr size_t kDayWinCount = sizeof(kDayWins) / sizeof(kDayWins[0]);
inline constexpr size_t kDayWinMax = kDayWins[kDayWinCount - 1];

inline constexpr bool day_win_ok(size_t n, size_t w) { return 2 * n >= kDayWins[w]; }

// 由新到旧回扫 len 日: at(j) 逐日 (j = 距今日数, 0 = 当日), 每跨过一个窗长 (j + 1 = N_w) 即 settle(w); 序列短于窗长的窗扫完补结
template <class At, class Settle>
void scan_day_wins(size_t len, At &&at, Settle &&settle) {
  size_t w = 0;
  for (size_t j = 0; j < len && w < kDayWinCount; ++j) {
    at(j);
    for (; w < kDayWinCount && j + 1 == kDayWins[w]; ++w)
      settle(w);
  }
  for (; w < kDayWinCount; ++w)
    settle(w);
}

template <size_t S>
class DayWin {
public:
  // 推进一日: x[k] = 序列 k 当日值 (NaN = 不计)
  inline void push(const float (&x)[S]) {
    for (size_t k = 0; k < S; ++k) {
      base::Ring<float, kDayWinMax> &b = buf_[k];
      for (size_t w = 0; w < kDayWinCount; ++w)
        if (b.size() >= kDayWins[w])
          if (const float o = b[b.size() - kDayWins[w]]; std::isfinite(o))
            sum_[k][w] -= o, --n_[k][w];
      b.push_back(x[k]);
      if (std::isfinite(x[k]))
        for (size_t w = 0; w < kDayWinCount; ++w)
          sum_[k][w] += x[k], ++n_[k][w];
    }
  }

  inline bool ok(size_t k, size_t w) const { return day_win_ok(n_[k][w], w); }
  inline uint32_t count(size_t k, size_t w) const { return n_[k][w]; }
  inline double raw_mean(size_t k, size_t w) const { return sum_[k][w] / static_cast<double>(n_[k][w]); }
  inline float mean(size_t k, size_t w) const { return ok(k, w) ? static_cast<float>(raw_mean(k, w)) : kNaN; }

  template <class Ar>
  void snap(Ar &ar) {
    ar(buf_);
    ar(sum_);
    ar(n_);
  }

private:
  base::Ring<float, kDayWinMax> buf_[S]; // 各序列近 250 日 (NaN = 不计)
  double sum_[S][kDayWinCount] = {};     // 各序列各窗有限值之和
  uint32_t n_[S][kDayWinCount] = {};     // 各序列各窗有限值个数
};

} // namespace features::node
