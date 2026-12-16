#pragma once

// =============================================================================
// DayWin<S> - 日频长窗均值核 (Bar 档日频节点共用: LiqDay / Turnover; 窗口集另供 LongWin / DayRet)
// =============================================================================
//   窗口集 kDayWins = {5, 20, 60, 120, 250} 交易日 (LongWin 同一套): S 条日序列各窗 = 近 N 个交易日 (含当日) 有限值的均值;
//   NaN = 当日不计 (停牌 / 无成交 / 无定义) 但照常占窗; 窗内有限值 < N / 2 → NaN.
//   各窗和 = double 增量 (进出各一次), 进 snap. 本核只被 precise-math TU (worker/compute/FeedBar.cpp) 用: 有限性用 isfinite 判.
// =============================================================================

#include "define/CBuffer.hpp"
#include "features/DataDefine.hpp"

#include <cmath>
#include <cstddef>
#include <cstdint>

inline constexpr size_t kDayWins[] = {5, 20, 60, 120, 250};
inline constexpr size_t kDayWinCount = sizeof(kDayWins) / sizeof(kDayWins[0]);

template <size_t S>
class DayWin {
  static constexpr size_t kMax = kDayWins[kDayWinCount - 1];

public:
  // 推进一日: x[k] = 序列 k 当日值 (NaN = 不计)
  inline void push(const float (&x)[S]) {
    for (size_t k = 0; k < S; ++k) {
      CBuffer<float, kMax> &b = buf_[k];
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

  inline bool ok(size_t k, size_t w) const { return 2 * static_cast<size_t>(n_[k][w]) >= kDayWins[w]; }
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
  CBuffer<float, kMax> buf_[S];      // 各序列近 250 日 (NaN = 不计)
  double sum_[S][kDayWinCount] = {}; // 各序列各窗有限值之和
  uint32_t n_[S][kDayWinCount] = {}; // 各序列各窗有限值个数
};
