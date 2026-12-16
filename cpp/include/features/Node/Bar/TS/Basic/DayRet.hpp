#pragma once

// =============================================================================
// DayRet - 日收益矩 (compute=onClose; Bar 档日 K 后复权, 日频节点, 回看窗自持, 跨天进 snap)
// =============================================================================
//   r_D = ln(P_D / P_{D'}) : 后复权收盘对上一有成交日 D' (有成交日才有; 首个有成交日无 r), 窗口集 kDayWins (DayWin.hpp) 各窗 = 近 N 个交易日 (含当日) 的有效 r:
//     ret_sd_{N}d   = 样本标准差 √(n / (n − 1) · m₂)        (日收益波动, 不年化)
//     ret_skew_{N}d = m₃ / m₂^{3/2}                         (偏度)
//     ret_kurt_{N}d = m₄ / m₂² − 3                          (超额峰度)
//   m_k = 窗内 r 的 k 阶中心矩 (总体口径), 两遍: 先窗均值, 再对均值的偏差求幂和 (原点矩换算在收益近乎全同时相消成噪声);
//   有效 r < N / 2 → NaN; 标准差 < kMinSd (窗内收益近乎全同, 如连板) → 偏度 / 峰度 NaN.
//   本 TU (worker/compute/FeedBar.cpp) precise-math: 有限性用 isfinite 判.
// =============================================================================

#include "define/CBuffer.hpp"
#include "features/DataDefine.hpp"
#include "features/Node/Common/Basic/DayWin.hpp"

#include <cmath>
#include <cstddef>

class DayRet {
  static constexpr size_t kWin = kDayWinCount;
  static constexpr size_t kMaxDays = kDayWins[kWin - 1];
  static constexpr double kMinSd = 1e-4; // 偏度 / 峰度的最小总体标准差 (日收益; 低于此 = 收益全同, 矩比无意义)

public:
  enum Out : size_t { ret_sd_5d,
                      ret_sd_20d,
                      ret_sd_60d,
                      ret_sd_120d,
                      ret_sd_250d,
                      ret_skew_5d,
                      ret_skew_20d,
                      ret_skew_60d,
                      ret_skew_120d,
                      ret_skew_250d,
                      ret_kurt_5d,
                      ret_kurt_20d,
                      ret_kurt_60d,
                      ret_kurt_120d,
                      ret_kurt_250d,
                      kCount };
  static_assert(kCount == 3 * kDayWinCount, "DayRet: 三矩 × 窗口集");
  float y[kCount] = {};

  DayRet(const BinData &day, const Port &close) : day_(day), close_(close) {}

  inline void compute() {
    float r = kNaN;
    if (day_.traded()) {
      const float p = close_;
      if (std::isfinite(prev_))
        r = static_cast<float>(std::log(static_cast<double>(p) / prev_));
      prev_ = p;
    }
    r_.push_back(r);
    // 第一遍: 各窗有效个数 / 均值; 第二遍: 各窗对自己均值的 2 / 3 / 4 次偏差和 (由新到旧, 第 j 个落在窗长 > j 的各窗)
    double n[kWin] = {}, u[kWin] = {}, m2[kWin] = {}, m3[kWin] = {}, m4[kWin] = {};
    const size_t len = r_.size();
    for (size_t j = 0; j < len && j < kMaxDays; ++j)
      if (const float x = r_[len - 1 - j]; std::isfinite(x))
        for (size_t w = 0; w < kWin; ++w)
          if (j < kDayWins[w])
            n[w] += 1.0, u[w] += x;
    for (size_t w = 0; w < kWin; ++w)
      u[w] /= n[w];
    for (size_t j = 0; j < len && j < kMaxDays; ++j)
      if (const float x = r_[len - 1 - j]; std::isfinite(x))
        for (size_t w = 0; w < kWin; ++w)
          if (j < kDayWins[w]) {
            const double e = x - u[w], e2 = e * e;
            m2[w] += e2, m3[w] += e2 * e, m4[w] += e2 * e2;
          }
    for (size_t w = 0; w < kWin; ++w) {
      if (2.0 * n[w] < static_cast<double>(kDayWins[w])) {
        y[ret_sd_5d + w] = y[ret_skew_5d + w] = y[ret_kurt_5d + w] = kNaN;
        continue;
      }
      const double v = m2[w] / n[w], sd = std::sqrt(v);
      y[ret_sd_5d + w] = static_cast<float>(std::sqrt(m2[w] / (n[w] - 1.0)));
      y[ret_skew_5d + w] = sd >= kMinSd ? static_cast<float>(m3[w] / n[w] / (v * sd)) : kNaN;
      y[ret_kurt_5d + w] = sd >= kMinSd ? static_cast<float>(m4[w] / n[w] / (v * v) - 3.0) : kNaN;
    }
  }

  template <class Ar>
  void snap(Ar &ar) {
    ar(r_);
    ar(prev_);
  }

private:
  const BinData &day_;
  const Port &close_;          // AdjDay 后复权收盘 (同域 onClose, 拓扑序在前, 即本日值)
  CBuffer<float, kMaxDays> r_; // 近 250 日对数收益 (无 r = NaN)
  float prev_ = kNaN;          // 上一有成交日后复权收盘
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 FeaturesDefine.hpp) ----
#define NODE_DayRet(N) N(DayRet, (DayRet), (day_data, AdjDay.out(AdjDay.close)), onClose)

#define DAYRET_ROWS(X, CAT1, D)                                                                                                                                                                                                        \
  X(ret_sd_##D##d, CAT1, AUTO, "Return SD " #D "d", #D "日波动率", "近" #D "个交易日有效日对数收益的样本标准差(不年化; 有效日<" #D "/2→NaN)", R"(\sigma_{()" #D R"(d)}(r))", TS(DayRet, ret_sd_##D##d, None))                          \
  X(ret_skew_##D##d, CAT1, AUTO, "Return Skewness " #D "d", #D "日偏度", "近" #D "个交易日有效日对数收益的偏度 m3/m2^1.5(总体口径; 有效日<" #D "/2或收益近乎全同→NaN)", R"(\frac{m_3}{m_2^{3/2}})", TS(DayRet, ret_skew_##D##d, None)) \
  X(ret_kurt_##D##d, CAT1, AUTO, "Return Kurtosis " #D "d", #D "日峰度", "近" #D "个交易日有效日对数收益的超额峰度 m4/m2^2-3(总体口径; 有效日<" #D "/2或收益近乎全同→NaN)", R"(\frac{m_4}{m_2^{2}} - 3)", TS(DayRet, ret_kurt_##D##d, None))

#define FIELDS_L_1day_DayRet(X, CAT1) \
  DAYRET_ROWS(X, CAT1, 5)             \
  DAYRET_ROWS(X, CAT1, 20)            \
  DAYRET_ROWS(X, CAT1, 60)            \
  DAYRET_ROWS(X, CAT1, 120)           \
  DAYRET_ROWS(X, CAT1, 250)
