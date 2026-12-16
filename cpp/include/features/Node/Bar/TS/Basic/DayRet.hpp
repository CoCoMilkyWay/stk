#pragma once

// =============================================================================
// DayRet - 日收益矩 (compute=onClose; Bar 档日 K 后复权, 日频节点, 回看窗自持, 跨天进 snap)
// =============================================================================
//   r_D = ln(P_D / P_{D'}) : 后复权收盘对上一有成交日 D' (有成交日才有; 首个有成交日无 r), 窗口集 kDayWins (DayWin.hpp) 各窗 = 近 N 个交易日 (含当日) 的有效 r:
//     ret_sd_{N}d   = 样本标准差 √(n / (n − 1) · m₂)        (日收益波动, 不年化)
//     ret_skew_{N}d = m₃ / m₂^{3/2}                         (偏度)
//     ret_kurt_{N}d = m₄ / m₂² − 3                          (超额峰度)
//   m_k = 窗内 r 的 k 阶中心矩 (总体口径), 由窗内 Σ r^k 均值换算; 有效 r < N / 2 → NaN; m₂ ≤ 0 (窗内收益全同) → 偏度 / 峰度 NaN.
//   本 TU (worker/compute/FeedBar.cpp) precise-math: 有限性用 isfinite 判.
// =============================================================================

#include "features/DataDefine.hpp"
#include "features/Node/Common/Basic/DayWin.hpp"

#include <cmath>
#include <cstddef>

class DayRet {
  static constexpr size_t kPowers = 4; // Σ r, Σ r², Σ r³, Σ r⁴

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
    float x[kPowers] = {kNaN, kNaN, kNaN, kNaN};
    if (day_.traded()) {
      const float p = close_;
      if (std::isfinite(prev_)) {
        const double r = std::log(static_cast<double>(p) / prev_);
        x[0] = static_cast<float>(r);
        x[1] = static_cast<float>(r * r);
        x[2] = static_cast<float>(r * r * r);
        x[3] = static_cast<float>(r * r * r * r);
      }
      prev_ = p;
    }
    win_.push(x);
    for (size_t w = 0; w < kDayWinCount; ++w) {
      if (!win_.ok(0, w)) {
        y[ret_sd_5d + w] = y[ret_skew_5d + w] = y[ret_kurt_5d + w] = kNaN;
        continue;
      }
      const double n = win_.count(0, w);
      const double u = win_.raw_mean(0, w), e2 = win_.raw_mean(1, w), e3 = win_.raw_mean(2, w), e4 = win_.raw_mean(3, w);
      const double m2 = e2 - u * u;
      const double m3 = e3 - 3.0 * u * e2 + 2.0 * u * u * u;
      const double m4 = e4 - 4.0 * u * e3 + 6.0 * u * u * e2 - 3.0 * u * u * u * u;
      y[ret_sd_5d + w] = n > 1.0 ? static_cast<float>(std::sqrt(std::fmax(0.0, m2) * n / (n - 1.0))) : kNaN;
      y[ret_skew_5d + w] = m2 > 0.0 ? static_cast<float>(m3 / (m2 * std::sqrt(m2))) : kNaN;
      y[ret_kurt_5d + w] = m2 > 0.0 ? static_cast<float>(m4 / (m2 * m2) - 3.0) : kNaN;
    }
  }

  template <class Ar>
  void snap(Ar &ar) {
    win_.snap(ar);
    ar(prev_);
  }

private:
  const BinData &day_;
  const Port &close_;   // AdjDay 后复权收盘 (同域 onClose, 拓扑序在前, 即本日值)
  DayWin<kPowers> win_; // r 的 1..4 次幂 (无 r = NaN)
  float prev_ = kNaN;   // 上一有成交日后复权收盘
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 FeaturesDefine.hpp) ----
#define NODE_DayRet(N) N(DayRet, (DayRet), (day_data, AdjDay.out(AdjDay.close)), onClose)

#define DAYRET_ROWS(X, CAT1, D)                                                                                                                                                                               \
  X(ret_sd_##D##d, CAT1, AUTO, "Return SD " #D "d", #D "日波动率", "近" #D "个交易日有效日对数收益的样本标准差(不年化; 有效日<" #D "/2→NaN)", R"(\sigma_{()" #D R"(d)}(r))", TS(DayRet, ret_sd_##D##d, None)) \
  X(ret_skew_##D##d, CAT1, AUTO, "Return Skewness " #D "d", #D "日偏度", "近" #D "个交易日有效日对数收益的偏度 m3/m2^1.5(总体口径)", R"(\frac{m_3}{m_2^{3/2}})", TS(DayRet, ret_skew_##D##d, None))           \
  X(ret_kurt_##D##d, CAT1, AUTO, "Return Kurtosis " #D "d", #D "日峰度", "近" #D "个交易日有效日对数收益的超额峰度 m4/m2^2-3(总体口径)", R"(\frac{m_4}{m_2^{2}} - 3)", TS(DayRet, ret_kurt_##D##d, None))

#define FIELDS_L_1day_DayRet(X, CAT1) \
  DAYRET_ROWS(X, CAT1, 5)             \
  DAYRET_ROWS(X, CAT1, 20)            \
  DAYRET_ROWS(X, CAT1, 60)            \
  DAYRET_ROWS(X, CAT1, 120)           \
  DAYRET_ROWS(X, CAT1, 250)
