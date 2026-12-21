#pragma once

// ADF 单位根检验 (只含常数项): Δy_t = α + γ y_{t−1} + Σ_{i ≤ p} δ_i Δy_{t−i} + ε_t, 统计量 = γ 的 t 值; H0 单位根, p < 0.05 拒 = 平稳
//   两段: 先 p = 0 (DF, 一趟流式); t 落在临界区 (−3.5, −2.0) 才再跑 p = 4 (大样本 99% 以上只走第一段, 临界区约 0.5% 的水平失真)
//   两段同一个回归 Ols (法方程, lib/math/fit/Lsq.hpp); 第二段不可解 / 样本不足 → 退回第一段
//   p 值 = MacKinnon (1994) 临界值按样本数插值, 再在 1% / 5% / 10% 间线性插值 (10% 之外粗外推)
#include "lib/math/fit/Lsq.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <iterator>
#include <limits>
#include <span>

namespace math::stationary {

struct AdfResult {
  float statistic = 0.0f, pvalue = 0.0f;
  bool valid = false;
};

namespace detail {

inline constexpr size_t kAdfN[] = {25, 50, 100, 250, 500, 10000};                           // 样本数档
inline constexpr float kAdfCrit[3][6] = {{-3.75f, -3.58f, -3.51f, -3.46f, -3.44f, -3.43f},  // 1%
                                         {-3.00f, -2.93f, -2.89f, -2.87f, -2.86f, -2.86f},  // 5%
                                         {-2.63f, -2.60f, -2.58f, -2.57f, -2.57f, -2.57f}}; // 10%

// 临界值行 c 在样本数 n 处 (档间线性插值, 档外取端)
inline float adf_crit(const float (&c)[6], size_t n) {
  if (n <= kAdfN[0])
    return c[0];
  for (size_t i = 0; i + 1 < std::size(kAdfN); ++i)
    if (n <= kAdfN[i + 1])
      return c[i] + static_cast<float>(n - kAdfN[i]) / static_cast<float>(kAdfN[i + 1] - kAdfN[i]) * (c[i + 1] - c[i]);
  return c[5];
}

inline AdfResult adf_of(float t, size_t n) {
  const float c1 = adf_crit(kAdfCrit[0], n), c5 = adf_crit(kAdfCrit[1], n), c10 = adf_crit(kAdfCrit[2], n);
  const float p = t <= c1    ? 0.005f
                  : t <= c5  ? 0.01f + (t - c1) / (c5 - c1) * 0.04f
                  : t <= c10 ? 0.05f + (t - c5) / (c10 - c5) * 0.05f
                             : std::min(0.99f, 0.10f + (t - c10) / std::abs(c10) * 0.30f);
  return {t, p, true};
}

// K 元无岭最小二乘, 只出第 1 个系数 (γ) 的 t 值
template <int K>
struct Ols {
  double A[K * K] = {}, b[K] = {}, yy = 0.0; // XᵀX 下三角 / Xᵀy / yᵀy
  size_t m = 0;

  void add(const double (&x)[K], double y) {
    for (int i = 0; i < K; ++i) {
      b[i] += x[i] * y;
      for (int j = 0; j <= i; ++j)
        A[i * K + j] += x[i] * x[j];
    }
    yy += y * y, ++m;
  }
  // 自由度不足 / 不可解 / 残差无波动 → NaN
  float t1() {
    double beta[K], e[K] = {};
    std::copy(b, b + K, beta);
    if (m <= static_cast<size_t>(K) || !lsq::chol(A, K))
      return std::numeric_limits<float>::quiet_NaN();
    lsq::chol_solve(A, K, beta);
    e[1] = 1.0;
    lsq::chol_solve(A, K, e); // (XᵀX)⁻¹ 的第 1 列
    double fit = 0.0;
    for (int i = 0; i < K; ++i)
      fit += beta[i] * b[i];
    const double se = std::sqrt(std::max(0.0, yy - fit) / static_cast<double>(m - static_cast<size_t>(K)) * e[1]);
    return se > 0.0 ? static_cast<float>(beta[1] / se) : std::numeric_limits<float>::quiet_NaN();
  }
};

} // namespace detail

inline AdfResult adf_test(std::span<const float> y) {
  constexpr int kLag = 4;                   // 第二段的 p
  constexpr float kLo = -3.5f, kHi = -2.0f; // 第一段的临界区
  const size_t n = y.size();
  if (n < 20)
    return {};
  detail::Ols<2> df;
  for (size_t t = 1; t < n; ++t)
    df.add({1.0, y[t - 1]}, static_cast<double>(y[t]) - y[t - 1]);
  const float t0 = df.t1();
  if (!std::isfinite(t0))
    return {};
  if (t0 < kLo || t0 > kHi || n - kLag - 1 < 15)
    return detail::adf_of(t0, df.m);
  detail::Ols<2 + kLag> adf;
  const auto dy = [&](size_t t) { return static_cast<double>(y[t]) - y[t - 1]; };
  for (size_t t = kLag + 1; t < n; ++t)
    adf.add({1.0, y[t - 1], dy(t - 1), dy(t - 2), dy(t - 3), dy(t - 4)}, dy(t));
  const float t4 = adf.t1();
  return std::isfinite(t4) ? detail::adf_of(t4, adf.m) : detail::adf_of(t0, df.m);
}

} // namespace math::stationary
