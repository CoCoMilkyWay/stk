#pragma once

// KPSS 水平平稳检验 (只含常数项): y_t = α + e_t, LM = Σ S_t² / (n² · s²), S = e 的部分和; H0 平稳, p > 0.05 不拒 = 平稳
//   s² = Bartlett 核长期方差 (γ_j 一律 1/n 归一); 带宽 Newey–West floor(4 (n/100)^{2/9}), 封顶 kBwMax 且 ≤ n/2 (大样本再宽几乎不改结论, 只拖慢)
//   p 值 = Kwiatkowski et al. (1992) 表 1 临界值间线性插值 (10% 之外粗外推)
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <span>

namespace math::stationary {

struct KPSSResult {
  float statistic = 0.0f, pvalue = 0.0f;
  bool valid = false;
};

namespace detail {

inline constexpr int kBwMax = 12;
inline constexpr float kKpssCrit[4] = {0.347f, 0.463f, 0.574f, 0.739f}; // 10% / 5% / 2.5% / 1%
inline constexpr float kKpssP[4] = {0.10f, 0.05f, 0.025f, 0.01f};

inline float kpss_pvalue(float s) {
  if (s >= kKpssCrit[3])
    return 0.005f;
  for (int i = 2; i >= 0; --i)
    if (s >= kKpssCrit[i])
      return kKpssP[i] - (s - kKpssCrit[i]) / (kKpssCrit[i + 1] - kKpssCrit[i]) * (kKpssP[i] - kKpssP[i + 1]);
  return std::min(0.99f, 0.10f + (1.0f - s / kKpssCrit[0]) * 0.40f);
}

} // namespace detail

inline KPSSResult kpss_test(std::span<const float> y) {
  const size_t n = y.size();
  if (n < 10)
    return {};
  const int bw = std::clamp(static_cast<int>(4.0 * std::pow(static_cast<double>(n) / 100.0, 2.0 / 9.0)), 0, std::min(detail::kBwMax, static_cast<int>(n / 2)));
  double mean = 0.0;
  for (const float v : y)
    mean += v;
  mean /= static_cast<double>(n);
  double S = 0.0, s2_sum = 0.0, lr = 0.0; // 部分和 / Σ S² / Σ_j w_j γ_j (未除 n)
  for (const float v : y) {
    const double e = v - mean;
    S += e, s2_sum += S * S, lr += e * e;
  }
  for (int j = 1; j <= bw; ++j) {
    double g = 0.0;
    for (size_t t = static_cast<size_t>(j); t < n; ++t)
      g += (y[t] - mean) * (y[t - static_cast<size_t>(j)] - mean);
    lr += 2.0 * (1.0 - static_cast<double>(j) / (bw + 1)) * g;
  }
  const double s2 = lr / static_cast<double>(n);
  if (!(s2 > 0.0))
    return {};
  const float stat = static_cast<float>(s2_sum / (static_cast<double>(n) * static_cast<double>(n) * s2));
  return {stat, detail::kpss_pvalue(stat), true};
}

} // namespace math::stationary
