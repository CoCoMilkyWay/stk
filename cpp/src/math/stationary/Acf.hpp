#pragma once

// 一段序列的 ACF / PACF (滞后 0..L): ρ_k = γ_k / γ_0, γ_k 一律 1/n 归一 (去本段均值); PACF = Durbin–Levinson 递推 (分母退化即止, 其后记 0)
//   只出曲线, 不做定阶 (特征诊断看记忆结构, 不建 ARMA); 样本 < 4L 或无波动 → false
#include <array>
#include <cmath>
#include <cstddef>
#include <span>

namespace math::stationary {

template <size_t L>
bool acf_pacf(std::span<const float> y, float *acf, float *pacf) {
  const size_t n = y.size();
  if (n < 4 * L)
    return false;
  double mean = 0.0;
  for (const float v : y)
    mean += v;
  mean /= static_cast<double>(n);
  std::array<double, L + 1> g{}, phi{}, prev{};
  for (size_t k = 0; k <= L; ++k) {
    for (size_t t = k; t < n; ++t)
      g[k] += (y[t] - mean) * (y[t - k] - mean);
    g[k] /= static_cast<double>(n);
  }
  if (!(g[0] > 0.0))
    return false;
  for (size_t k = 0; k <= L; ++k)
    acf[k] = static_cast<float>(g[k] / g[0]), pacf[k] = 0.0f;
  pacf[0] = 1.0f;
  phi[1] = g[1] / g[0];
  pacf[1] = static_cast<float>(phi[1]);
  for (size_t k = 2; k <= L; ++k) {
    prev = phi;
    double num = g[k], den = g[0];
    for (size_t j = 1; j < k; ++j)
      num -= prev[j] * g[k - j], den -= prev[j] * g[j];
    if (std::abs(den) < 1e-10)
      break;
    phi[k] = num / den;
    pacf[k] = static_cast<float>(phi[k]);
    for (size_t j = 1; j < k; ++j)
      phi[j] = prev[j] - phi[k] * prev[k - j];
  }
  return true;
}

} // namespace math::stationary
