#pragma once

#include "lib/math/distribution/PdfSnap.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <vector>

namespace math::distribution {

// PDF 的光滑类高斯重拟合 (惩罚对数密度): 等距格上 min_z Σ w_i (ln f_i − z_i)² + λ Σ (Δ³z)², w_i = f_i (密度加权; f = 0 的格不进数据项),
// g = exp(z), 按 f 的面积归一. Δ³ 的零空间 = 二次多项式 → λ → ∞ 即高斯 (对数二次); 有限 λ 保留偏度 / 峰度, 只抹锯齿.
// λ 自适应分布尺度: 等效平滑宽 ≈ (λ / f)^(1/6) 格, 峰处取 kFitWidthSd · sd → λ = f_pk · (kFitWidthSd · sd / dx)^6 (与单位 / 格距无关).
// 法方程 diag(w) + λ DᵀD 是半带宽 3 的对称正定带状阵; double (大 λ 时 float 条件数不够) 带状 Cholesky, O(n)
inline constexpr double kFitWidthSd = 0.35;
inline void smooth_fit(const AggPdf &p, std::vector<float> &g) {
  constexpr int P = 3;
  constexpr double c[P + 1] = {-1.0, 3.0, -3.0, 1.0};
  const int n = static_cast<int>(p.n_pts);
  const float *f = p.y.data();
  assert(n > P);
  const double dx = static_cast<double>(p.x[1]) - p.x[0], f_pk = *std::max_element(f, f + n), sd = p.sd();
  assert(dx > 0.0 && f_pk > 0.0 && sd > 0.0);
  const double lambda = f_pk * std::pow(kFitWidthSd * sd / dx, 6.0);
  std::vector<std::array<double, P + 1>> L(static_cast<size_t>(n)); // L[i][k] = A(i, i − k) → 原地分解为 L(i, i − k)
  std::vector<double> z(static_cast<size_t>(n), 0.0);
  double area = 0.0;
  for (int i = 0; i < n; ++i) {
    const double w = f[i];
    L[static_cast<size_t>(i)][0] = w;
    z[static_cast<size_t>(i)] = w > 0.0 ? w * std::log(w) : 0.0;
    area += w;
  }
  for (int r = 0; r + P < n; ++r) // D 第 r 行 = c 落在列 r..r+P: (DᵀD)(r+a, r+e) += c_a c_e
    for (int a = 0; a <= P; ++a)
      for (int e = 0; e <= a; ++e)
        L[static_cast<size_t>(r + a)][static_cast<size_t>(a - e)] += lambda * c[a] * c[e];
  const auto at = [&](int i, int j) -> double & { return L[static_cast<size_t>(i)][static_cast<size_t>(i - j)]; }; // L(i, j), 0 ≤ i − j ≤ P
  for (int i = 0; i < n; ++i)
    for (int j = std::max(0, i - P); j <= i; ++j) {
      double s = at(i, j);
      for (int m = std::max(0, i - P); m < j; ++m)
        s -= at(i, m) * at(j, m);
      if (j < i) {
        at(i, j) = s / at(j, j);
      } else {
        assert(s > 0.0);
        at(i, i) = std::sqrt(s);
      }
    }
  for (int i = 0; i < n; ++i) { // L y = b
    double s = z[static_cast<size_t>(i)];
    for (int m = std::max(0, i - P); m < i; ++m)
      s -= at(i, m) * z[static_cast<size_t>(m)];
    z[static_cast<size_t>(i)] = s / at(i, i);
  }
  for (int i = n - 1; i >= 0; --i) { // Lᵀ z = y
    double s = z[static_cast<size_t>(i)];
    for (int m = i + 1; m <= std::min(n - 1, i + P); ++m)
      s -= at(m, i) * z[static_cast<size_t>(m)];
    z[static_cast<size_t>(i)] = s / at(i, i);
  }
  double sum = 0.0;
  for (double &v : z)
    sum += (v = std::exp(v));
  assert(sum > 0.0);
  g.resize(static_cast<size_t>(n));
  for (int i = 0; i < n; ++i)
    g[static_cast<size_t>(i)] = static_cast<float>(z[static_cast<size_t>(i)] * area / sum);
}

} // namespace math::distribution
