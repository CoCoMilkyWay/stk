#pragma once

// =============================================================================
// 宿主侧描述统计 (业务无关, 全仓唯一一份): 矩 / 分位 / 秩 / 相关
// =============================================================================
//   非有限值一律不计 (判据 isfinite: 调用方须是 PRECISE TU); 不足 → NaN
//   矩 MeanSd: 个数 / Σx / Σx², 可合并 (线程内各一份, 块后并起): 均值 · 样本标准差 (ddof 1); mean(v) = 一次性的均值
//   分位 quantile(v, q): 有限值升序第 q·(n − 1) 位, 相邻两位线性插值 (偶数个的中位 = 中间两个的均值); 就地 (重排 v, 不改长);
//     median(v) = quantile(v, 0.5); 已升序且全有限的表 quantile_sorted (不重排)
//   秩 Ranker (线程内复用的下标工作区): rank_into(x, out, center) 并列取均秩 (0 起: less + (eq − 1) / 2; center = 减 (n − 1) / 2; x 须全有限)
//     ⇄ spearman(x, y) = 两侧秩的 pearson (对数 < 3 → NaN)
//   相关 pearson(a, b, min_n): 两侧都有限的对, 两趟 (先均值后中心化); 对数 < min_n 或一侧无波动 → NaN
//   热路径 (因子算子 / Stat 秩 / 特征截面归一 / 选池) 各有定制核, 不走这里
// =============================================================================
#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <numeric>
#include <span>
#include <vector>

namespace math {

struct MeanSd {
  double sum = 0.0, sq = 0.0;
  size_t n = 0;
  void add(double x) {
    if (!std::isfinite(x))
      return;
    sum += x, sq += x * x, ++n;
  }
  void merge(const MeanSd &o) { sum += o.sum, sq += o.sq, n += o.n; }
  double mean() const { return n ? sum / static_cast<double>(n) : NAN; }
  double sd() const {
    if (n < 2)
      return NAN;
    const double m = mean();
    return std::sqrt(std::max(0.0, (sq - static_cast<double>(n) * m * m) / static_cast<double>(n - 1)));
  }
};
inline double mean(std::span<const double> v) {
  MeanSd m;
  for (const double x : v)
    m.add(x);
  return m.mean();
}

template <class T>
double quantile_sorted(std::span<const T> sorted, double q) {
  assert(q >= 0.0 && q <= 1.0);
  if (sorted.empty())
    return NAN;
  const double x = q * static_cast<double>(sorted.size() - 1);
  const size_t i = std::min(static_cast<size_t>(x), sorted.size() - 1);
  return i + 1 < sorted.size() ? sorted[i] + (static_cast<double>(sorted[i + 1]) - sorted[i]) * (x - static_cast<double>(i)) : static_cast<double>(sorted[i]);
}
inline double quantile(std::span<double> v, double q) {
  assert(q >= 0.0 && q <= 1.0);
  const auto end = std::partition(v.begin(), v.end(), [](double x) { return std::isfinite(x); });
  const size_t n = static_cast<size_t>(end - v.begin());
  if (n == 0)
    return NAN;
  const double x = q * static_cast<double>(n - 1);
  const size_t i = std::min(static_cast<size_t>(x), n - 1);
  const auto at = v.begin() + static_cast<std::ptrdiff_t>(i);
  std::nth_element(v.begin(), at, end);
  if (i + 1 == n)
    return *at;
  const double hi = *std::min_element(at + 1, end); // nth_element 后其后各位皆 ≥ *at
  return *at + (hi - *at) * (x - static_cast<double>(i));
}
inline double median(std::span<double> v) { return quantile(v, 0.5); }

inline double pearson(std::span<const double> a, std::span<const double> b, size_t min_n = 2) {
  assert(a.size() == b.size());
  double sa = 0.0, sb = 0.0;
  size_t n = 0;
  for (size_t i = 0; i < a.size(); ++i)
    if (std::isfinite(a[i]) && std::isfinite(b[i]))
      sa += a[i], sb += b[i], ++n;
  if (n < std::max<size_t>(min_n, 2))
    return NAN;
  const double ma = sa / static_cast<double>(n), mb = sb / static_cast<double>(n);
  double sab = 0.0, saa = 0.0, sbb = 0.0;
  for (size_t i = 0; i < a.size(); ++i)
    if (std::isfinite(a[i]) && std::isfinite(b[i]))
      sab += (a[i] - ma) * (b[i] - mb), saa += (a[i] - ma) * (a[i] - ma), sbb += (b[i] - mb) * (b[i] - mb);
  return saa > 0.0 && sbb > 0.0 ? sab / std::sqrt(saa * sbb) : NAN;
}

struct Ranker {
  std::vector<size_t> ix;
  std::vector<double> a, b;

  void rank_into(std::span<const double> x, std::vector<double> &out, bool center = false) {
    const size_t n = x.size();
    ix.resize(n), out.resize(n);
    std::iota(ix.begin(), ix.end(), size_t{0});
    std::sort(ix.begin(), ix.end(), [&](size_t i, size_t j) { return x[i] < x[j]; });
    const double shift = center ? 0.5 * static_cast<double>(n - 1) : 0.0;
    for (size_t i = 0; i < n;) {
      size_t j = i;
      while (j + 1 < n && x[ix[j + 1]] == x[ix[i]])
        ++j;
      const double rv = 0.5 * static_cast<double>(i + j) - shift;
      for (size_t k = i; k <= j; ++k)
        out[ix[k]] = rv;
      i = j + 1;
    }
  }
  double spearman(std::span<const double> x, std::span<const double> y) {
    if (x.size() < 3)
      return NAN;
    rank_into(x, a), rank_into(y, b);
    return pearson(a, b);
  }
};

} // namespace math
