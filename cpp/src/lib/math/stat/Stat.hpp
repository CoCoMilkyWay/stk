// 宿主侧描述统计 (业务无关, 全仓唯一一份): 矩 / 分位 / 秩 / 相关
//   非有限值一律不计 (判据 isfinite: 调用方须是 PRECISE TU); 不足 → NaN
//   矩 MeanSd: 个数 / Σx / Σx², 可合并 (线程内各一份, 块后并起): 均值 · 样本标准差 (ddof 1); mean(v) = 一次性的均值
//   成对矩 PairSums: n / Σx / Σy / Σx² / Σy² / Σxy, 合 += ⇄ 窗 = 前缀相减; 中心化 cxx · cyy · cxy (按本对均值, 或给定中心) → 相关 rho
//     (截面秩相关的跨切片累加 / 池内去资产均值的自相关 / 滚动回归的 β 与残差同用)
//   分位 quantile(v, q): 有限值升序第 q·(n − 1) 位, 相邻两位线性插值 (偶数个的中位 = 中间两个的均值); 就地 (重排 v, 不改长); v 为 double / float 两种;
//     median(v) = quantile(v, 0.5); 已升序且全有限的表 quantile_sorted (不重排)
//   秩 ranks(x, out, center): 并列均秩 (0 起 rank::mid; center = 减 (n − 1) / 2; x 须全有限) ⇄ spearman(x, y) = 两侧秩的 pearson (对数 < 3 → NaN);
//     核 = lib/math/order/Rank.hpp value_runs (截面秩全仓一份)
//   相关 pearson(a, b, min_n): 两侧都有限的对, 两趟 (先均值后中心化); 对数 < min_n 或一侧无波动 → NaN
#pragma once
#include "lib/math/order/Rank.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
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
struct PairSums {
  double n = 0.0, x = 0.0, y = 0.0, xx = 0.0, yy = 0.0, xy = 0.0;
  void add(double a, double b) { n += 1.0, x += a, y += b, xx += a * a, yy += b * b, xy += a * b; }
  PairSums &operator+=(const PairSums &o) {
    n += o.n, x += o.x, y += o.y, xx += o.xx, yy += o.yy, xy += o.xy;
    return *this;
  }
  PairSums operator-(const PairSums &o) const { return {n - o.n, x - o.x, y - o.y, xx - o.xx, yy - o.yy, xy - o.xy}; }
  double cxx() const { return xx - x * x / n; }
  double cyy() const { return yy - y * y / n; }
  double cxy() const { return xy - x * y / n; }
  // 两侧都按给定中心 (mx, my) 的离差积和
  double cxx(double mx) const { return xx - 2.0 * mx * x + n * mx * mx; }
  double cyy(double my) const { return yy - 2.0 * my * y + n * my * my; }
  double cxy(double mx, double my) const { return xy - mx * y - my * x + n * mx * my; }
  // 对数 < min_n 或一侧无波动 → NaN
  double rho(double min_n = 2.0) const {
    if (n < std::max(min_n, 2.0))
      return NAN;
    const double vx = cxx(), vy = cyy();
    return vx > 0.0 && vy > 0.0 ? std::clamp(cxy() / std::sqrt(vx * vy), -1.0, 1.0) : NAN;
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
namespace detail {
template <class T>
double quantile(std::span<T> v, double q) {
  assert(q >= 0.0 && q <= 1.0);
  const auto end = std::partition(v.begin(), v.end(), [](T x) { return std::isfinite(x); });
  const size_t n = static_cast<size_t>(end - v.begin());
  if (n == 0)
    return NAN;
  const double x = q * static_cast<double>(n - 1);
  const size_t i = std::min(static_cast<size_t>(x), n - 1);
  const auto at = v.begin() + static_cast<std::ptrdiff_t>(i);
  std::nth_element(v.begin(), at, end);
  const double lo = *at;
  if (i + 1 == n)
    return lo;
  const double hi = *std::min_element(at + 1, end); // nth_element 后其后各位皆 ≥ *at
  return lo + (hi - lo) * (x - static_cast<double>(i));
}
} // namespace detail
inline double quantile(std::span<double> v, double q) { return detail::quantile(v, q); }
inline double quantile(std::span<float> v, double q) { return detail::quantile(v, q); }
inline double median(std::span<double> v) { return quantile(v, 0.5); }
inline double median(std::span<float> v) { return quantile(v, 0.5); }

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

inline void ranks(std::span<const double> x, std::vector<double> &out, bool center = false) {
  out.resize(x.size());
  const double shift = center ? 0.5 * (static_cast<double>(x.size()) - 1.0) : 0.0;
  [[maybe_unused]] const int m = rank::value_runs(x.size(), [&](size_t i) { return x[i]; }, [&](std::span<const uint32_t> ids, int i, int j, int) {
    for (const uint32_t k : ids)
      out[k] = rank::mid<double>(i, j) - shift; });
  assert(static_cast<size_t>(m) == x.size() && "秩的输入须全有限");
}
inline double spearman(std::span<const double> x, std::span<const double> y) {
  if (x.size() < 3)
    return NAN;
  thread_local std::vector<double> a, b;
  ranks(x, a), ranks(y, b);
  return pearson(a, b);
}

} // namespace math
