#pragma once

#include <cassert>
#include <cmath>
#include <cstddef>
#include <vector>

namespace math {

// 单调三次 Hermite (Fritsch–Carlson) 把节点 (x 严格升序) 稠密采样成折线 (每段 per_seg 点): 圆滑且不过冲 (节点少时直连折线生硬)
inline void pchip_dense(const std::vector<double> &x, const std::vector<double> &y, std::vector<double> &xs, std::vector<double> &ys, int per_seg = 16) {
  const size_t n = x.size();
  assert(y.size() == n && per_seg >= 1);
  xs.clear();
  ys.clear();
  if (n < 2) {
    xs = x;
    ys = y;
    return;
  }
  std::vector<double> h(n - 1), del(n - 1), m(n, 0.0);
  for (size_t i = 0; i + 1 < n; ++i) {
    h[i] = x[i + 1] - x[i];
    assert(h[i] > 0.0);
    del[i] = (y[i + 1] - y[i]) / h[i];
  }
  if (n == 2) {
    m[0] = m[1] = del[0];
  } else {
    for (size_t i = 1; i + 1 < n; ++i) {
      const double d0 = del[i - 1], d1 = del[i];
      if (d0 * d1 <= 0.0)
        continue; // 极值点斜率 0
      const double w1 = 2.0 * h[i] + h[i - 1], w2 = h[i] + 2.0 * h[i - 1];
      m[i] = (w1 + w2) / (w1 / d0 + w2 / d1);
    }
    const auto endpoint = [](double h0, double h1, double d0, double d1) { // 三点外推 + 保形钳位
      const double s = ((2.0 * h0 + h1) * d0 - h0 * d1) / (h0 + h1);
      if (s * d0 <= 0.0)
        return 0.0;
      if (d0 * d1 <= 0.0 && std::abs(s) > 3.0 * std::abs(d0))
        return 3.0 * d0;
      return s;
    };
    m[0] = endpoint(h[0], h[1], del[0], del[1]);
    m[n - 1] = endpoint(h[n - 2], h[n - 3], del[n - 2], del[n - 3]);
  }
  xs.reserve((n - 1) * static_cast<size_t>(per_seg) + 1);
  ys.reserve(xs.capacity());
  for (size_t i = 0; i + 1 < n; ++i)
    for (int j = 0; j < per_seg; ++j) {
      const double t = static_cast<double>(j) / per_seg, t2 = t * t, t3 = t2 * t;
      const double h00 = 2 * t3 - 3 * t2 + 1, h10 = t3 - 2 * t2 + t, h01 = -2 * t3 + 3 * t2, h11 = t3 - t2;
      xs.push_back(x[i] + t * h[i]);
      ys.push_back(h00 * y[i] + h10 * h[i] * m[i] + h01 * y[i + 1] + h11 * h[i] * m[i + 1]);
    }
  xs.push_back(x.back());
  ys.push_back(y.back());
}

} // namespace math
