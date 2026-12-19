#pragma once

// =============================================================================
// Kll — 可合并的流式分布草图 (Karnin–Lang–Liberty, FOCS 2016 的统一容量简化版)
// =============================================================================
//   存: 多层样本, 第 ℓ 层隐式权 2^ℓ, 各层容量同为 k; 层满即排序 → 掷币取奇 / 偶位的一半晋升上层 (奇数个时掷币留一端在本层);
//       秩误差 |r̂ − r| ≤ ε·n, ε = O(1/k); 合并 = 逐层并起再自底向上压 (与插入同一误差界)
//   出: 首次读时懒建一次 (add / merge / clear 即作废), 三件:
//       矩 moments (加权总体矩, 两趟) / PDF (res − 1 点, 落在区间中点) / ICDF (res 点, u 轴 [最小样本的累积概率, 1] 等距)
//       PDF = 经验阶梯 CDF 在 [min, max] 等距 res 点求值 → 高斯平滑 → 差分; ICDF = 广义逆阶梯在 u 轴等距求值 → 高斯平滑 (两侧同一 σ)
//       阶梯 + 固定核 ≡ 加权样本 KDE: 点质量 (0/1 特征) 成等面积窄峰 / ICDF 平台, 不被跨空隙插值抹成斜线
//   分位 quantile(p) = ICDF 网格线性插值, 全仓唯一的分位查询 (特征节点 DailyQuantile 同用: float 运算, 逐位定死)
//   确定性: 掷币种子固定, clear 重置 → 同输入同序即逐位同结果
// =============================================================================

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <random>
#include <span>
#include <vector>

namespace math::distribution {

class Kll {
public:
  struct Line { // 折线视图, 草图一变即失效
    const float *x, *y;
    size_t n;
  };
  struct Moments { // 加权总体矩; var < 1e-14 → skew = kurt = 0
    double mean = 0.0, var = 0.0, skew = 0.0, kurt = 0.0;
  };

  Kll(size_t k, size_t res) : k_(k), res_(res) {
    assert(k >= 2 && res >= 2);
    levels_.reserve(kMaxLevels);
    grow(0);
  }
  Kll(Kll &&) noexcept = default;
  Kll &operator=(Kll &&) noexcept = default;
  Kll(const Kll &) = delete;
  Kll &operator=(const Kll &) = delete;

  void clear() {
    n_ = 0;
    rng_.seed(kSeed);
    for (std::vector<float> &lv : levels_)
      lv.clear();
    built_ = false;
  }
  void add(std::span<const float> x) {
    if (x.empty())
      return;
    built_ = false;
    const auto [lo, hi] = std::minmax_element(x.begin(), x.end());
    min_ = n_ ? std::min(min_, *lo) : *lo, max_ = n_ ? std::max(max_, *hi) : *hi;
    n_ += x.size();
    std::vector<float> &l0 = levels_[0]; // 每层预留 2k: 插到 k + 1 即压, 不重分配
    for (size_t i = 0; i < x.size();) {
      const size_t m = std::min(k_ + 1 - l0.size(), x.size() - i);
      l0.insert(l0.end(), x.begin() + static_cast<std::ptrdiff_t>(i), x.begin() + static_cast<std::ptrdiff_t>(i + m));
      i += m;
      if (l0.size() > k_)
        compact(0);
    }
  }
  void merge(const Kll &o) {
    if (o.empty())
      return;
    assert(k_ == o.k_ && res_ == o.res_);
    built_ = false;
    min_ = n_ ? std::min(min_, o.min_) : o.min_, max_ = n_ ? std::max(max_, o.max_) : o.max_;
    n_ += o.n_;
    for (size_t l = 0; l < o.levels_.size(); ++l) {
      grow(l);
      levels_[l].insert(levels_[l].end(), o.levels_[l].begin(), o.levels_[l].end());
    }
    for (size_t l = 0; l < levels_.size(); ++l)
      if (levels_[l].size() > k_)
        compact(l);
  }

  bool empty() const { return n_ == 0; }
  uint64_t count() const { return n_; }
  const Moments &moments() const { return built().mom; }
  Line pdf() const {
    const Built &b = built();
    return {b.pdf_x.data(), b.pdf_y.data(), res_ - 1};
  }
  Line icdf() const {
    const Built &b = built();
    return {b.icdf_u.data(), b.icdf_q.data(), res_};
  }
  float quantile(float p) const {
    const Built &b = built();
    const size_t n = res_;
    const float u0 = b.icdf_u[0], u1 = b.icdf_u[n - 1];
    if (u1 <= u0)
      return b.icdf_q[0];
    const float t = std::clamp((p - u0) / (u1 - u0) * static_cast<float>(n - 1), 0.0f, static_cast<float>(n - 1));
    const size_t i = static_cast<size_t>(t);
    if (i >= n - 1)
      return b.icdf_q[n - 1];
    const float frac = t - static_cast<float>(i);
    return b.icdf_q[i] + frac * (b.icdf_q[i + 1] - b.icdf_q[i]);
  }

private:
  static constexpr uint64_t kSeed = 0x5eed;
  static constexpr size_t kMaxLevels = 32;
  static constexpr float kBlurRatio = 0.05f; // 平滑核 3σ = 网格点数的 5%

  struct Built {
    Moments mom;
    std::vector<float> pdf_x, pdf_y, icdf_u, icdf_q;
  };

  size_t k_, res_;
  uint64_t n_ = 0;
  float min_ = 0.0f, max_ = 0.0f;
  std::vector<std::vector<float>> levels_;
  std::mt19937_64 rng_{kSeed};
  mutable bool built_ = false;
  mutable Built b_;

  void grow(size_t l) {
    assert(l < kMaxLevels);
    while (levels_.size() <= l) {
      levels_.emplace_back();
      levels_.back().reserve(2 * k_);
    }
  }
  void compact(size_t l) {
    std::vector<float> &buf = levels_[l];
    std::sort(buf.begin(), buf.end());
    grow(l + 1);
    size_t start = 0, end = buf.size();
    const bool odd = (end & 1U) != 0;
    float left = 0.0f;
    if (odd) {
      if (rng_() & 1ULL)
        left = buf[0], start = 1;
      else
        left = buf[end - 1], end -= 1;
    }
    std::vector<float> &up = levels_[l + 1];
    const size_t at = up.size(), off = static_cast<size_t>(rng_() & 1ULL);
    up.resize(at + (end - start) / 2);
    for (size_t i = 0; i < end - start; i += 2)
      up[at + i / 2] = buf[start + i + off];
    buf.clear();
    if (odd)
      buf.push_back(left);
    if (up.size() > k_)
      compact(l + 1);
  }

  float sigma() const { return static_cast<float>(res_) * kBlurRatio / 3.0f; }
  static size_t radius(float sigma) { return static_cast<size_t>(std::ceil(3.0f * sigma)); }
  // 归一高斯核卷积 (半径 ⌈3σ⌉, 镜像边界), 原地
  static void blur(std::vector<float> &d, float sigma) {
    if (sigma <= 0.0f || d.size() < 2)
      return;
    const int r = static_cast<int>(radius(sigma)), len = static_cast<int>(d.size());
    std::vector<float> ker(static_cast<size_t>(2 * r + 1)), out(d.size());
    float sum = 0.0f;
    const float den = 2.0f * sigma * sigma;
    for (int i = -r; i <= r; ++i)
      sum += ker[static_cast<size_t>(i + r)] = std::exp(-(i * i) / den);
    for (float &v : ker)
      v /= sum;
    for (int i = 0; i < len; ++i) {
      float acc = 0.0f;
      for (int k = -r; k <= r; ++k) {
        int j = i + k;
        j = j < 0 ? -j : j >= len ? 2 * len - j - 2
                                  : j;
        acc += d[static_cast<size_t>(j)] * ker[static_cast<size_t>(k + r)];
      }
      out[static_cast<size_t>(i)] = acc;
    }
    d.swap(out);
  }

  const Built &built() const {
    assert(!empty());
    if (built_)
      return b_;
    // 加权样本按值升序 + 累积概率
    static thread_local std::vector<float> val, cum, cdf;
    static thread_local std::vector<uint8_t> level;
    static thread_local std::vector<size_t> order;
    val.clear(), level.clear();
    for (size_t l = 0; l < levels_.size(); ++l)
      for (const float v : levels_[l])
        val.push_back(v), level.push_back(static_cast<uint8_t>(l));
    const size_t m = val.size();
    order.resize(m);
    std::iota(order.begin(), order.end(), size_t{0});
    std::sort(order.begin(), order.end(), [](size_t a, size_t b) { return val[a] < val[b]; });
    uint64_t total = 0;
    for (const uint8_t l : level)
      total += uint64_t{1} << l;
    const float inv = 1.0f / static_cast<float>(total);
    cum.resize(m);
    float c = 0.0f;
    for (size_t i = 0; i < m; ++i)
      cum[i] = c += static_cast<float>(uint64_t{1} << level[order[i]]) * inv;
    // 矩
    double sw = 0.0, swx = 0.0, m2 = 0.0, m3 = 0.0, m4 = 0.0;
    for (size_t l = 0; l < levels_.size(); ++l)
      for (const float v : levels_[l]) {
        const double w = static_cast<double>(uint64_t{1} << l);
        sw += w, swx += w * v;
      }
    const double mu = swx / sw;
    for (size_t l = 0; l < levels_.size(); ++l)
      for (const float v : levels_[l]) {
        const double w = static_cast<double>(uint64_t{1} << l), d = v - mu, d2 = d * d;
        m2 += w * d2, m3 += w * d2 * d, m4 += w * d2 * d2;
      }
    Moments &mo = b_.mom;
    mo.mean = mu, mo.var = m2 / sw;
    mo.skew = mo.var < 1e-14 ? 0.0 : m3 / sw / (mo.var * std::sqrt(mo.var));
    mo.kurt = mo.var < 1e-14 ? 0.0 : m4 / sw / (mo.var * mo.var) - 3.0;
    // PDF: 阶梯 CDF F(x) = max{F_j : x_j ≤ x} 在 [min, max] 网格上求值 (末点钉 max) → 平滑 → 差分.
    //   两侧各留 ⌈3σ⌉ 格白 (左 0 / 右 F(max)): 端点质量的跳变整段落在核支撑内, 否则镜像边界把首格质量当常数抹掉、末格跳变剩零头
    const size_t n = res_;
    b_.pdf_x.resize(n - 1), b_.pdf_y.resize(n - 1);
    if (min_ == max_) {
      std::fill(b_.pdf_x.begin(), b_.pdf_x.end(), min_);
      std::fill(b_.pdf_y.begin(), b_.pdf_y.end(), 0.0f);
    } else {
      static thread_local std::vector<float> gx;
      gx.resize(n);
      const float dx = (max_ - min_) / static_cast<float>(n - 1);
      for (size_t i = 0; i < n; ++i)
        gx[i] = i + 1 == n ? max_ : min_ + static_cast<float>(i) * dx;
      const float s = sigma();
      const size_t pad = radius(s);
      cdf.assign(n + 2 * pad, 0.0f);
      float F = 0.0f;
      for (size_t i = 0, j = 0; i < n; ++i) {
        for (; j < m && val[order[j]] <= gx[i]; ++j)
          F = cum[j];
        cdf[pad + i] = F;
      }
      std::fill(cdf.begin() + static_cast<std::ptrdiff_t>(pad + n), cdf.end(), F);
      blur(cdf, s);
      for (size_t i = 0; i + 1 < n; ++i) {
        const float ddx = gx[i + 1] - gx[i], ddy = cdf[pad + i + 1] - cdf[pad + i];
        b_.pdf_x[i] = (gx[i] + gx[i + 1]) * 0.5;
        b_.pdf_y[i] = ddx > 0 ? std::max(0.0f, ddy / ddx) : 0.0f;
      }
    }
    // ICDF: 广义逆 Q(u) = min{Q_j : u_j ≥ u} (同 u 的样本取最大值) 在 [u_min, u_max] 网格上求值 (末点钉 u_max) → 平滑
    //   (u 轴两端本就是 Q = min / max 的平台, 镜像边界即正确延拓, 不留白)
    static thread_local std::vector<float> ku, kq;
    ku.clear(), kq.clear();
    for (size_t i = 0; i < m; ++i) {
      if (!ku.empty() && cum[i] == ku.back()) {
        kq.back() = val[order[i]];
      } else {
        ku.push_back(cum[i]);
        kq.push_back(val[order[i]]);
      }
    }
    b_.icdf_u.resize(n), b_.icdf_q.resize(n);
    const float u0 = ku.front(), u1 = ku.back(), du = (u1 - u0) / static_cast<float>(n - 1);
    for (size_t i = 0, j = 0; i < n; ++i) {
      b_.icdf_u[i] = i + 1 == n ? u1 : u0 + static_cast<float>(i) * du;
      while (j + 1 < ku.size() && ku[j] < b_.icdf_u[i])
        ++j;
      b_.icdf_q[i] = kq[j];
    }
    blur(b_.icdf_q, sigma());
    built_ = true;
    return b_;
  }
};

} // namespace math::distribution
