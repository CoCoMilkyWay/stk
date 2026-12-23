// Kll — 可合并的流式分布草图 (Karnin–Lang–Liberty, FOCS 2016 的统一容量简化版)
//   存: 多层样本, 第 ℓ 层隐式权 2^ℓ, 各层容量同为 k; 层满即排序 → 掷币取奇 / 偶位的一半晋升上层 (奇数个时掷币留一端在本层);
//       秩误差 |r̂ − r| ≤ ε·n, ε = O(1/k); 合并 = 逐层并起再自底向上压 (与插入同一误差界)
//   出: 首次读时懒建一次 (add / merge / clear 即作废), 三件:
//       矩 moments (加权总体矩, 两趟) / PDF (res − 1 点, 落在区间中点) / ICDF (res 点, u 轴 [最小样本的累积概率, 1] 等距)
//       PDF = 经验阶梯 CDF 在 [min, max] 等距 res 点求值 → 高斯平滑 → 差分; ICDF = 广义逆阶梯在 u 轴等距求值 → 高斯平滑 (两侧同一 σ)
//       阶梯 + 固定核 ≡ 加权样本 KDE: 点质量 (0/1 特征) 成等面积窄峰 / ICDF 平台, 不被跨空隙插值抹成斜线
//   分位 quantile(p) = ICDF 网格线性插值, 全仓唯一的分位查询 (特征节点 DailyQuantile 同用: float 运算, 逐位定死)
//   确定性: 掷币种子固定, clear 重置 → 同输入同序即逐位同结果
#pragma once

#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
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

  void clear();
  void add(std::span<const float> x);
  void merge(const Kll &o);

  bool empty() const { return n_ == 0; }
  uint64_t count() const { return n_; }
  const Moments &moments() const { return built().mom; }
  Line pdf() const;
  Line icdf() const;
  float quantile(float p) const;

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

  void grow(size_t l);
  void compact(size_t l);

  float sigma() const { return static_cast<float>(res_) * kBlurRatio / 3.0f; }
  static size_t radius(float sigma) { return static_cast<size_t>(std::ceil(3.0f * sigma)); }
  // 归一高斯核卷积 (半径 ⌈3σ⌉, 镜像边界), 原地
  static void blur(std::vector<float> &d, float sigma);

  const Built &built() const;
};

} // namespace math::distribution
