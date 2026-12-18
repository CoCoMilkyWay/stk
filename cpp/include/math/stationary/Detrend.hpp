#pragma once

// 一段的平稳化 (Features → Transform 链的第 2 步; 全部因果, 段首从零起, 预热段由调用方丢弃)
//   MA 去趋势 ma_detrend: y_t = x_t − MA_W(x)_t, 窗未满取已有前缀的均值 (不保证消单位根, 对窗敏感)
//   整数差分 int_diff: (1 − L)^d x, d ∈ 0..3, 预热 d 个 (强力消单位根, 可能过度平稳)
//   分数差分 frac_diff: 阈值截断 FFD (López de Prado, AFML 第 5 章): w_0 = 1, w_k = −w_{k−1} (d − k + 1) / k, |w_k| < kFfdCut 或满窗即止;
//     预热 = 权长 − 1 (温和去单位根, 保留长期记忆)
#include <cassert>
#include <cmath>
#include <cstddef>
#include <vector>

namespace math::stationary {

inline void ma_detrend(const float *in, float *out, size_t n, int window) {
  assert(window > 0);
  const size_t w = static_cast<size_t>(window);
  const float inv_w = 1.0f / static_cast<float>(window);
  float sum = 0.0f;
  for (size_t i = 0; i < n; ++i) {
    sum += in[i];
    if (i < w) {
      out[i] = in[i] - sum / static_cast<float>(i + 1);
    } else {
      sum -= in[i - w];
      out[i] = in[i] - sum * inv_w;
    }
  }
}

inline void int_diff(const float *in, float *out, size_t n, int d) {
  static constexpr float kBinom[4][4] = {{1}, {1, -1}, {1, -2, 1}, {1, -3, 3, -1}};
  assert(d >= 0 && d <= 3);
  const size_t ud = static_cast<size_t>(d);
  for (size_t i = 0; i < n; ++i) {
    float s = 0.0f;
    for (size_t k = 0; k <= ud && i >= ud; ++k)
      s += kBinom[d][k] * in[i - k];
    out[i] = s;
  }
}

inline constexpr float kFfdCut = 1e-5f;

struct FFDWeights {
  std::vector<float> w;
  void compute(float d, int window) {
    w.assign(1, 1.0f);
    for (int k = 1; k < window; ++k) {
      const float x = -w.back() * (d - static_cast<float>(k) + 1.0f) / static_cast<float>(k);
      if (std::abs(x) < kFfdCut)
        break;
      w.push_back(x);
    }
  }
  size_t size() const { return w.size(); }
};

inline void frac_diff(const float *in, float *out, size_t n, const FFDWeights &f) {
  const size_t L = f.size();
  assert(L > 0);
  for (size_t i = 0; i < n; ++i) {
    float s = 0.0f;
    for (size_t j = 0; j < L && i + 1 >= L; ++j)
      s += f.w[j] * in[i - j];
    out[i] = s;
  }
}

} // namespace math::stationary
