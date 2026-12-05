#pragma once

#include <bit>
#include <cassert>
#include <cmath>
#include <complex>
#include <cstddef>
#include <cstdint>
#include <numbers>
#include <vector>

// ============================================================================
// DayPSD: 单日功率谱 (按天分段, 与 TS 链的逐天处理一致)
// ============================================================================
// 一天 VR 个样本 (NaN = 缺): 有效样本去均值, 缺样本补 0, Hann(VR) 加窗, 零填到 N = 2^k ≥ VR,
// 实 FFT → 单边功率 P[k], k ∈ [0, N/2]. 频率轴: bin k ↔ 周期 N/k 个样本 (L_1min: 分钟).
// 归一化: 除以有效样本上的窗能量 Σw², 缺得多的天不会因补零显得"更安静".
// 去均值偏差修正 (unbias): 减掉的样本均值 ε̄ 与各 bin 相关, 白噪声下 E|X_k|² = σ²(Σw² − |W_k|²/L),
// W_k = Hann 零填后的 DFT, L = VR. |W_k|² 只在主瓣 (k ≲ 2N/L) 显著: 单日 (255/256) k=1 压 17%,
// k=2 起可忽略. 逐 bin 乘 1/(1 − |W_k|²/(L·Σw²)) 还回去, 白噪声下精确; 有色谱 / 带缺口是近似
// (只动前几 bin, 幅度如上).
// 不跨天拼接 → 隔夜跳空不进谱; 多天/多资产的谱在调用方做算术平均 (逐批收敛).
// 段长运行时定 (构造一次建 Hann / 旋转因子 / 位逆序表, 之后 compute 零分配); 一线程一份.
// ============================================================================

namespace math::spectral {

constexpr size_t next_pow2(size_t v) {
  size_t n = 1;
  while (n < v)
    n <<= 1;
  return n;
}

struct DayPSD {
  size_t VR = 0, N = 0;
  std::vector<float> power;  // [n_freqs()]
  std::vector<float> hann;   // [VR]
  std::vector<float> unbias; // [n_freqs()] 去均值偏差修正 1/(1 − |W_k|²/(L·Σw²)), 见文件头

  size_t n_freqs() const { return N / 2 + 1; }
  size_t min_valid() const { return VR / 4; } // 有效样本太少 → 该天不计谱

  explicit DayPSD(size_t vr) : VR(vr), N(next_pow2(vr)), power(N / 2 + 1), hann(vr), unbias(N / 2 + 1), in_(N), buf_(N), tw_(N / 2), rev_(N) {
    assert(VR > 1 && "Hann 窗分母 VR − 1");
    for (size_t k = 0; k < N / 2; ++k)
      tw_[k] = std::polar(1.0f, static_cast<float>(-2.0 * std::numbers::pi * static_cast<double>(k) / static_cast<double>(N)));
    for (size_t i = 0, lg = static_cast<size_t>(std::countr_zero(N)); i < N; ++i) {
      size_t r = 0;
      for (size_t j = 0, x = i; j < lg; ++j, x >>= 1)
        r = (r << 1) | (x & 1);
      rev_[i] = static_cast<uint32_t>(r);
    }
    double w2 = 0.0;
    for (size_t i = 0; i < VR; ++i) {
      hann[i] = static_cast<float>(0.5 * (1.0 - std::cos(2.0 * std::numbers::pi * static_cast<double>(i) / static_cast<double>(VR - 1))));
      w2 += static_cast<double>(hann[i]) * hann[i];
    }
    // |W_k|² = 窗零填后的功率谱 (fft_power 已除 N, 乘回)
    for (size_t t = 0; t < N; ++t)
      in_[t] = t < VR ? hann[t] : 0.0f;
    fft_power();
    for (size_t k = 0; k < n_freqs(); ++k) {
      const double wk2 = static_cast<double>(power[k]) * static_cast<double>(N);
      const double d = 1.0 - wk2 / (static_cast<double>(VR) * w2);
      assert(d > 0.0); // k=0 处 = 1/3 (Hann: (Σw)²/(L·Σw²) = 2/3), 其余更接近 1
      unbias[k] = static_cast<float>(1.0 / d);
    }
  }

  // 返回 false = 有效样本不足, power 未写
  bool compute(const float *x) {
    double sum = 0.0;
    size_t n_valid = 0;
    for (size_t t = 0; t < VR; ++t) {
      const float v = x[t];
      if (v == v) {
        sum += v;
        ++n_valid;
      }
    }
    if (n_valid < min_valid())
      return false;
    const float mean = static_cast<float>(sum / static_cast<double>(n_valid));
    double w2 = 0.0;
    for (size_t t = 0; t < VR; ++t) {
      const float v = x[t];
      if (v == v) {
        in_[t] = (v - mean) * hann[t];
        w2 += static_cast<double>(hann[t]) * hann[t];
      } else {
        in_[t] = 0.0f;
      }
    }
    for (size_t t = VR; t < N; ++t)
      in_[t] = 0.0f;
    fft_power();
    const float inv = static_cast<float>(static_cast<double>(N) / w2); // fft_power 已除 N, 还回来再除 Σw²
    for (size_t k = 0; k < n_freqs(); ++k)
      power[k] *= inv * unbias[k];
    return true;
  }

private:
  std::vector<float> in_;                 // [N] 加窗零填后的实输入
  std::vector<std::complex<float>> buf_;  // [N] FFT 工作区
  std::vector<std::complex<float>> tw_;   // [N/2] 旋转因子 e^{-2πik/N}
  std::vector<uint32_t> rev_;             // [N] 位逆序

  // in_ → power (|X_k|² / N, k ∈ [0, N/2]): 位逆序装载 + 迭代 radix-2
  void fft_power() {
    for (size_t i = 0; i < N; ++i)
      buf_[rev_[i]] = {in_[i], 0.0f};
    for (size_t m = 2; m <= N; m <<= 1) {
      const size_t h = m >> 1, step = N / m;
      for (size_t k = 0; k < N; k += m)
        for (size_t j = 0; j < h; ++j) { // 复乘手展: precise-math TU 下 complex operator* 走 __mulsc3 (NaN 修补分支)
          const std::complex<float> w = tw_[j * step], v = buf_[k + j + h], u = buf_[k + j];
          const std::complex<float> t{w.real() * v.real() - w.imag() * v.imag(), w.real() * v.imag() + w.imag() * v.real()};
          buf_[k + j] = u + t;
          buf_[k + j + h] = u - t;
        }
    }
    const float scale = 1.0f / static_cast<float>(N);
    for (size_t k = 0; k < n_freqs(); ++k)
      power[k] = std::norm(buf_[k]) * scale;
  }
};

} // namespace math::spectral
