#pragma once

#include "lib/factor/contract/Param.hpp"
#include "lib/math/fit/Lsq.hpp"
#include <algorithm>
#include <cassert>
#include <cmath>

namespace factor {

namespace lsq = math::lsq;

// ---- 值 + 有效位 ----
struct Val {
  float v = 0.f;
  bool m = false;
};

// 入口: 非有限 → 无效. 落盘 NaN 在此转成 {0, false}, 之后全链路无 NaN
inline Val in(float x) { return std::isfinite(x) ? Val{x, true} : Val{0.f, false}; }
// 出口: 无效或非有限 (溢出) → {0, false}
inline Val mk(double v, bool m) {
  const float f = static_cast<float>(v);
  const bool ok = m && std::isfinite(f);
  return Val{ok ? f : 0.f, ok};
}

// ---- 退化判据 (三后端必须用同一式) ----
// 全并列: lo/hi = 有效样本极值. 精确比较, 无阈值
inline bool spread(float lo, float hi) { return hi > lo; }
// 相消: den 相对于两侧量级 scale
inline bool den_ok(double den, double scale) { return std::fabs(den) > static_cast<double>(kRelEps) * (scale + 1e-30); }
// 对数比 ln(clamp(x/y, ε, 1/ε)): 两侧皆正 → 夹到 ±kLogCap; x ≤ 0 → −kLogCap (比值 → 0); y ≤ 0 → +kLogCap; 双非正 → 0
inline float log_ratio(float x, float y) {
  const bool px = x > 0.f, py = y > 0.f;
  const float l = std::log(std::fmax(x, 1e-30f)) - std::log(std::fmax(y, 1e-30f)); // fmax 只为不算 log(≤0), 非正侧在下行被 select 掉
  return px && py ? std::clamp(l, -kLogCap, kLogCap) : (py ? -kLogCap : (px ? kLogCap : 0.f));
}

// ---- 并列均秩的 pct rank: (mean_rank − 1)/(m − 1), m ≤ 1 → 0.5 ----
inline float pct_of(int less, int eq, int m) {
  if (m <= 1)
    return 0.5f;
  const double mean = static_cast<double>(less) + (static_cast<double>(eq) + 1.0) * 0.5;
  return static_cast<float>((mean - 1.0) / static_cast<double>(m - 1));
}
float probit(double p);

// ---- 【序统计】全族精确: 秩 (TsRankCum / TsRankRoll / CsRank / CsNormRank / CsGroupRank / CsBucket / CsLinRank* 的元) 与分位 (TsQuantileRoll / CsQuantile / CsWinsor) ----
//   不用等宽桶: 桶的分辨率由极值定, 重尾输入一个离群点就把其余样本压进同一桶 —— 秩成大块并列, 分位 / 缩尾界落到桶心,
//   恰在最需要稳健统计的时候失真.
//   秩: less / eq = 样本集里 < x / = x 的个数 (float 判等, ±0 同值), pct = pct_of(less, eq, n); 计数是整数 → 三后端逐位一致.
//     TS 样本集含 x_t 自身 (eq ≥ 1). CS 样本集 = 池内 (组秩 = 本组池成员); 池外格 eq 可为 0 (落在相邻两池样本秩的中点), 夹到 [0, 1].
//     全并列 → pct_of 自然给 0.5 (池外格按自身位置给 0 / 0.5 / 1).
//   分位: Q_k = 升序样本的第 q_rank(k, n) 个 (取样本本身, 不插值) → 三后端逐位一致 (±0 只差符号, 值相等).
//   分桶: bucket_of(pct, k) 作用在精确秩上.
// 第 ⌈k·n⌉ 名 (1 起, 夹到 [1, n]; k ≤ 0 → 最小, k ≥ 1 → 最大). k·n 须在 double 下取整: k 是 Param 的 float, 先提升再乘
// (float 乘法会把 1.0000000149 舍成 1.0, 差一名); 上分位的 1 − k 同样先提升再减
HOST_DEV inline int q_rank(double k, int n) {
  const double c = ceil(k * n);
  return c < 1.0 ? 1 : (c > n ? n : static_cast<int>(c));
}
// floor(pct·k) 夹到 [0, k−1] (pct 已夹到 [0, 1]; pct = 1 落末桶)
HOST_DEV inline int bucket_of(float pct, int k) {
  const int b = static_cast<int>(floor(static_cast<double>(pct) * k));
  return b < 0 ? 0 : (b >= k ? k - 1 : b);
}

// ---- N 元回归 (CsLinRankRoll; 三后端共用) ----
//   一行的矩 = 样本格上 x̃ x̃ᵀ 的上三角 (math::lsq::tri_index 布局) 接 Σ x̃ r̃ (n 个), 共 lr_moms(n) 个 double; 窗内各行矩相加即池化.
//   岭解 (G + k·(tr G / n)·I) w = b (lib/math/fit/Lsq.hpp); tr G = 0 (窗内无样本) / 非正定 → w = 0
HOST_DEV constexpr int lr_moms(int n) { return lsq::tri(n) + n; }
inline constexpr int kLrMoms = lr_moms(kLrN);
HOST_DEV inline void lr_solve(const double *s, int n, double k, double *w) {
  double A[kLrN * kLrN];
  lsq::unpack(s, n, A);
  for (int i = 0; i < n; ++i)
    w[i] = s[lsq::tri(n) + i];
  if (!lsq::ridge(A, n, k) || !lsq::chol(A, n)) {
    for (int i = 0; i < n; ++i)
      w[i] = 0.0;
    return;
  }
  lsq::chol_solve(A, n, w);
}

} // namespace factor
