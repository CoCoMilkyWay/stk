#pragma once

// 最小二乘的线性代数核 (全仓唯一; 主机 / 设备两用): 法方程 (XᵀX + 岭) β = Xᵀy 一律走它
//   矩: 对称阵只存上三角, 按行展开 tri_index (tri(n) 个); 累加什么 (原矩 / 去均值 / 秩) 归调用方, 解前落成稠密 A [n][n] 的下三角
//   岭 ridge: 对角加 k · 平均对角 (迹非正 = 窗内无样本 → false)
//   解 chol ⇄ chol_solve: 就地 Cholesky 成下三角 L (主元 ≤ tol · 对角 → false = 非正定) → L Lᵀ x = b 就地 (b 带步长: 多右端按列解)
//   N 元回归 lr_solve (lib/factor/contract/Contract.hpp, 三后端) / fund::Panel 趋势与曲度回归 / CTA 岭回归曲面 / 成本模型 PPML 的 Newton 步 / Agent 剥参照残差 / ADF 同用
#include "lib/base/os/HostDev.hpp"

#include <cmath>

namespace math::lsq {

HOST_DEV constexpr int tri(int n) { return n * (n + 1) / 2; }
HOST_DEV constexpr int tri_index(int i, int j, int n) { return i * n - i * (i - 1) / 2 + j - i; } // 上三角 (i ≤ j) 的下标

// 上三角 s → A [n][n] 的下三角
HOST_DEV inline void unpack(const double *s, int n, double *A) {
  for (int i = 0; i < n; ++i)
    for (int j = 0; j <= i; ++j)
      A[i * n + j] = s[tri_index(j, i, n)];
}

// 对角加 k · tr / n; tr ≤ 0 → false (不动)
HOST_DEV inline bool ridge(double *A, int n, double k) {
  double tr = 0.0;
  for (int i = 0; i < n; ++i)
    tr += A[i * n + i];
  if (!(tr > 0.0))
    return false;
  const double lam = k * tr / n;
  for (int i = 0; i < n; ++i)
    A[i * n + i] += lam;
  return true;
}

// 就地 Cholesky (只读写下三角): A = L Lᵀ; 主元 d ≤ tol · A_jj → false
HOST_DEV inline bool chol(double *A, int n, double tol = 0.0) {
  for (int j = 0; j < n; ++j) {
    double d = A[j * n + j];
    for (int k = 0; k < j; ++k)
      d -= A[j * n + k] * A[j * n + k];
    if (!(d > tol * A[j * n + j]))
      return false;
    A[j * n + j] = sqrt(d);
    for (int i = j + 1; i < n; ++i) {
      double s = A[i * n + j];
      for (int k = 0; k < j; ++k)
        s -= A[i * n + k] * A[j * n + k];
      A[i * n + j] = s / A[j * n + j];
    }
  }
  return true;
}

// L Lᵀ x = b 就地: b[i · stride] → x_i
HOST_DEV inline void chol_solve(const double *L, int n, double *b, int stride = 1) {
  for (int i = 0; i < n; ++i) {
    double v = b[i * stride];
    for (int k = 0; k < i; ++k)
      v -= L[i * n + k] * b[k * stride];
    b[i * stride] = v / L[i * n + i];
  }
  for (int i = n - 1; i >= 0; --i) {
    double v = b[i * stride];
    for (int k = i + 1; k < n; ++k)
      v -= L[k * n + i] * b[k * stride];
    b[i * stride] = v / L[i * n + i];
  }
}

} // namespace math::lsq
