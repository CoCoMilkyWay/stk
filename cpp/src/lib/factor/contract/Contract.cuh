// 设备侧共用件 (与 Scalar.hpp 宿主契约对仗; TS / CS / Stat 三族的 GPU 核同一份): 断言 FACTOR_CUDA_OK / 一格 DVal / 块宽 kCB /
//   契约公式的 __device__ 版 / 片上排序核 (保序键 ord · ukey + 块内基数排序 sort_keys + 二分 lower_bound · upper_bound)
//   【禁用】--use_fast_math: 公式与宿主逐位一致.
#pragma once

#include "lib/factor/contract/Call.hpp"
#include "lib/factor/contract/Domain.hpp"
#include "lib/factor/contract/Scalar.hpp"

#include <cassert>
#include <cstdint>
#include <cub/cub.cuh>
#include <cuda_runtime.h>

// 无错误处理, 只断言: 越早炸越好
#define FACTOR_CUDA_OK(call)                      \
  do {                                            \
    const cudaError_t e_ = (call);                \
    assert(e_ == cudaSuccess && "CUDA 调用失败"); \
    (void)e_;                                     \
  } while (0)

namespace factor::gpu {

// 设备侧 Val (SoA 两平面读出来的一格)
struct DVal {
  float v;
  uint8_t m;
};

inline constexpr int kCB = 512; // 一行一 block 的线程数 (CS 行核 / Stat 秩同一块宽; 每 SM 驻 2 块)

namespace dev {

// ---- 与 Scalar.hpp 逐字一致的 __device__ 版 (公式一个字都不能改) ----

// 有限性判据 (branchless): 有限 → v*0 == 0; inf/NaN → NaN != 0. 依赖 -fno-fast-math
__device__ __forceinline__ bool fin(float v) { return v * 0.f == 0.f; }

// 全并列: 有效样本极值 hi > lo (精确)
__device__ __forceinline__ bool spread(float lo, float hi) { return hi > lo; }
// 相消: den 相对于两侧量级 scale
__device__ __forceinline__ bool den_ok(double den, double scale) { return fabs(den) > static_cast<double>(kRelEps) * (scale + 1e-30); }
// 对数比 ln(clamp(x/y, ε, 1/ε)) (与 host 的 log_ratio 同式): 双正 → 夹到 ±kLogCap; x ≤ 0 → −kLogCap; y ≤ 0 → +kLogCap; 双非正 → 0
__device__ __forceinline__ float log_ratio(float x, float y) {
  const bool px = x > 0.f, py = y > 0.f;
  const float l = logf(fmaxf(x, 1e-30f)) - logf(fmaxf(y, 1e-30f));
  return px && py ? fminf(fmaxf(l, -kLogCap), kLogCap) : (py ? -kLogCap : (px ? kLogCap : 0.f));
}
// 并列均秩的 pct rank: (mean_rank − 1)/(m − 1), m ≤ 1 → 0.5
__device__ __forceinline__ float pct_of(int less, int eq, int m) {
  if (m <= 1)
    return 0.5f;
  const double mean = static_cast<double>(less) + (static_cast<double>(eq) + 1.0) * 0.5;
  return static_cast<float>((mean - 1.0) / static_cast<double>(m - 1));
}
// 出口 = Contract::mk(): 无效或非有限 (溢出) → {0, 0}
__device__ __forceinline__ void store(float *ov, uint8_t *om, int i, float v, bool m) {
  const bool f = m && fin(v);
  ov[i] = f ? v : 0.f;
  om[i] = f ? 1 : 0;
}

// ---- 片上排序核 (契约【序统计】; CS 序统计族与 Stat 秩同一核): 保序键 → 块内基数排序进 shared → 每格二分 less / eq ----
// float → 保序 int 编码 (a < b ⟺ ord(a) < ord(b)); ±0 先归一为 +0, 与 host 的 fmin/fmax 判等一致
__device__ __forceinline__ int ord(float f) {
  const int i = __float_as_int(f + 0.f);
  return i >= 0 ? i : i ^ 0x7fffffff;
}
// 逆编码 (ord 是对合: 负数支的符号位不动, 再异或一次即还原)
__device__ __forceinline__ float unord(int i) { return __int_as_float(i >= 0 ? i : i ^ 0x7fffffff); }
inline constexpr uint32_t kPadKey = 0xffffffffu; // 池外 / 无效 / 补位格的键 (有限 float 的键 ≤ 0xff7fffff), 排最后
__device__ __forceinline__ uint32_t ukey(float f) { return static_cast<uint32_t>(ord(f)) ^ 0x80000000u; }
__device__ __forceinline__ float unkey(uint32_t k) { return unord(static_cast<int>(k ^ 0x80000000u)); }
__device__ __forceinline__ int lower_bound(const uint32_t *s, int n, uint32_t key) { // 首个 ≥ key
  int lo = 0, hi = n;
  while (lo < hi) {
    const int mid = (lo + hi) >> 1;
    if (s[mid] < key)
      lo = mid + 1;
    else
      hi = mid;
  }
  return lo;
}
__device__ __forceinline__ int upper_bound(const uint32_t *s, int n, uint32_t key) { // 首个 > key
  int lo = 0, hi = n;
  while (lo < hi) {
    const int mid = (lo + hi) >> 1;
    if (s[mid] <= key)
      lo = mid + 1;
    else
      hi = mid;
  }
  return lo;
}
template <int ITEMS>
struct SortSh {
  using Sort = cub::BlockRadixSort<uint32_t, kCB, ITEMS>;
  static constexpr int N = kCB * ITEMS;
  union {
    typename Sort::TempStorage sort;
    uint32_t key[N]; // 排好的键 (补位键在末尾)
  };
};
// 块内集体: keys (blocked 排布) 排好写进 sh.key, 返回非补位键数. 入口先过线: 上一轮对 sh.key 的读与本轮的排序暂存是同一块 shared
template <int ITEMS>
__device__ inline int sort_keys(SortSh<ITEMS> &sh, uint32_t (&keys)[ITEMS]) {
  __syncthreads();
  typename SortSh<ITEMS>::Sort(sh.sort).Sort(keys);
  __syncthreads();
#pragma unroll
  for (int j = 0; j < ITEMS; ++j)
    sh.key[threadIdx.x * ITEMS + j] = keys[j];
  __syncthreads();
  return lower_bound(sh.key, SortSh<ITEMS>::N, kPadKey);
}

} // namespace dev

// 主机侧小工具 (避免依赖 <algorithm>)
inline int hmin(int a, int b) { return a < b ? a : b; }
inline int hmax(int a, int b) { return a > b ? a : b; }

} // namespace factor::gpu
