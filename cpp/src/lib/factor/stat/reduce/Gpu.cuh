// Stat 评估算子的 GPU 后端 (CUDA, sm_75 / RTX 2060 6GB / 336 GB·s⁻¹; nvcc)
//   语义契约见 lib/factor/stat/rank/Rank.hpp, 行核见 stat/rank/Row.cuh (rank_rows / quant_rows / row_stat). 本文件与 stat/reduce/Cpu.hpp 完全独立,
//   出口 StatOut (三级 = 宿主 Fold stat_of 按日序 merge, 与 CPU 同序). 纯 rIC 逐行算相关; 唯一的累加核:
//     stat_days  grid (⌈C · NB / kWarps⌉, H) × kWB, 一 warp 一 (候选, 整日段, 持有期): 段内逐行 row_stat → 当日 Sum (lane 0 攒头, lane q 攒组 q,
//                与 Sum::add 同式) → day[c][h][d]; 段长 = 一日 (C = 1: 按日撒满 warp) / 整日 R ≥ kRows (C > 1: 同块 kWarps 个候选同一 (t, h),
//                标签行一次进 L1 共用). C = 1 另可落一级 rows[h][t]. 日内行序累加, 与 CPU 求和序同
//   换手在宿主算 (成本平面上显存装不下), 回传已定向的 rx 即可。
//   【禁用】--use_fast_math.
#pragma once

#include "lib/factor/stat/rank/Rank.hpp"
#include "lib/factor/stat/rank/Row.cuh"
#include "lib/factor/stat/reduce/Fold.hpp"

#include <cassert>
#include <cstdint>
#include <cuda_runtime.h>

namespace factor::stat::gpu {

using factor::stat::Labels;
using factor::stat::Mode;
using factor::stat::Ret;
using factor::stat::Sum;

inline constexpr int kRows = 128; // 批 (C > 1) 一段 = 整日的 ≥ kRows / S 日
// 一段的行数: 一日 (C = 1) / 整日对齐的 R = S · max(1, ⌊kRows / S⌋) (C > 1)
inline int part_rows(int S, int C) { return C == 1 ? S : S * (kRows / S > 0 ? kRows / S : 1); }
inline int n_parts(const Span &s, int C) { return (s.rows() + part_rows(s.g.S, C) - 1) / part_rows(s.g.S, C); }

namespace k {

__global__ void stat_ric(const uint16_t *rx, Span s, Labels L, Mode m, RankGrid grid, float *ric) {
  const int lane = threadIdx.x & 31, i = blockIdx.x * kWarps + (threadIdx.x >> 5), hi = blockIdx.y;
  if (i >= grid.stat_rows(s))
    return;
  const int t = s.t_lo + grid.time(i);
  // 每个 warp 只算一个采样点; rIC 按原行轴落, 同段其余行无效。
  if (grid.step > 1)
    for (int r = lane; r < grid.step; r += 32)
      if (r != grid.first)
        ric[i * grid.step + r] = StatOut::kMissing;
  bool ok = false;
  float v = 0.f;
  if (m.at.on(L.hd.k[hi], s.g).opens(t))
    v = dev::corr_row(rx + static_cast<size_t>(grid.index(t)) * s.A, L.l[hi].ry + static_cast<size_t>(t) * s.A, s.A, ok, lane);
  if (lane == 0)
    ric[StatOut::row_index(s, hi, t)] = ok ? v : StatOut::kMissing;
}

__global__ void __launch_bounds__(kWB, 2) stat_days(const uint16_t *rx, int C, Span s, Labels L, Mode m, int R, int NB, StatOut out) {
  __shared__ Slots sh;
  const int lane = threadIdx.x & 31, warp = threadIdx.x >> 5;
  const int w = blockIdx.x * kWarps + warp;
  if (w >= C * NB) // warp 一致; 核内没有块级同步, 整 warp 直接退出安全
    return;
  const int c = w % C, tb = w / C;
  const int A = s.A, H = L.hd.n, hi = blockIdx.y, S = s.g.S, D = s.days();
  const Ret ret = m.r;
  const rule::Hold hd = m.at.on(L.hd.k[hi], s.g);
  const Label lb = L.l[hi];
  const int t_begin = s.t_lo + tb * R, t_end = min(s.t_hi(), t_begin + R);
  const uint16_t *rxc = rx + static_cast<size_t>(c) * s.n();

  Sum::Head head;          // 当日: lane 0 攒头
  double gd = 0.0, cd = 0; // 当日: lane q < kGroups 攒组 q
  for (int t = t_begin; t < t_end; ++t) {
    const size_t base = static_cast<size_t>(t) * A;
    const Row r = dev::row_stat(rxc + base, Chain{s, hd, lb, L.eo, t}, sh.gs[warp], sh.gc[warp], lane);
    if (lane == 0)
      out.land(StatOut::row_index(s, hi, t), r);
    if (!out.day)
      continue;
    if (lane == 0)
      head.add(r, ret);
    if (r.ok) {
      float gq = 0.f; // lane q 取 group[q] / n_held[q] (编译期展开的 select, Row 留在寄存器)
      unsigned cq = 0;
#pragma unroll
      for (int q = 0; q < kGroups; ++q)
        if (q == lane)
          gq = r.group[q], cq = r.n[q];
      gd += static_cast<float>(factor::stat::ret_as(gq, cq, r.market, r.cap, ret)), cd += cq;
    }
    if ((t - s.t_lo + 1) % S == 0) { // 日末: 落当日 (每字段恰由一个 lane 写)
      Sum &o = out.day[(static_cast<size_t>(c) * H + hi) * D + (t - s.t_lo) / S];
      if (lane == 0)
        o.h = head;
      if (lane < kGroups)
        o.group[lane] = gd, o.n_held[lane] = cd;
      head = Sum::Head{}, gd = 0.0, cd = 0.0;
    }
  }
}

} // namespace k

// 设备侧各出口按本块统计段密排。
inline void accum(const Span &s, const uint16_t *rx, int C, const Labels &L, const Mode &m, StatOut out, cudaStream_t stream) {
  factor::stat::assert_span(s);
  factor::stat::assert_labels(L, s.g.S, true);
  const bool only = !out.day && !out.rows;
  const int n = only ? out.grid.stat_rows(s) : n_parts(s, C);
  const dim3 grid(static_cast<unsigned>((C * n + kWarps - 1) / kWarps), static_cast<unsigned>(L.hd.n));
  if (only) {
    assert(out.grid.step == 1 || (L.hd.n == 1 && m.at.on(L.hd.k[0], s.g).row == out.grid.first));
    k::stat_ric<<<grid, kWB, 0, stream>>>(rx, s, L, m, out.grid, out.ric);
  } else
    k::stat_days<<<grid, kWB, 0, stream>>>(rx, C, s, L, m, part_rows(s.g.S, C), n, out);
  FACTOR_CUDA_OK(cudaGetLastError());
}

} // namespace factor::stat::gpu
