#pragma once

#include "features/engine/store/read/Load.hpp"
#include "lib/base/thread/Exec.hpp"
#include <atomic>
#include <cassert>
#include <vector>

namespace features::store {

// ============================================================================
// 流式分析的三种平面 (网格行: 对应生产管线的 TS / CS 两段; 尾部行: 各列原生行)
// ============================================================================
//   TsPlane   data[c][a][j][t]  资产主序: 每资产每列一段连续 segs×R (TS 扫描友好), 截面按 asset_stride 跨步取
//   CsPlane   data[j][s][c][a]  切片主序: 每 (段, 切片, 列) 一段连续 A (截面友好), 每段只取 slice_t 指定的 S 行
//   RowPlane  data[c][a][j][r]  尾部行: 各列按自己的层 (不投影), 另带开盘承接值; 行 r 落在网格行 Source::at[r] (OrderFlow)
// 两种行映射对仗: 网格行 = gather (网格行 t ← 源行 Source::row[t], level_asof); 尾部行 = scatter (源行 r → 网格行 Source::at[r]).
// 列 = ReadPlan 的 ColRef; 三平面同一契约 prepare / load_batch(…, SegPlan, s0, bs), 同一个折叠核 fold_span (只差目的步长).
// A 轴 = ReadScope::axis; 列所在库经 Readers::ids 收拢到 A 轴, 资产不在该库轴 / 该库这天没落盘 (Day::has) = 无源.
// 同一个 IO 契约 (每源一个 metacol::ColumnSet: 读什么、各列怎么门控), 同一套哨兵 (metacol):
//   门控不过 / 无源 (空日, 区间首日无承接, 资产或日不在该库) → kInvalidBits, 门控过但 NaN → kNaNBits, 其余 (含 ±inf) 原样.
//   热循环一次 v != v 两种一并跳过; 要分账 (NaN vs 门控不过) 的消费方按位区分, 分母口径由消费方自己定.
// t = 有效行 (level_valid_rows, 末哨兵行不进平面). 容量准备幂等: 尺寸对得上零分配.
// ============================================================================

// 单段一任务的批装载 (TsPlane / RowPlane 共用; CsPlane 按 段 × 列块 自己拆): 批 [s0, s0 + bs) 第 j 段 = 第 s0 + j 段,
// io 池跑, 暂存按 tid; 只写本平面 (可与另一平面上的计算并发)
template <class Plane>
struct SegBatch {
  void load_batch(base::exec::ForkJoin &io, std::vector<IoSlot> &slots, const Readers &rd, const ReadPlan &plan,
                  const SegPlan &sp, size_t s0, size_t bs, const std::atomic<bool> &cancel) {
    Plane &pl = static_cast<Plane &>(*this);
    assert(bs <= pl.segs && s0 + bs <= sp.size() && slots.size() >= static_cast<size_t>(io.threads()));
    io.tasks(static_cast<int>(bs), [&](int j, int tid) {
      if (!cancel.load(std::memory_order_relaxed))
        pl.load_seg(rd, plan, sp, s0 + static_cast<size_t>(j), static_cast<size_t>(j), slots[tid]);
    });
  }
};

// ============================================================================
// TsPlane: 段批 TS 视图 (Distribution / Transform 分批流式, Preview 单段)
// ============================================================================
struct TsPlane : SegBatch<TsPlane> {
  static constexpr size_t kTransposeBlock = 64; // 转置按 64 资产一块: 块内写驻留在 64 条 cache line 上

  size_t A = 0, level = 0, R = 0, segs = 0, n_cols = 0;
  std::vector<FeatureFloat> data; // [n_cols][A][segs][R]

  size_t asset_stride() const { return segs * R; }

  // 资产 a 在平面列 c 的批内第 j 段序列 (R 个)
  const FeatureFloat *series(size_t c, size_t a, size_t j) const {
    assert(c < n_cols && a < A && j < segs);
    return data.data() + ((c * A + a) * segs + j) * R;
  }
  // (c, j, t) 截面列首元素; 资产 a 在 + a * asset_stride()
  const FeatureFloat *column(size_t c, size_t j, size_t t) const {
    assert(c < n_cols && j < segs && t < R);
    return data.data() + (c * A * segs + j) * R + t;
  }

  void prepare(size_t A_, size_t level_, size_t segs_, size_t n_cols_);

  // 第 seg 段 → 批内第 j 段: 逐日逐源读进 sl, 行投影 + 按各列 vt 折叠哨兵 + 转置
  void load_seg(const Readers &rd, const ReadPlan &plan, const SegPlan &sp, size_t seg, size_t j, IoSlot &sl);

  void clear();
};

// ============================================================================
// CsPlane: 段批 CS 视图 (Correlation / CorrelationLag / CorrelationPair) —— 每段只抽 slice_t 指定的 S 行
// ============================================================================
// 行号 g = (j·S + s)·n_cols + c  ↔  data + g·A  (切片主序: 同一 (j, s) 的全部列相邻)
struct CsPlane {
  static constexpr size_t kBlockCols = 16; // IO 一任务读的列数 (暂存 16·T·A·2B)

  size_t A = 0, level = 0, R = 0, segs = 0, S = 0, n_cols = 0;
  std::vector<size_t> slice_t;    // [segs][S] 段内行号 (>= R = 越界, 整片作废); 调用方在 load 前填
  std::vector<FeatureFloat> data; // [segs][S][n_cols][A]

  const FeatureFloat *slice(size_t j, size_t s, size_t c) const {
    assert(j < segs && s < S && c < n_cols);
    return data.data() + ((j * S + s) * n_cols + c) * A;
  }

  void prepare(size_t A_, size_t level_, size_t segs_, size_t S_, size_t n_cols_);

  // 一批 [s0, s0 + bs): (段 × 源列块) 一任务 —— 块内逐日读 (只读有切片落点的日, 列块 + 该源门控), 抽行即折叠 (暂存按 io tid)
  void load_batch(base::exec::ForkJoin &io, std::vector<IoSlot> &slots, const Readers &rd, const ReadPlan &plan,
                  const SegPlan &sp, size_t s0, size_t bs, const std::atomic<bool> &cancel);

  void clear();
};

// ============================================================================
// RowPlane: 段批尾部行视图 (OrderFlow: 各列按自己的层画, 行 r 落在网格行 Source::at[r]; 段 = 1 天)
// ============================================================================
struct RowPlane : SegBatch<RowPlane> {
  size_t A = 0, segs = 0, n_cols = 0;
  std::vector<size_t> rows, off;  // [n_cols] 列 c 的层有效行数 / 在 data 中的起点
  std::vector<FeatureFloat> data; // 列 c: [A][segs][rows[c]]
  std::vector<FeatureFloat> open; // [n_cols][A][segs] 开盘承接值 (前日末行; 不承接 = kInvalidBits)

  const FeatureFloat *series(size_t c, size_t a, size_t j) const {
    assert(c < n_cols && a < A && j < segs);
    return data.data() + off[c] + (a * segs + j) * rows[c];
  }
  FeatureFloat carry(size_t c, size_t a, size_t j) const {
    assert(c < n_cols && a < A && j < segs);
    return open[(c * A + a) * segs + j];
  }

  void prepare(size_t A_, const ReadPlan &plan, size_t segs_);

  // 第 seg 段 → 批内第 j 段: 逐源读当日 (+ 承接日) 进 sl, 原生行按各列 vt 折叠哨兵
  void load_seg(const Readers &rd, const ReadPlan &plan, const SegPlan &sp, size_t seg, size_t j, IoSlot &sl);

  void clear();
};

} // namespace features::store
