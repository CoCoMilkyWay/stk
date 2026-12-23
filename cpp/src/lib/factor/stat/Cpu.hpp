// Stat 评估算子的 CPU 后端 (factor::stat::cpu; 语义契约见 lib/factor/stat/Contract.hpp, 行核见 stat/Row.hpp)
//   定位: 无 GPU 时的评估路径, 与 GPU 后端对拍 (无 golden, 两边必须 match). 不 include Gpu.cuh.
//   【分层】算子 = 行核 (Row.hpp) + 流程 (本文件), 无线程 / 无分配 / 无所有权; 谁出线程由 Exec 定 (lib/base/thread/Exec.hpp).
//   与 stat/Gpu.cuh 共用视图 (Plane / Batch / Mode / Labels / Span → StatOut):
//     rank_y_rows   标签行区间核 [t0,t1) (单线程, 绝对 t)
//     prep_label    ry[T][A]                                     ← exec.rows(rank_y_rows)
//     rank_x        rx[T][A] (按 Mode 口径 / 方向, 已定向) + 可选的 RankOrder
//     accum         rx × 标签集 → 按日切, 直写 StatOut; 探针另可逐行 / 逐格收。只取 rIC 时只算相关。
//     run_batch     一批候选: 候选串行, 候选内全核切日 (C 小也能跑满核, 只留一张 [T][A] 的 r16)
//   换手 (账集) 走 stat/Book.hpp. 标签秩 ry / r16(x) 平面 rx 由调用方持有; Workspace (Scratch [tid]) 由调用方持有, ensure 幂等.
//   出错策略: 只 assert. 【precise-math】编进 -fno-fast-math TU.
#pragma once

#include "lib/factor/stat/Contract.hpp"
#include "lib/factor/stat/Fold.hpp"
#include "lib/factor/stat/Row.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <limits>
#include <vector>

namespace factor::stat::cpu {

using factor::stat::Batch;
using factor::stat::HoldStat;
using factor::stat::Labels;
using factor::stat::Mode;
using factor::stat::Plane;
using factor::stat::Span;
using factor::stat::Sum;

// ============================================================================
// 行区间核 (单线程, 绝对 t; 下标同 [T][A] 布局)
// ============================================================================

inline void rank_y_rows(const Label &lb, int t0, int t1, int A, uint16_t *ry, Scratch &sc) {
  for (int t = t0; t < t1; ++t) {
    const size_t base = static_cast<size_t>(t) * A;
    rank_row(KeyY{lb.lv + base, lb.m + base}, A, ry + base, sc);
  }
}

// ============================================================================
// 流程 (Exec 出线程, 见 lib/base/thread/Exec.hpp)
// ============================================================================

// 调用方持有; ensure 幂等 (形状对得上零分配)
struct Workspace {
  std::vector<Scratch> sc; // [tid]
  int A = 0, threads = 0;
  void ensure(int A_, int threads_) {
    assert(A_ >= 1 && A_ <= kMaxA && threads_ >= 1);
    if (sc.size() < static_cast<size_t>(threads_))
      sc.resize(static_cast<size_t>(threads_));
    for (Scratch &s : sc)
      if (s.a.size() != static_cast<size_t>(A_))
        s.reserve(A_);
    A = A_, threads = threads_;
  }
};

// 持有期 i 的格回调转给 sink.cell
template <class S>
struct SinkCells {
  S &s;
  int i;
  static constexpr bool on = S::kCells;
  void cell(int t, int a, int g, float ret) const { s.cell(i, t, a, g, ret); }
};

// 只写平面, 不逐行 / 逐格消费。
struct DropRows {
  static constexpr bool kRows = false, kCells = false;
};

// 标签预处理: 一组标签的做多侧 (lb.lv / lb.m) → ry [T][A]. 常驻期算一次 (用 w.sc)
template <class Exec>
inline void prep_label(Exec &ex, const Label &lb, const Span &s, uint16_t *ry, Workspace &w) {
  assert(lb.lv && lb.m && ry && w.A == s.A && w.threads >= ex.threads() && "Workspace 未 ensure 到位");
  ex.rows(s.T, [&](int t0, int t1, int tid) { rank_y_rows(lb, t0, t1, s.A, ry, w.sc[static_cast<size_t>(tid)]); });
}

// 逐行填秩序, 每行一批 ⇄ 每日固定一批。fn(t, ids, tid) 只写本行, 返回有效只数。
template <class Exec, class Fn>
inline void order_rows(Exec &ex, const Span &s, const uint16_t *rx, RankOrder &order, int row, Fn &&fn) {
  assert(rx && row < s.g.S);
  order.reset(s, rx, row);
  ex.rows(s.T / order.stride, [&](int i0, int i1, int tid) {
    for (int i = i0; i < i1; ++i) {
      const int t = i * order.stride + std::max(0, row);
      order.count[i] = fn(t, order.dest(t), tid);
    }
  });
}

// 阶段 1: r16(x) 按口径 m.f / 方向 m.d → rx [T][A]。只有单时刻组合跳过其余行。
template <class Exec>
inline void rank_x(Exec &ex, Plane x, const uint8_t *g, const Mode &m, const Span &s, uint16_t *rx, Workspace &w, RankOrder *order = nullptr, int row = -1) {
  assert(s.T >= 1 && s.A >= 1 && s.A <= kMaxA);
  assert(x.v && x.m && g && rx && w.A == s.A && w.threads >= ex.threads());
  const auto rank = [&](int t, uint16_t *ids, int tid) {
    const size_t base = static_cast<size_t>(t) * s.A;
    return rank_x_row({x.v + base, x.m + base, g + base}, m.f, m.d, s.A, rx + base, w.sc[tid], ids);
  };
  if (order)
    return order_rows(ex, s, rx, *order, row, rank);
  assert(row < 0);
  ex.rows(s.T, [&](int t0, int t1, int tid) {
    for (int t = t0; t < t1; ++t)
      rank(t, nullptr, tid);
  });
}

// 已有定向秩的路径 (设备回传 / 对拍)。
template <class Exec>
inline void order_ranks(Exec &ex, const Span &s, const uint16_t *rx, RankOrder &order, int row = -1) {
  order_rows(ex, s, rx, order, row, [&](int t, uint16_t *ids, int) { return order_row(rx + static_cast<size_t>(t) * s.A, s.A, ids); });
}

// 阶段 2: rx × L 组标签 → StatOut。行核按块行 t 读, 按统计行 t − t_lo 写。
template <class Exec, class Sink>
inline void accum(Exec &ex, const Span &s, const uint16_t *rx, const Labels &L, const Mode &m, StatOut out, Sink &sink) {
  factor::stat::assert_span(s);
  factor::stat::assert_labels(L, s.g.S, true);
  const int H = L.hd.n, S = s.g.S, D = s.days(), pitch = out.stride(s);
  assert(rx && pitch >= D && (out.day || out.rows || out.ric || Sink::kRows));
  rule::Hold holds[rule::kHoldCount];
  for (int i = 0; i < H; ++i)
    holds[i] = m.at.on(L.hd.k[i], s.g);
  ex.rows(D, [&](int d0, int d1, int) {
    for (int dd = d0; dd < d1; ++dd) {
      if (out.day)
        for (int i = 0; i < H; ++i)
          out.day[static_cast<size_t>(i) * pitch + dd] = {};
      for (int t = s.t_lo + dd * S; t < s.t_lo + (dd + 1) * S; ++t) {
        const size_t base = static_cast<size_t>(t) * s.A;
        for (int i = 0; i < H; ++i) {
          const rule::Hold &hd = holds[i];
          const size_t j = static_cast<size_t>(i) * s.rows() + (t - s.t_lo);
          if (!Sink::kRows && !out.day && !out.rows) {
            bool ok = false;
            const float v = hd.opens(t) ? corr_row(rx + base, L.l[i].ry + base, s.A, ok) : 0.f;
            out.ric[j] = ok ? v : std::numeric_limits<float>::quiet_NaN();
            continue;
          }
          const Row r = row_stat(rx + base, Chain{s, hd, L.l[i], L.eo, t}, SinkCells<Sink>{sink, i});
          out.land(j, r);
          if constexpr (Sink::kRows)
            sink.row(i, t, r);
          if (out.day)
            out.day[static_cast<size_t>(i) * pitch + dd].add(r, m.r);
        }
      }
    }
  });
}

// 一批候选共用一张工作平面。单候选可直接把秩写入出口。
template <class Exec>
inline void run_batch(Exec &ex, const Batch &B, const uint8_t *g, const Mode &m, const Span &s, const Labels &L, StatOut out, Workspace &w, uint16_t *scratch = nullptr) {
  out.check(B.C, s);
  uint16_t *rx = out.rx ? out.rx : scratch;
  assert(rx && g);
  DropRows sink;
  for (int c = 0; c < B.C; ++c) {
    rank_x(ex, B.x[c], g, m, s, rx, w);
    if (out.stats())
      accum(ex, s, rx, L, m, out, sink);
    if (c + 1 < B.C)
      out.day += static_cast<size_t>(L.hd.n) * out.stride(s);
  }
}

} // namespace factor::stat::cpu
