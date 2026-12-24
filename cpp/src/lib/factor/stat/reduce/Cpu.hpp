// Stat 评估算子的 CPU 后端 (factor::stat::cpu; 语义契约见 lib/factor/stat/rank/Rank.hpp, 行核见 stat/rank/Row.hpp)
//   定位: 无 GPU 时的评估路径, 与 GPU 后端对拍 (无 golden, 两边必须 match). 不 include Gpu.cuh.
//   【分层】算子 = 行核 (Row.hpp) + 流程 (本文件), 无线程 / 无分配 / 无所有权; 谁出线程由 Exec 定 (lib/base/thread/Exec.hpp).
//   与 stat/reduce/Gpu.cuh 共用视图 (Plane / Batch / Mode / Labels / Span → StatOut):
//     rank_y_rows   标签行区间核 [t0,t1) (单线程, 绝对 t)
//     prep_label    ry[T][A]                                     ← exec.rows(rank_y_rows)
//     evaluate      一根 → 定向秩与可选秩序 → 按日切, 直写 StatOut; 探针另可逐行 / 逐格收。只取 rIC 时逐行即算即弃。
//     run_batch     一批候选: 候选串行, 候选内全核切日 (C 小也能跑满核, 只留一张 [T][A] 的 r16)
//   换手 (账集) 走 stat/book/Book.hpp. 标签秩 ry / r16(x) 平面 rx 由调用方持有; Workspace (Scratch [tid]) 由调用方持有, ensure 幂等.
//   出错策略: 只 assert. 【precise-math】编进 -fno-fast-math TU.
#pragma once

#include "lib/factor/stat/rank/Row.hpp"
#include "lib/factor/stat/reduce/Fold.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <limits>
#include <span>
#include <type_traits>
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
    if (A == A_ && threads >= threads_)
      return;
    if (sc.size() < static_cast<size_t>(threads_))
      sc.resize(static_cast<size_t>(threads_));
    for (Scratch &s : sc)
      if (s.a.size() != static_cast<size_t>(A_))
        s.reserve(A_);
    A = A_, threads = threads_;
  }
};

// 标签预处理: 一组标签的做多侧 (lb.lv / lb.m) → ry [T][A]. 常驻期算一次 (用 w.sc)
template <class Exec>
inline void prep_label(Exec &ex, const Label &lb, const Span &s, uint16_t *ry, Workspace &w) {
  assert(lb.lv && lb.m && ry && w.A == s.A && w.threads >= ex.threads() && "Workspace 未 ensure 到位");
  ex.rows(s.T, [&](int t0, int t1, int tid) { rank_y_rows(lb, t0, t1, s.A, ry, w.sc[static_cast<size_t>(tid)]); });
}

// 设备回传 / 对拍按秩平面直排。回放可指定日内行子集, 反向只翻转这些行。
template <class Exec>
inline void order_ranks(Exec &ex, const Span &s, const uint16_t *src, RankGrid grid, RankOrder &order, std::span<const int> times = {}, uint16_t *flip = nullptr) {
  assert(times.empty() || grid.step == 1);
  const int n = static_cast<int>(times.size());
  for (int i = 0; i < n; ++i) {
    assert(times[i] >= 0 && times[i] < s.g.S);
    assert(std::find(times.begin(), times.begin() + i, times[i]) == times.begin() + i);
  }
  const int slots = n ? s.T / s.g.S * n : grid.rows(s);
  order.reset(s, flip ? flip : src, grid, slots);
  ex.rows(slots, [&](int i0, int i1, int) {
    for (int i = i0; i < i1; ++i) {
      const int t = n ? i / n * s.g.S + times[i % n] : i;
      const size_t off = static_cast<size_t>(t) * s.A;
      if (flip)
        for (int a = 0; a < s.A; ++a)
          flip[off + a] = oriented(src[off + a], kRev);
      order.rows[t] = {i * s.A, order_row(order.rx + off, s.A, order.dest(i))};
    }
  });
}

// 择时和反向都不改变逐行 rAC。只重算开仓行的标签侧, 仍按整日行数折算。
template <class Exec>
inline void replay(Exec &ex, const Span &s, const Labels &L, const Mode &m, const uint16_t *rx, const Sum *base, StatOut out, Workspace &w) {
  assert(rx && base && out.day && out.ric && out.pitch >= s.days());
  const int S = s.g.S;
  w.ensure(s.A, ex.threads());
  ex.rows(s.days(), [&](int lo, int hi, int tid) {
    uint16_t ry[kMaxA];
    for (int i = 0; i < L.hd.n; ++i) {
      const rule::Hold hd = m.at.on(L.hd.k[i], s.g);
      for (int d = lo; d < hi; ++d) {
        const size_t j = static_cast<size_t>(i) * out.pitch + d;
        Sum &day = out.day[j];
        day = {};
        float *ric = out.ric + static_cast<size_t>(i) * s.rows() + d * S;
        std::fill_n(ric, S, std::numeric_limits<float>::quiet_NaN());
        const int start = s.t_lo + d * S;
        for (int r = std::max(0, hd.row); r < S; r += hd.row < 0 ? 1 : S) {
          const int t = start + r;
          if (!hd.opens(t))
            continue;
          Chain c{s, hd, L.l[i], L.eo, t};
          if (!c.lb.ry) {
            rank_row(KeyY{c.lb.lv, c.lb.m}, s.A, ry, w.sc[tid]);
            c.lb.ry = ry;
          }
          Row row;
          label_row<false>(rx + static_cast<size_t>(t) * s.A, c, row, nullptr);
          day.add(row, m.r);
          if (row.ok)
            ric[r] = row.ric;
        }
        day.h.rows = base[j].h.rows;
        day.h.rac = base[j].h.rac;
      }
    }
  });
}

// 逐行相关不依赖邻行。只收 rIC 时不排前后带, 每线程只用一行秩。
template <class Exec, class Sink = void>
inline void evaluate(Exec &ex, Plane x, const uint8_t *g, const Mode &m, const Span &s, const Labels &L, StatOut out, Workspace &w, RankOrder *order = nullptr, Sink *sink = nullptr) {
  factor::stat::assert_span(s);
  out.check(1, s);
  assert(x.v && x.m && g && w.A == s.A && w.threads >= ex.threads());
  constexpr bool consume = !std::is_void_v<Sink>;
  assert(bool(sink) == consume);
  const bool full = consume || out.day || out.rows;
  const bool ric = !full && out.ric;
  assert(out.rx || (ric && !order));
  assert(!full || out.grid.step == 1);
  if (full || ric)
    factor::stat::assert_labels(L, s.g.S, true);
  const int H = L.hd.n, S = s.g.S, D = s.days(), pitch = out.stride(s);
  rule::Hold holds[rule::kHoldCount];
  for (int i = 0; i < H; ++i)
    holds[i] = m.at.on(L.hd.k[i], s.g);
  if (ric && out.grid.step > 1) {
    assert(H == 1 && holds[0].row == out.grid.first);
    std::fill_n(out.ric, s.rows(), std::numeric_limits<float>::quiet_NaN());
  }
  if (order)
    order->reset(s, out.rx, out.grid, out.grid.rows(s));
  const int start = out.rx ? 0 : s.t_lo;
  using Clock = std::chrono::steady_clock;
  const auto t0 = Clock::now();
  ex.rows(out.rx ? out.grid.rows(s) : s.rows() / out.grid.step, [&](int i0, int i1, int tid) {
    uint16_t tmp[kMaxA];
    for (int i = i0; i < i1; ++i) {
      const int t = start + out.grid.time(i);
      const size_t base = static_cast<size_t>(t) * s.A;
      uint16_t *r = out.rx ? out.rx + static_cast<size_t>(i) * s.A : tmp;
      const int n = rank_x_row({x.v + base, x.m + base, g + base}, m.f, m.d, s.A, r, w.sc[tid], order ? order->dest(i) : nullptr);
      if (order)
        order->rows[i] = {i * s.A, n};
      if (ric && t >= s.t_lo && t < s.t_hi())
        for (int h = 0; h < H; ++h) {
          bool ok = false;
          const float v = holds[h].opens(t) ? corr_row(r, L.l[h].ry + base, s.A, ok) : 0.f;
          out.ric[static_cast<size_t>(h) * s.rows() + t - s.t_lo] = ok ? v : std::numeric_limits<float>::quiet_NaN();
        }
    }
  });
  const auto t1 = Clock::now();
  if (out.time)
    out.time->rank += std::chrono::duration<double, std::milli>(t1 - t0).count();
  if (!full)
    return;
  ex.rows(D, [&](int d0, int d1, int) {
    for (int dd = d0; dd < d1; ++dd) {
      if (out.day)
        for (int i = 0; i < H; ++i)
          out.day[static_cast<size_t>(i) * pitch + dd] = {};
      for (int t = s.t_lo + dd * S; t < s.t_lo + (dd + 1) * S; ++t) {
        const uint16_t *rx = out.rx + static_cast<size_t>(t) * s.A;
        float rac = 0.f;
        bool ok = false;
        for (int i = 0; i < H; ++i) {
          const rule::Hold &hd = holds[i];
          const size_t j = static_cast<size_t>(i) * s.rows() + (t - s.t_lo);
          const Chain c{s, hd, L.l[i], L.eo, t};
          // 收盘、次日开盘和次日同刻的 lag 都是 S, 调仓时刻不参与 rAC。
          Row r;
          if (t >= hd.h) {
            if (!i || holds[i - 1].h != hd.h)
              rac = corr_row(rx, rx - c.step, s.A, ok);
            r.rac = rac, r.ok_rac = ok;
          }
          label_row(rx, c, r, out.held ? out.held + j * s.A : nullptr);
          out.land(j, r);
          if constexpr (consume)
            sink->row(i, t, r);
          if (out.day)
            out.day[static_cast<size_t>(i) * pitch + dd].add(r, m.r);
        }
      }
    }
  });
  if (out.time)
    out.time->stat += std::chrono::duration<double, std::milli>(Clock::now() - t1).count();
}

// 一批候选共用一张工作平面。单候选可直接把秩写入出口。
template <class Exec>
inline void run_batch(Exec &ex, const Batch &B, const uint8_t *g, const Mode &m, const Span &s, const Labels &L, StatOut out, Workspace &w, uint16_t *scratch = nullptr) {
  out.check(B.C, s);
  if (!out.rx && (out.rows || out.day))
    out.rx = scratch;
  for (int c = 0; c < B.C; ++c) {
    evaluate(ex, B.x[c], g, m, s, L, out, w);
    if (c + 1 < B.C)
      out.day += static_cast<size_t>(L.hd.n) * out.stride(s);
  }
}

} // namespace factor::stat::cpu
