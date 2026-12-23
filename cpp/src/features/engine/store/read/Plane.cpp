#include "features/engine/store/read/Plane.hpp"
#include "lib/base/log/Profiler.hpp"
#include <algorithm>
#include <bit>

namespace features::store {

namespace {
// 一格原值 → 折叠哨兵 (g = 同层门控同一格, nullptr = 不门控)
inline FeatureFloat fold_cell(FeatureFloat raw, const FeatureFloat *g, data::orders::ValidType vt) {
  if (g && !metacol::valid(static_cast<float>(*g), vt))
    return std::bit_cast<FeatureFloat>(metacol::kInvalidBits);
  return metacol::nan(raw) ? std::bit_cast<FeatureFloat>(metacol::kNaNBits) : raw;
}
// 源行的第 x 格 (源库轴下标; kAbsent = 资产不在该库轴 → 无源) → 折叠哨兵
inline FeatureFloat fold_at(const FeatureFloat *src, const FeatureFloat *g, uint32_t x, data::orders::ValidType vt) {
  return x == kAbsent ? std::bit_cast<FeatureFloat>(metacol::kInvalidBits) : fold_cell(src[x], g ? g + x : nullptr, vt);
}
// 折叠核 (三平面同一份, 只差目的步长): 源一行 → 平面 [a0, a1) 格 dst[a · stride] (平面 a ← 源 ids[a], nullptr = 同轴).
// val nullptr = 无源 (整段哨兵); g = 同行门控 (nullptr = 不门控)
inline void fold_span(const FeatureFloat *val, const FeatureFloat *g, data::orders::ValidType vt, const uint32_t *ids,
                      size_t a0, size_t a1, FeatureFloat *dst, size_t stride) {
  if (!val) {
    for (size_t a = a0; a < a1; ++a)
      dst[a * stride] = std::bit_cast<FeatureFloat>(metacol::kInvalidBits);
    return;
  }
  for (size_t a = a0; a < a1; ++a)
    dst[a * stride] = fold_at(val, g, ids ? ids[a] : static_cast<uint32_t>(a), vt);
}
} // namespace

void TsPlane::prepare(size_t A_, size_t level_, size_t segs_, size_t n_cols_) {
  TRACE_N("TsPlanePrepare");
  assert(A_ > 0 && segs_ > 0 && n_cols_ > 0);
  A = A_;
  level = level_;
  R = seg_rows(level_);
  segs = segs_;
  n_cols = n_cols_;
  data.resize(n_cols * A * segs * R);
}

void TsPlane::load_seg(const Readers &rd, const ReadPlan &plan, const SegPlan &sp, size_t seg, size_t j, IoSlot &sl) {
  assert(j < segs && plan.n() == n_cols && plan.level == level && sp.days == seg_days(level));
  const size_t rpd = level_valid_rows(level), stride = asset_stride();
  for (size_t d = 0; d < sp.days; ++d) {
    const Day day = sp.day(seg * sp.days + d);
    for (size_t si = 0; si < plan.srcs.size(); ++si) {
      const Source &s = plan.srcs[si];
      IoSlot::Buf &b = sl.src[si];
      {
        TRACE_N("LoadDay");
        load_src(rd, s, day, s.cs.io, b);
      }
      TRACE_N("TransposeDay");
      const size_t nv = s.cs.n();
      const uint32_t *ids = rd.ids[s.lib];
      for (size_t k = 0; k < nv; ++k) {
        FeatureFloat *base = data.data() + (s.slot[k] * A * segs + j) * R + d * rpd; // + a * stride + t
        for (size_t a0 = 0; a0 < A; a0 += kTransposeBlock) {
          const size_t a1 = std::min(a0 + kTransposeBlock, A);
          for (size_t t = 0; t < rpd; ++t) {
            size_t r = 0;
            const Reader::DayColumns *dc = src_row(s, b, t, r);
            fold_span(col_row(dc, k, r), s.cs.gated() ? col_row(dc, nv, r) : nullptr, s.cs.vts[k], ids, a0, a1, base + t, stride);
          }
        }
      }
    }
  }
}

void TsPlane::clear() {
  // 必须 move 赋空容器: `= {}` 走 initializer_list 重载, 只清元素不还内存
  data = std::vector<FeatureFloat>{};
  A = level = R = segs = n_cols = 0;
}

void CsPlane::prepare(size_t A_, size_t level_, size_t segs_, size_t S_, size_t n_cols_) {
  TRACE_N("CsPlanePrepare");
  assert(A_ > 0 && segs_ > 0 && S_ > 0 && n_cols_ > 0);
  A = A_;
  level = level_;
  R = seg_rows(level_);
  segs = segs_;
  S = S_;
  n_cols = n_cols_;
  slice_t.assign(segs * S, R);
  data.resize(segs * S * n_cols * A);
}

void CsPlane::load_batch(base::exec::ForkJoin &io, std::vector<IoSlot> &slots, const Readers &rd, const ReadPlan &plan,
                         const SegPlan &sp, size_t s0, size_t bs, const std::atomic<bool> &cancel) {
  TRACE_N("CsPlaneLoad");
  assert(bs <= segs && s0 + bs <= sp.size() && plan.n() == n_cols && plan.level == level && sp.days == seg_days(level));
  assert(slots.size() >= static_cast<size_t>(io.threads()));
  struct Blk {
    size_t si, k0, k1;
  };
  std::vector<Blk> blks;
  for (size_t si = 0; si < plan.srcs.size(); ++si)
    for (size_t k0 = 0; k0 < plan.srcs[si].cs.n(); k0 += kBlockCols)
      blks.push_back({si, k0, std::min(k0 + kBlockCols, plan.srcs[si].cs.n())});
  const auto invalid = std::bit_cast<FeatureFloat>(metacol::kInvalidBits);
  const size_t rpd = level_valid_rows(level), n_blk = blks.size();
  io.tasks(static_cast<int>(bs * n_blk), [&](int task, int tid) {
    if (cancel.load(std::memory_order_relaxed))
      return;
    const size_t j = static_cast<size_t>(task) / n_blk;
    const Blk &bk = blks[static_cast<size_t>(task) % n_blk];
    const Source &src = plan.srcs[bk.si];
    const size_t *st = slice_t.data() + j * S;
    for (size_t s = 0; s < S; ++s)
      if (st[s] >= R)
        for (size_t k = bk.k0; k < bk.k1; ++k)
          std::fill_n(data.data() + ((j * S + s) * n_cols + src.slot[k]) * A, A, invalid);
    IoSlot &sl = slots[tid];
    IoSlot::Buf &b = sl.src[bk.si];
    sl.cols.assign(src.cs.io.begin() + bk.k0, src.cs.io.begin() + bk.k1);
    if (src.cs.gated())
      sl.cols.push_back(src.cs.gate());
    for (size_t d = 0; d < sp.days; ++d) {
      if (std::none_of(st, st + S, [&](size_t t) { return t < R && t / rpd == d; }))
        continue;
      load_src(rd, src, sp.day((s0 + j) * sp.days + d), sl.cols, b);
      for (size_t s = 0; s < S; ++s) {
        if (st[s] >= R || st[s] / rpd != d)
          continue;
        size_t r = 0;
        const Reader::DayColumns *dc = src_row(src, b, st[s] % rpd, r);
        const FeatureFloat *g = src.cs.gated() ? col_row(dc, bk.k1 - bk.k0, r) : nullptr;
        for (size_t k = bk.k0; k < bk.k1; ++k)
          fold_span(col_row(dc, k - bk.k0, r), g, src.cs.vts[k], rd.ids[src.lib], 0, A,
                    data.data() + ((j * S + s) * n_cols + src.slot[k]) * A, 1);
      }
    }
  });
}

void CsPlane::clear() {
  slice_t = std::vector<size_t>{};
  data = std::vector<FeatureFloat>{};
  A = level = R = segs = S = n_cols = 0;
}

void RowPlane::prepare(size_t A_, const ReadPlan &plan, size_t segs_) {
  TRACE_N("RowPlanePrepare");
  assert(A_ > 0 && segs_ > 0 && plan.n() > 0);
  A = A_;
  segs = segs_;
  n_cols = plan.n();
  rows.resize(n_cols);
  off.resize(n_cols);
  size_t n = 0;
  for (size_t c = 0; c < n_cols; ++c) {
    rows[c] = level_valid_rows(plan.cols[c].level);
    off[c] = n;
    n += A * segs * rows[c];
  }
  data.resize(n);
  open.resize(n_cols * A * segs);
}

void RowPlane::load_seg(const Readers &rd, const ReadPlan &plan, const SegPlan &sp, size_t seg, size_t j, IoSlot &sl) {
  assert(j < segs && plan.n() == n_cols && sp.days == 1 && sl.src.size() == plan.srcs.size());
  const Day day = sp.day(seg);
  for (size_t si = 0; si < plan.srcs.size(); ++si) {
    const Source &s = plan.srcs[si];
    assert(!s.at.empty() && "RowPlane 只收尾部行源 (Rows::Tail)");
    IoSlot::Buf &b = sl.src[si];
    {
      TRACE_N("LoadDay");
      load_src(rd, s, day, s.cs.io, b);
    }
    const size_t nv = s.cs.n(), R = level_valid_rows(s.level);
    const uint32_t *ids = rd.ids[s.lib];
    const Reader::DayColumns *cur = b.has_cur ? &b.cur : nullptr, *prev = b.has_prev ? &b.prev : nullptr;
    for (size_t k = 0; k < nv; ++k) {
      const size_t c = s.slot[k];
      const data::orders::ValidType vt = s.cs.vts[k];
      FeatureFloat *base = data.data() + off[c] + j * R; // + (a * segs) * R + r
      for (size_t r = 0; r < R; ++r)
        fold_span(col_row(cur, k, r), s.cs.gated() ? col_row(cur, nv, r) : nullptr, vt, ids, 0, A, base + r, segs * R);
      fold_span(col_row(prev, k, R - 1), s.cs.gated() ? col_row(prev, nv, R - 1) : nullptr, vt, ids, 0, A,
                open.data() + c * A * segs + j, segs);
    }
  }
}

void RowPlane::clear() {
  rows = off = std::vector<size_t>{};
  data = open = std::vector<FeatureFloat>{};
  A = segs = n_cols = 0;
}

} // namespace features::store
