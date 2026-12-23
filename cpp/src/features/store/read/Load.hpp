#pragma once

#include "features/store/read/Catalog.hpp"
#include "features/store/read/Plan.hpp"
#include "features/store/read/Reader.hpp"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <optional>
#include <utility>
#include <vector>

namespace features::store {

// 库集 reader 组 (worker 线程按库清单开, 库集外 = 空清单): 拿到取消旗 (库判废时拉起);
// 清单没变 (目录 + 池轴) 且未判废的库复用, 判废的重开 (重算后新库已落地, 新请求即自愈)
struct LibReaders {
  Catalog libs;
  PerLib<std::optional<Reader>> at;
  PerLib<const Reader *> ptr{};

  void open(const Catalog &want, std::atomic<bool> *abort) {
    for (const LibId l : lib_ids()) {
      const Lib &w = want[l];
      if (!w.ready()) {
        at[l].reset();
        ptr[l] = nullptr;
        continue;
      }
      if (!at[l] || at[l]->stale() || libs[l].dir != w.dir || libs[l].axis.hash != w.axis.hash || libs[l].axis.size() != w.axis.size())
        at[l].emplace(w, abort);
      ptr[l] = &*at[l];
    }
    libs = want;
  }
  bool stale() const {
    return std::ranges::any_of(at.v, [](const std::optional<Reader> &r) { return r && r->stale(); });
  }
};

// IO 暂存 (按 io 池 tid): 每源 当日 + 承接日 选列张量 + 选列表 (稳态零分配)
struct IoSlot {
  struct Buf {
    Reader::DayColumns cur, prev;
    bool has_cur = false, has_prev = false;
  };
  std::vector<Buf> src; // [plan.srcs]
  std::vector<size_t> cols;

  // As: 各库 A 轴长 (ReadScope::sizes); max_cols: 单次读的值列上限 (分块读的平面传块宽)
  void prepare(const ReadPlan &plan, const PerLib<size_t> &As, size_t max_cols) {
    src.resize(plan.srcs.size());
    for (size_t i = 0; i < src.size(); ++i) {
      const Source &s = plan.srcs[i];
      const size_t n = std::min(s.cs.n(), max_cols) + s.cs.gated();
      const size_t SA = As[s.lib];
      if (s.cur)
        src[i].cur.preallocate(SA, s.level, n);
      if (s.carry)
        src[i].prev.preallocate(SA, s.level, n);
    }
    cols.reserve(max_cols + 1);
  }
};

// 源一天 (当日 + 承接日) 选列读进暂存; io = 本次读列 (值列子集 [+ 门控列]); 源库这天没落盘 (Day 位) = 无源
inline void load_src(const Readers &rd, const Source &s, const Day &d, const std::vector<size_t> &io, IoSlot::Buf &b) {
  const Reader &reader = rd.of(s.lib);
  const LibMask bit = lib_bit(s.lib);
  assert(!(d.has & bit) || d.date != 0);
  assert(!(d.has_prev & bit) || d.prev != 0);
  b.has_cur = s.cur && (d.has & bit);
  b.has_prev = s.carry && (d.has_prev & bit);
  if (b.has_cur)
    reader.load_day_columns(d.date, io, b.cur);
  if (b.has_prev)
    reader.load_day_columns(d.prev, io, b.prev);
}
// 读计划一天: 各源 (当日 + 承接日) 全部值列 [+ 门控列] 读进暂存
inline void load_day(const Readers &rd, const ReadPlan &plan, const Day &d, IoSlot &sl) {
  for (size_t si = 0; si < plan.srcs.size(); ++si)
    load_src(rd, plan.srcs[si], d, plan.srcs[si].cs.io, sl.src[si]);
}
// 暂存 dc 第 k 列第 r 行首格 (dc nullptr = 无源 → nullptr)
inline const FeatureFloat *col_row(const Reader::DayColumns *dc, size_t k, size_t r) {
  return dc ? dc->col(k) + r * dc->A : nullptr;
}
// 网格行 t → 源暂存 + 源行 r (nullptr = 无源)
inline const Reader::DayColumns *src_row(const Source &s, const IoSlot::Buf &b, size_t t, size_t &r) {
  const auto pos = s.position(t);
  r = pos.r;
  if (pos.prev)
    return b.has_prev ? &b.prev : nullptr;
  return b.has_cur ? &b.cur : nullptr;
}

// 平面列 c 第 t 行的源视图: 值行 v / 同层门控行 g (nullptr = 不门控) / A → 源库轴 ids (nullptr = 同轴) / 门控语义; v nullptr = 无源
struct RowView {
  const FeatureFloat *v = nullptr, *g = nullptr;
  const uint32_t *ids = nullptr;
  data::orders::ValidType vt = data::orders::kValidAll;
  // 格 a (A 轴) → 源格 x (+ 门控值, 不门控 = 1); 无源 / 资产不在该库轴 → false
  bool get(size_t a, FeatureFloat &x) const {
    if (!v)
      return false;
    const uint32_t i = ids ? ids[a] : static_cast<uint32_t>(a);
    if (i == kAbsent)
      return false;
    x = v[i];
    return true;
  }
  bool get(size_t a, FeatureFloat &x, float &gv) const {
    if (!get(a, x))
      return false;
    gv = g ? static_cast<float>(g[ids ? ids[a] : a]) : 1.f;
    return true;
  }
};
// 日源契约: row(si, k, r, prev) = 源 si 读列表第 k 列 (k = 值列数 即门控列) 源行 r (prev = 前一交易日) 的全轴行首, 无源 nullptr; ids(库) = A → 该库轴
// 盘上一日 = 该日各源已 load_day 的暂存 (回测块 / 实盘尾窗日)
struct DiskDay {
  const Readers &rd;
  const IoSlot &sl;
  const FeatureFloat *row(size_t si, size_t k, size_t r, bool prev) const {
    const IoSlot::Buf &b = sl.src[si];
    return (prev ? b.has_prev : b.has_cur) ? col_row(prev ? &b.prev : &b.cur, k, r) : nullptr;
  }
  const uint32_t *ids(LibId l) const { return rd.ids[l]; }
};
// 读计划的视图定址: 平面列 c → (源, 源内值列), 一次定; view = 网格行 t 经 as-of 落到源行 (−1 = 前一交易日末行) 取日源的值行 + 同层门控行 (as-of 唯一一处)
struct PlanAt {
  const ReadPlan &plan;
  std::vector<std::pair<uint32_t, uint32_t>> at;
  explicit PlanAt(const ReadPlan &p) : plan(p), at(p.n()) {
    for (size_t si = 0; si < p.srcs.size(); ++si)
      for (size_t k = 0; k < p.srcs[si].slot.size(); ++k)
        at[p.srcs[si].slot[k]] = {static_cast<uint32_t>(si), static_cast<uint32_t>(k)};
  }
  template <class D>
  RowView view(const D &day, size_t c, size_t t) const {
    const auto [si, k] = at[c];
    const Source &s = plan.srcs[si];
    const auto [r, prev] = s.position(t);
    RowView w{.v = day.row(si, k, r, prev), .ids = day.ids(s.lib), .vt = s.cs.vts[k]};
    if (w.v && s.cs.gated())
      w.g = day.row(si, s.cs.n(), r, prev);
    return w;
  }
  // 日源 day 上的视图函数 (c, t) → view (leaf_day / gate_day 收它; day 须活过它)
  template <class D>
  auto of(const D &day) const {
    return [this, &day](size_t c, size_t t) { return view(day, c, t); };
  }
};
// 盘上一日 (回测块 read_days ⇄ 实盘尾窗同一份): 读计划各源该日读进暂存 sl → fn(该日的视图函数); 读后库判废 (stale()) → 不调 fn, false
template <class Stale, class Fn>
bool disk_day(const Readers &rd, const PlanAt &pa, const Day &day, IoSlot &sl, Stale &&stale, Fn &&fn) {
  load_day(rd, pa.plan, day, sl);
  if (stale())
    return false;
  const DiskDay disk{rd, sl};
  fn(pa.of(disk));
  return true;
}

} // namespace features::store
