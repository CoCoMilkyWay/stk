#include "features/engine/store/read/Load.hpp"
#include "features/engine/store/file/Lib.hpp"

namespace features::store {

void LibReaders::open(const Catalog &want, std::atomic<bool> *abort) {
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

bool LibReaders::stale() const {
  return std::ranges::any_of(at.v, [](const std::optional<Reader> &r) { return r && r->stale(); });
}

void IoSlot::prepare(const ReadPlan &plan, const PerLib<size_t> &As, size_t max_cols) {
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

void load_src(const Readers &rd, const Source &s, const Day &d, const std::vector<size_t> &io, IoSlot::Buf &b) {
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

void load_day(const Readers &rd, const ReadPlan &plan, const Day &d, IoSlot &sl) {
  for (size_t si = 0; si < plan.srcs.size(); ++si)
    load_src(rd, plan.srcs[si], d, plan.srcs[si].cs.io, sl.src[si]);
}

PlanAt::PlanAt(const ReadPlan &p) : plan(p), at(p.n()) {
  for (size_t si = 0; si < p.srcs.size(); ++si)
    for (size_t k = 0; k < p.srcs[si].slot.size(); ++k)
      at[p.srcs[si].slot[k]] = {static_cast<uint32_t>(si), static_cast<uint32_t>(k)};
}

} // namespace features::store
