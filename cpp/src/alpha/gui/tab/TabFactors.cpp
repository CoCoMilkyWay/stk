// TabFactors — 内部件见 factors/Common.hpp
#include "alpha/gui/tab/TabFactors.hpp"
#include "alpha/engine/factors/model/Table.hpp"

#include "alpha/gui/tab/factors/Common.hpp"

namespace alpha::gui {

using namespace detail;

bool filter_field_ok(std::string_view field) { return filter_field(field) != nullptr; }

void sync_factors(app::FactorsService &service, FactorView &v, const TabFactorsState &ui, const FactorViewContext &ctx) {
  const rule::Holds &hl = ctx.ft->y.holds;
  const bool busy = service.busy();
  if (!(v.scope == ctx.dir)) {
    v.scope = ctx.dir;
    v.epoch = ~0ull;
    v.defaulted = false;
    v.anchor.clear();
    v.picked.clear();
    v.hold_idx = hl.n ? hl.at(rule::kHoldT1) : 0;
    assert(v.hold_idx >= 0 && "T+1 各层皆落");
  }
  if (service.rows_epoch.load(std::memory_order_acquire) != v.epoch) {
    std::lock_guard<std::mutex> lock(service.mutex);
    v.epoch = service.rows_epoch.load(std::memory_order_relaxed);
    v.rows = service.rows;
    v.dir = service.cur.scope.dir;
  }
  v.hold_idx = std::clamp(v.hold_idx, 0, std::max(0, hl.n - 1));
  if (!v.defaulted && !busy && v.dir == ctx.dir) {
    const rule::HoldId hold = v.hold(*ctx.ft);
    const FactorRow *first = nullptr, *top = nullptr;
    for (const FactorRow &r : v.rows) {
      if (!inspectable(r))
        continue;
      first = first ? first : &r;
      if (const HS *h = hold_of(r, hold); h && h->n >= 3 && (!top || h->ric.mean > hold_of(*top, hold)->ric.mean))
        top = &r;
    }
    if (const FactorRow *p = top ? top : first; p && v.anchor.empty())
      v.anchor = p->key;
    v.defaulted = true;
  }
  if (!busy) {
    const auto gone = [&](const std::string &k) { return !v.find(k); };
    std::erase_if(v.picked, gone);
    if (!v.anchor.empty() && gone(v.anchor))
      v.anchor = v.picked.empty() ? std::string{} : v.picked.back();
  }
  if (v.anchor.empty())
    v.picked.clear();
  else if (!contains(v.picked, v.anchor))
    v.picked = {v.anchor};
  build_order(v, ui, ctx);
}

namespace detail {

Batch batch_of(const FactorView &v, const FactorViewContext &ctx, bool busy) {
  const FeatureTable &ft = *ctx.ft;
  const std::vector<FactorRow> &rows = v.rows;
  Batch b;
  b.busy = busy;
  b.hold = v.hold(ft);
  b.can_eval = !busy && ctx.axis_ready && ft.y.holds.n > 0;
  b.broken = static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return !r.error.empty(); }));
  for (const std::string &k : v.picked)
    if (const FactorRow *r = v.find(k))
      b.picked_files.push_back(r->file);
  for (const Shown &s : v.order) { // 多权重因子可两段各一份: 按首次出现
    const std::string &f = rows[static_cast<size_t>(s.idx)].file;
    if (contains(b.picked_files, f) && !contains(b.pick_files, f))
      b.pick_files.push_back(f);
    if (!s.out && !contains(b.all_files, f))
      b.all_files.push_back(f);
  }
  for (size_t i = 0; i < rows.size(); ++i) // rows 同文件连续
    b.n_files += i == 0 || rows[i].file != rows[i - 1].file;
  const auto files_with = [&](const std::vector<std::string> &fs, bool (*pred)(const FactorRow &)) {
    std::vector<std::string> out;
    for (const std::string &f : fs)
      if (std::any_of(rows.begin(), rows.end(), [&](const FactorRow &r) { return r.file == f && pred(r); }))
        out.push_back(f);
    return out;
  };
  b.run_pick = files_with(b.pick_files, inspectable), b.run_all = files_with(b.all_files, inspectable);
  b.search_pick = files_with(b.pick_files, searchable), b.search_all = files_with(b.all_files, searchable);
  for (int li = 0; li < ft.y.holds.n; ++li) // 标签组序 (同 Hold (?) 卡片矩阵的本层行)
    b.holds_desc += (b.holds_desc.empty() ? "" : " ") + hold_name(ft.y.holds.k[li]);
  return b;
}

app::FactorsSpec jobs_of(const std::vector<std::string> &fs, bool search, int pts) {
  app::FactorsSpec s;
  for (const std::string &f : fs)
    s.jobs.push_back({.file = f, .pts = search ? pts : 0});
  return s;
}

} // namespace detail

std::optional<app::FactorsSpec> render_tab_factors(app::FactorsService &service, FactorView &v, int &backend, app::PortfolioState &pui, const FactorViewContext &ctx, TabFactorsState &ui) {
  std::optional<app::FactorsSpec> act;
  const Batch b = batch_of(v, ctx, service.busy());
  head(service, v, ui, backend, pui, ctx, b, act);
  ImGui::Separator();
  const Parsed ps = parse_expr(ui, *ctx.ft);
  editor(ui, v.rows, ctx, b, ps, act);
  table(v, ui, pui, ctx, b);
  popups(ui, ctx, b, ps, act);
  return act;
}

} // namespace alpha::gui
