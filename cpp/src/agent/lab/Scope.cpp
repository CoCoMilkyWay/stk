#include "agent/app/lab/Scope.hpp"
#include "agent/app/core/Text.hpp"

#include "alpha/factors/Table.hpp"
#include "features/store/Lib.hpp"
#include "lib/factor/eval/GpuRun.hpp"
#include "lib/factor/expr/Expr.hpp"
#include "lib/state/PoolOrder.hpp"
#include "lib/state/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <string_view>
#include <vector>

namespace agent::app {

static_assert(kEvalYears == alpha::factors::kEvalYears);

namespace fx = factor::expr;

namespace {

alpha::factors::FactorLevelId level_id(int level) {
  assert(level >= 0 && static_cast<size_t>(level) < alpha::factors::kFactorLevelCount);
  return static_cast<alpha::factors::FactorLevelId>(level);
}

} // namespace

// ============================================================================
// Opened: 作用域在该层开放的叶与算子
// ============================================================================
Src src_of(const alpha::factors::FeatureCol &c) { return c.tier == features::TierId::Lob ? Src::Lob : Src::Bar; }

Opened Opened::of(const alpha::factors::FeatureTable &ft, const Scope &sc, bool has_lob) {
  Opened o{.lob_open = sc.lob, .has_lob = has_lob};
  const Open &pick = sc.leaves_of(alpha::factors::factor_level(ft.lv).name);
  o.leaves.assign(ft.x.leaves.size(), 0);
  for (size_t i = 0; i < ft.x.leaves.size(); ++i) {
    const alpha::factors::FeatureCol &l = ft.x.leaves[i];
    if (l.allowed && sc.has(src_of(l)) && (src_of(l) != Src::Lob || has_lob) && pick.has(l.code))
      o.leaves[i] = 1;
  }
  o.ops.assign(std::size(fx::kOps), 0);
  for (size_t i = 0; i < std::size(fx::kOps); ++i)
    o.ops[i] = sc.ops.has(fx::kOps[i].name) && !fx::layer_ok(fx::kOps[i], ft.seg); // 本层退化的算子不开放
  return o;
}

bool Opened::has(const alpha::factors::FeatureTable &ft, const fx::Node &n) const {
  if (n.target)
    return true;
  return n.op >= 0 ? ops[static_cast<size_t>(n.op)] != 0 : leaves[ft.x.index.at(n.feature)] != 0;
}

bool Opened::all_open(const alpha::factors::FeatureTable &ft, const fx::Expr &e) const {
  return std::ranges::all_of(e.nodes, [&](const fx::Node &n) { return has(ft, n); });
}

std::string Opened::closed_err(const alpha::factors::FeatureTable &ft, const fx::Expr &e) const {
  std::vector<std::string_view> seen;
  std::string ls, os;
  for (const fx::Node &x : e.nodes) {
    if (has(ft, x))
      continue;
    const std::string_view name = x.op >= 0 ? std::string_view(fx::kOps[x.op].name) : std::string_view(x.feature);
    if (std::ranges::contains(seen, name))
      continue;
    seen.push_back(name);
    if (x.op >= 0) {
      os += (os.empty() ? "" : ", ") + std::string(name);
    } else {
      const Src s = src_of(*ft.x.find(name));
      const char *why = s != Src::Lob ? "" : !has_lob ? " (lob 特征库在本层未建或无落盘)"
                                         : !lob_open  ? " (lob 来源未开放)"
                                                      : "";
      ls += (ls.empty() ? "" : ", ") + std::string(name) + why;
    }
  }
  if (ls.empty() && os.empty())
    return {};
  return "用了本会话未开放的" + (ls.empty() ? "" : " 叶: " + ls + ";") + (os.empty() ? "" : " 算子: " + os + ";") + " 只能用系统提示特征表与算子表里列的";
}

// ============================================================================
// 层与持有期的成文
// ============================================================================
std::string hold_cell(rule::HoldId h, int seg) {
  switch (hold_kind(h)) {
  case rule::HoldKind::Close:
    return "close (至当日收盘)";
  case rule::HoldKind::Open:
    return hold_name(h) + " (至次日开盘)";
  default:
    return hold_name(h) + " (" + std::to_string(hold_on(h, factor::geo_of(seg)).h) + " 行)";
  }
}

std::string hold_where(rule::HoldId h, int seg) {
  const int r = hold_on(h, factor::geo_of(seg)).h;
  switch (hold_kind(h)) {
  case rule::HoldKind::Close:
    return "close (当日收盘撮合平)";
  case rule::HoldKind::Open:
    return hold_name(h) + " (" + std::to_string(hold_n(h)) + " 日后开盘撮合平)";
  case rule::HoldKind::Same:
    return hold_name(h) + " (" + std::to_string(r) + " 行, " + std::to_string(hold_n(h)) + " 日后同一行平)";
  case rule::HoldKind::Min:
    break;
  }
  return hold_name(h) + " (" + std::to_string(r) + " 行后同价点平)";
}

std::string rows_of(const std::string &level, int seg, int open) {
  return level + " 层, " + (seg == 1 ? std::string("每天 1 行 (收盘)") : "竞价 " + std::to_string(open) + " + 连续 " + std::to_string(seg - open));
}

// ============================================================================
// 作用域目录 catalog
// ============================================================================
namespace catalog {

std::vector<Choice> pools() {
  std::vector<Choice> out;
  const std::vector<features::PoolId> &po = state::pool_order();
  for (size_t i = 0; i < po.size(); ++i)
    out.push_back({static_cast<int>(i), features::store::pool_def(po[i]).name});
  return out;
}
std::vector<PoolRow> pool_rows(int level) {
  std::vector<PoolRow> out;
  const std::vector<features::PoolId> &po = state::pool_order();
  for (size_t i = 0; i < po.size(); ++i) {
    const features::store::PoolDef &d = features::store::pool_def(po[i]);
    PoolRow r{.key = static_cast<int>(i), .name = d.name, .name_cn = d.name_cn};
    for (const Src s : kVals<Src>)
      r.built[s] = features::store::load_lib(features::lib_id(po[i], s == Src::Lob ? features::TierId::Lob : features::TierId::Bar)).ready();
    const alpha::factors::FactorDir fd = alpha::factors::factor_dir_of(d.name, level_id(level));
    r.factors = disk::list(fd.weight, fd.key).size();
    out.push_back(std::move(r));
  }
  return out;
}
bool pool_movable(int at) { return at >= features::store::kPinnedPools; }
void move_pool(state::SharedData &data, int from, int to) { state::move_pool(data, {from, to}); }
std::string pool_cn(const std::string &pool) { return features::store::pool_def(pool).name_cn; }
std::vector<Choice> levels() {
  std::vector<Choice> out;
  for (const alpha::factors::FactorLevel &l : alpha::factors::kFactorLevels)
    if (!l.live) // live 档无因子基 (组合权重的提频评), 不挖
      out.push_back({l.id, l.name});
  return out;
}
std::shared_ptr<const alpha::factors::FeatureTable> table(const state::SharedData &data, int level) { return alpha::factors::table_of(data.feature, level_id(level)); }
std::vector<Choice> holds(const state::SharedData &data, int level) {
  std::vector<Choice> out;
  const rule::Holds hl = table(data, level)->y.holds;
  for (int i = 0; i < hl.n; ++i)
    out.push_back({hl.k[i], hold_name(hl.k[i])});
  return out;
}
std::string hold_desc(rule::HoldId hold, int level) { return alpha::factors::hold_desc(hold, level_id(level)); }
void fit(const state::SharedData &data, Scope &sc) {
  if (const std::vector<Choice> ps = pools(); !std::ranges::contains(ps, sc.pool, &Choice::name))
    sc.pool = ps.front().name;
  if (const std::vector<Choice> ls = levels(); !std::ranges::contains(ls, sc.level, &Choice::key))
    sc.level = ls.front().key;
  if (const std::vector<Choice> hs = holds(data, sc.level); !hs.empty() && !std::ranges::contains(hs, static_cast<int>(sc.hold), &Choice::key))
    sc.hold = static_cast<rule::HoldId>(hs.front().key);
}
bool gpu() { return factor::eval::gpu::available(); }

bool ready(const state::SharedData &data, const Scope &sc, bool gpu) {
  alpha::factors::FactorScope probe;
  return alpha::factors::make_factor_scope(!data.asset.items.empty(), data.cfg.cost, table(data, sc.level), sc.pool, sc.years, gpu, probe);
}
std::string hold_miss(const state::SharedData &data, const Scope &sc) {
  const std::vector<Choice> hs = holds(data, sc.level);
  if (hs.empty())
    return "该层无可搜持有期 (标签未建)";
  if (std::ranges::contains(hs, static_cast<int>(sc.hold), &Choice::key))
    return {};
  return "持有期 " + hold_name(sc.hold) + " 在该层不可搜 (可选 " + text::join(hs, " / ", &Choice::name) + ")";
}
std::string open_miss(const state::SharedData &data, const Scope &sc) {
  const std::shared_ptr<const alpha::factors::FeatureTable> ft = table(data, sc.level);
  const Opened o = Opened::of(*ft, sc, false);
  const size_t grid = alpha::factors::factor_level(ft->lv).level;
  bool own = false;
  for (size_t i = 0; i < o.leaves.size(); ++i)
    own = own || (o.leaves[i] && ft->x.leaves[i].level == grid);
  if (!own)
    return "作用域 " + label(sc) + " 没有开放的本层特征叶 (因子层 = 所用特征的最细层; 在 Mine 页的特征页勾, 或换层)";
  if (!std::ranges::contains(o.ops, 1))
    return "作用域 " + label(sc) + " 没有开放的算子 (在 Mine 页的算子页勾)";
  return {};
}
std::string label(const Scope &sc) {
  return sc.pool + " / " + alpha::factors::factor_level(level_id(sc.level)).name + " / " + hold_name(sc.hold);
}
disk::Key key(const Scope &sc, bool test) {
  return {.pool = sc.pool, .level = alpha::factors::factor_level(level_id(sc.level)).name, .hold = std::string(hold_token(sc.hold)), .test = test};
}

} // namespace catalog

} // namespace agent::app
