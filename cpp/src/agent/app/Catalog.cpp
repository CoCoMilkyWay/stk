#include "agent/app/Catalog.hpp"
#include "agent/core/Text.hpp"

#include "alpha/factors/Table.hpp"
#include "features/store/Lib.hpp"
#include "lib/factor/eval/GpuRun.hpp"
#include "lib/state/PoolOrder.hpp"
#include "lib/state/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <vector>

namespace agent::app {

namespace {

alpha::factors::FactorLevelId level_id(int level) {
  assert(level >= 0 && static_cast<size_t>(level) < alpha::factors::kFactorLevelCount);
  return static_cast<alpha::factors::FactorLevelId>(level);
}

} // namespace

Ground ground_of(const state::SharedData &data) { return {.asset = &data.asset, .feature = &data.feature, .fee = data.cfg.fee, .cost = data.cfg.cost}; }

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
    return "作用域 " + sc.label() + " 没有开放的本层特征叶 (因子层 = 所用特征的最细层; 在 Mine 页的特征页勾, 或换层)";
  if (!std::ranges::contains(o.ops, 1))
    return "作用域 " + sc.label() + " 没有开放的算子 (在 Mine 页的算子页勾)";
  return {};
}

} // namespace catalog

} // namespace agent::app
