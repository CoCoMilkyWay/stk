#include "beta/risk/Model.hpp"

#include "lib/disk/Json.hpp"
#include "lib/disk/Mirror.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <utility>

namespace beta::risk {

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkCond, tier, danger, drop, release)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkPool, pool, conds)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Model::Sample, first, last, docs, events)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Model, conds, pools, sample)

namespace {

std::vector<std::string> cond_names() {
  std::vector<std::string> o;
  for (const CondDef &d : kConds)
    o.emplace_back(d.name);
  return o;
}

} // namespace

MarkPool mark_pool(std::string pool, const Study &st) {
  MarkPool o{.pool = std::move(pool), .conds = std::vector<MarkCond>(kCondCount)};
  for (size_t c = 0; c < kCondCount; ++c) {
    const CondStat &cs = st.conds[c];
    if (cs.market < kMinEvents || cs.strength < kMidStrength)
      continue;
    assert(cs.release >= 0 && std::isfinite(cs.drop));
    o.conds[c] = {.tier = cs.strength, .danger = cs.severe, .drop = cs.drop, .release = cs.release >= kH ? kMaxDays : kTerms[static_cast<size_t>(cs.release)].n};
  }
  return o;
}

Model model(std::vector<MarkPool> pools, Model::Sample sample) {
  assert(!pools.empty());
  return {.conds = cond_names(), .pools = std::move(pools), .sample = sample};
}

void save(const Model &m) { disk::write_json(disk::RiskModel, {}, m); }

std::optional<Model> load() {
  Model m;
  const bool ok = disk::load_json(disk::RiskModel, m, [](const Model &x) {
    return x.conds == cond_names() && !x.pools.empty() && std::ranges::all_of(x.pools, [](const MarkPool &p) { return p.conds.size() == kCondCount; });
  });
  return ok ? std::optional<Model>(std::move(m)) : std::nullopt;
}

namespace {
disk::Mirror<Model> &mirror() {
  static disk::Mirror<Model> cache(disk::RiskModel, load);
  return cache;
}
} // namespace

std::shared_ptr<const Model> cur() { return mirror().get(); }
uint64_t cur_gen() { return mirror().generation(); }

} // namespace beta::risk
