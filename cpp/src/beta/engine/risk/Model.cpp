#include "beta/engine/risk/Model.hpp"

#include "lib/disk/Json.hpp"
#include "lib/disk/Mirror.hpp"

#include <algorithm>
#include <cassert>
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

Model::Limits Model::limits() const {
  Limits out;
  out.fill(-1);
  for (const MarkPool &p : pools)
    for (size_t c = 0; c < kCondCount; ++c)
      if (p.conds[c].tier >= 0)
        out[c] = std::max(out[c], p.conds[c].release);
  return out;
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
