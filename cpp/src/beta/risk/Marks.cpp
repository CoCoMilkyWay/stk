#include "beta/risk/Marks.hpp"

#include "lib/disk/Json.hpp"

#include <cassert>
#include <utility>

namespace beta::risk {

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkCond, tier, danger, drop, release)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkPool, pool, conds)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkEvent, id, cond, d)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkBook, conds, pools, events)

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

MarkBook mark_book(std::vector<MarkPool> pools, const Events &ev, base::Ymd since) {
  MarkBook o{.conds = cond_names(), .pools = std::move(pools)};
  for (const Event &e : ev.events)
    if (e.d >= since)
      o.events.push_back({.id = e.id, .cond = e.cond, .d = e.d});
  return o;
}

void save_marks(const MarkBook &b) { disk::write_json(disk::RunRiskMarks, {}, b); }

bool load_marks(MarkBook &b) {
  return disk::load_json(disk::RunRiskMarks, b, [](const MarkBook &x) { return x.conds == cond_names() && !x.pools.empty(); });
}

} // namespace beta::risk
