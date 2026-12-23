#include "beta/risk/Marks.hpp"

#include "lib/base/hash/Hash.hpp"
#include "lib/disk/Json.hpp"

#include <cassert>
#include <cmath>
#include <string_view>
#include <utility>

namespace beta::risk {

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkCond, tier, danger, drop, release)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkPool, pool, conds)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkModel, conds, pools)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkEvent, id, cond, d)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkList, end, fp, events)

namespace {

std::vector<std::string> cond_names() {
  std::vector<std::string> o;
  for (const CondDef &d : kConds)
    o.emplace_back(d.name);
  return o;
}
// 条件表的指纹: 各条件的名 / 关键词 / 标记日数 (变了 = 事件变)
uint64_t cond_fp() {
  uint64_t h = base::hash::kFnv;
  for (const CondDef &d : kConds) {
    for (const std::string_view s : {std::string_view(d.name), d.any, d.none})
      h = base::hash::fnv(base::hash::fnv(h, s), std::string_view("\0", 1));
    h = base::hash::fnv_u64(h, static_cast<uint64_t>(d.hold));
  }
  return h;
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

MarkModel mark_model(std::vector<MarkPool> pools) { return {.conds = cond_names(), .pools = std::move(pools)}; }

uint64_t list_fp(base::Ymd end, uint64_t source) { return base::hash::fnv_u64(base::hash::fnv_u64(base::hash::fnv_u64(base::hash::kFnv, static_cast<uint64_t>(end)), source), cond_fp()); }

MarkList mark_list(base::Ymd end, uint64_t fp, const Events &ev, base::Ymd since) {
  MarkList o{.end = end, .fp = fp};
  for (const Event &e : ev.events)
    if (e.d >= since)
      o.events.push_back({.id = e.id, .cond = e.cond, .d = e.d});
  return o;
}

void save_model(const MarkModel &m) { disk::write_json(disk::RunRiskModel, {}, m); }
bool load_model(MarkModel &m) {
  return disk::load_json(disk::RunRiskModel, m, [](const MarkModel &x) { return x.conds == cond_names() && !x.pools.empty(); });
}
void save_list(const MarkList &l) { disk::write_json(disk::RunRiskMarks, {}, l); }
bool load_list(MarkList &l) {
  return disk::load_json(disk::RunRiskMarks, l, [](const MarkList &x) { return std::ranges::all_of(x.events, [](const MarkEvent &e) { return e.cond < kCondCount; }); });
}

} // namespace beta::risk
