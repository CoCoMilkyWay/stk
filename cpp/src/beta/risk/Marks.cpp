#include "beta/risk/Marks.hpp"

#include "lib/base/hash/Hash.hpp"
#include "lib/disk/Json.hpp"

#include <algorithm>
#include <string_view>

namespace beta::risk {

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkEvent, id, cond, d)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkList, end, fp, events)

namespace {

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

// 条件 c 在模型里有池挂
bool hung(const Model &m, size_t c) {
  return std::ranges::any_of(m.pools, [&](const MarkPool &p) { return p.conds[c].tier >= 0; });
}

} // namespace

int horizon(const Model &m) {
  int h = 0;
  for (const MarkPool &p : m.pools)
    for (const MarkCond &c : p.conds)
      if (c.tier >= 0)
        h = std::max(h, c.release);
  return h;
}

uint64_t list_fp(base::Ymd end, uint64_t source, const Model &m) {
  uint64_t h = base::hash::fnv_u64(base::hash::fnv_u64(base::hash::fnv_u64(base::hash::kFnv, static_cast<uint64_t>(end)), source), cond_fp());
  for (const MarkPool &p : m.pools)
    for (const MarkCond &c : p.conds)
      h = base::hash::fnv_u64(h, c.tier >= 0 ? static_cast<uint64_t>(c.release) + 1 : 0);
  return h;
}

MarkList mark_list(base::Ymd end, uint64_t fp, const Events &ev, base::Ymd since, const Model &m) {
  MarkList o{.end = end, .fp = fp};
  for (size_t c = 0; c < kCondCount; ++c)
    if (hung(m, c))
      for (uint32_t i = ev.lo[c]; i < ev.lo[c + 1]; ++i)
        if (const Event &e = ev.events[i]; e.d >= since)
          o.events.push_back({.id = e.id, .cond = e.cond, .d = e.d});
  return o;
}

void save_list(const MarkList &l) { disk::write_json(disk::RunRiskMarks, {}, l); }
bool load_list(MarkList &l) {
  return disk::load_json(disk::RunRiskMarks, l, [](const MarkList &x) { return std::ranges::all_of(x.events, [](const MarkEvent &e) { return e.cond < kCondCount; }); });
}

} // namespace beta::risk
