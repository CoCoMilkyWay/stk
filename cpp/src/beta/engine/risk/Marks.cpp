#include "beta/engine/risk/Marks.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "beta/engine/risk/Fact.hpp"
#include "data/engine/asset/Notice.hpp"
#include "data/engine/fund/Axis.hpp"
#include "data/engine/fund/Store.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/disk/Json.hpp"

#include <algorithm>
#include <filesystem>
#include <ranges>
#include <tuple>
#include <utility>

namespace beta::risk {

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Event, id, cond, d, minute)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(MarkList, end, rules, source, events)

namespace {

uint64_t rules_fp(const Model::Limits &limits) {
  uint64_t h = base::hash::fnv_u64(base::hash::kFnv, kDedupDays);
  h = base::hash::fnv_u64(h, kJointHistory);
  for (const std::string_view s : {kMoveReply.any, kMoveReply.none})
    h = base::hash::sep(base::hash::fnv(h, s));
  for (const CondDef &d : kConds) {
    for (const std::string_view s : {std::string_view(d.name), d.any, d.none})
      h = base::hash::sep(base::hash::fnv(h, s));
    h = base::hash::fnv_of(base::hash::fnv_of(h, d.fact), d.hold);
    h = base::hash::fnv_of(h, d.gate);
  }
  return base::hash::fnv_of(h, limits);
}

// 盘上键不用进程内的构建代号。行情重建看清单, 续算看实际落盘日。
uint64_t inputs_fp(const Facts &facts, const features::pool::AllBar &bar) {
  const auto stamp = std::filesystem::last_write_time(disk::path(disk::LibManifest, features::store::lib_key(bar.lib.id)));
  uint64_t h = base::hash::fnv_of(bar.lib.axis.hash, stamp.time_since_epoch().count());
  const auto &axis = data::fund::asset_axis();
  h = base::hash::fnv_u64(h, axis.hash_at(axis.size()));
  h = base::hash::fnv_bytes(h, bar.dates.data(), bar.dates.size() * sizeof(base::Ymd));
  return source_fp(facts_fp(facts, h));
}

bool recent(const features::pool::AllBar &bar, const Facts &facts, const Model::Limits &limits, std::vector<Event> &out,
            const std::atomic<bool> &cancel, base::Progress &prog) {
  const size_t last = bar.dates.size() - 1;
  CondDates since{}, from{};
  size_t rows = 0;
  for (size_t c = 0; c < kCondCount; ++c) {
    if (limits[c] < 0)
      continue;
    const size_t n = std::min(last, static_cast<size_t>(limits[c]));
    since[c] = bar.dates[last - n];
    // 窗前的首篇仍能合并窗内公告, 先去重再截取
    from[c] = bar.dates[last - std::min(last, n + kDedupDays)];
    if (kConds[c].fact != Fact::Title)
      rows = std::max(rows, n + 1 + 2 * kFresh);
    if (kConds[c].gate != Gate::None)
      rows = std::max(rows, n + kDedupDays + kJointHistory + 2);
  }
  std::shared_ptr<const Tape> tp;
  if (rows) {
    auto strip = features::pool::strip_tail(bar, std::min(rows, bar.dates.size()), cancel, prog);
    if (!strip)
      return false;
    tp = tape(bar.lib, std::move(strip), cancel, prog);
    if (!tp)
      return false;
    fact_hits(facts, *tp, from, out);
  }
  if (!scan_hits(facts.trade, tp.get(), from, out, cancel, prog))
    return false;
  std::erase_if(out, [&](const Event &e) { return e.d < since[e.cond]; });
  return true;
}

bool refresh(MarkList &list, const Model::Limits &limits, uint64_t rules, const Facts &facts, const std::atomic<bool> &cancel, base::Progress &prog) {
  const features::pool::AllBar bar = features::pool::all_bar("风控标志的行情取自 all.bar 特征库");
  if (!bar.lack.empty())
    return true;
  const uint64_t source = inputs_fp(facts, bar);
  if (list.rules == rules && list.source == source && list.end == bar.dates.back())
    return true;
  if (!notices_lack(data::fund::Catalog{}).empty())
    return true;

  MarkList next{.end = bar.dates.back(), .rules = rules, .source = source};
  if (!recent(bar, facts, limits, next.events, cancel, prog) || cancel.load(std::memory_order_relaxed))
    return false;
  disk::write_json(disk::RunRiskMarks, {}, next);
  list = std::move(next);
  return true;
}

} // namespace

MarkList load_list() {
  MarkList list;
  disk::load_json(disk::RunRiskMarks, list, [](const MarkList &x) {
    return std::ranges::all_of(x.events, [](const Event &e) { return e.cond < kCondCount; });
  });
  return list;
}

std::shared_ptr<const Marks> marks(MarkList &list, std::shared_ptr<const Model> model, const Facts &facts, base::Ymd today, bool ready,
                                   const std::atomic<bool> &cancel, base::Progress &prog) {
  auto out = std::make_shared<Marks>();
  out->model = std::move(model);
  const Model::Limits limits = out->model->limits();
  if (std::ranges::max(limits) < 0 || facts.trade.empty())
    return out;
  const uint64_t rules = rules_fp(limits);
  if (ready && !refresh(list, limits, rules, facts, cancel, prog))
    return nullptr;
  if (list.rules != rules)
    return out;

  const size_t upto = base::upper(facts.trade, today);
  for (const MarkPool &p : out->model->pools)
    out->pools.try_emplace(p.pool);
  const Event *last = nullptr;
  for (const Event &e : std::views::reverse(list.events)) {
    if (e.d > today || (last && last->cond == e.cond && last->id == e.id))
      continue;
    last = &e; // 同股同条件只取最近一件, 各池共用日龄
    const size_t start = kConds[e.cond].gate == Gate::None ? base::upper(facts.trade, e.d) : data::asset::react_at(facts.trade, e.d, e.minute);
    const int elapsed = static_cast<int>(upto - start);
    for (const MarkPool &p : out->model->pools)
      if (const MarkCond &cal = p.conds[e.cond]; cal.tier >= 0 && elapsed <= cal.release)
        out->pools.at(p.pool)[e.id].on.push_back({.cond = e.cond, .d = e.d, .left = cal.release - elapsed, .cal = cal});
  }
  for (auto &[name, pool] : out->pools)
    for (auto &[id, mark] : pool)
      std::ranges::sort(mark.on, std::greater{}, [](const MarkOn &x) { return std::tuple(x.cal.tier, x.cal.danger, x.d, kConds[x.cond].gate != Gate::None); });
  return out;
}

const Mark *Marks::find(std::string_view pool, uint32_t id) const {
  auto p = pools.find(pool);
  if (p == pools.end())
    p = pools.find(features::store::kAllPoolName);
  if (p == pools.end())
    return nullptr;
  const auto it = p->second.find(id);
  return it == p->second.end() ? nullptr : &it->second;
}

} // namespace beta::risk
