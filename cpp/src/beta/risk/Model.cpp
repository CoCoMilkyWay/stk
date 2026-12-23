#include "beta/risk/Model.hpp"

#include "lib/disk/Json.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <filesystem>
#include <mutex>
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

// 盘上件的进程内镜像: 件的有无 / 写时刻变了才重读 (读不成 = 空, 同一份件不反复解析), 每变一次代号 +1
struct Disk {
  std::mutex mu;
  bool present = false;
  std::filesystem::file_time_type at{};
  std::shared_ptr<const Model> cur;
  uint64_t gen = 0;
};
Disk &disk_state() {
  static Disk d;
  return d;
}
// 持 mu 调
void refresh(Disk &d) {
  const bool present = disk::exists(disk::RiskModel);
  const std::filesystem::file_time_type t = present ? std::filesystem::last_write_time(disk::path(disk::RiskModel)) : std::filesystem::file_time_type{};
  if (d.gen > 0 && present == d.present && t == d.at)
    return;
  std::optional<Model> m = present ? load() : std::nullopt;
  d.cur = m ? std::make_shared<const Model>(std::move(*m)) : nullptr;
  d.present = present && disk::exists(disk::RiskModel), d.at = d.present ? t : std::filesystem::file_time_type{}, ++d.gen; // 读不回已删 = 无件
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

std::shared_ptr<const Model> cur() {
  Disk &d = disk_state();
  std::lock_guard<std::mutex> lock(d.mu);
  refresh(d);
  return d.cur;
}

uint64_t cur_gen() {
  Disk &d = disk_state();
  std::lock_guard<std::mutex> lock(d.mu);
  refresh(d);
  return d.gen;
}

} // namespace beta::risk
