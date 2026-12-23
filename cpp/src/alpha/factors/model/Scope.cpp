#include "alpha/factors/model/Scope.hpp"
#include "alpha/factors/model/Table.hpp"
#include "features/store/file/Lib.hpp"
#include <algorithm>
#include <cassert>
#include <map>
#include <mutex>
#include <utility>

namespace alpha::factors {

disk::Key FactorDir::of(std::string_view name) const {
  disk::Key k = key;
  [[maybe_unused]] const bool ok = disk::parse(file, name, k);
  assert(ok && "因子文件名不合布局 (<名>.json)");
  return k;
}

std::vector<disk::Key> FactorDir::weights_of(std::string_view name) const {
  disk::Key k = of(name);
  bool pooled = false; // 基的路径含池段
  for (disk::Node n = file; n != disk::Root; n = disk::def(n).parent)
    pooled = pooled || disk::def(n).seg == disk::Seg::Pool;
  if (!pooled) // 基各池共享: 权重的池段逐池展开
    k.pool.clear();
  return disk::list(weight, k);
}

std::string FactorDir::dir() const { return disk::path(disk::def(file).parent, key).string() + " | " + disk::path(disk::def(weight).parent, key).string(); }

std::vector<std::string> FactorDir::files() const {
  std::vector<std::string> out;
  for (const disk::Key &k : disk::list(file, key))
    out.push_back(disk::name(file, k));
  return out;
}

FactorDir factor_dir_of(const std::string &pool, FactorLevelId lv) { return {.key = {.pool = pool, .level = factor_level(lv).name}}; }

bool make_factor_scope(bool axis_ready, const rule::CostSpec &cost, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorScope &sc,
                       features::store::Catalog *shared) {
  assert(ft && years >= 0);
  const FactorLevelId lv = ft->lv;
  sc = FactorScope{};
  sc.lv = lv;
  sc.pool = pool;
  sc.dir = factor_dir_of(pool, lv);
  sc.ft = std::move(ft);
  sc.years = years;
  sc.cost = cost;
  sc.gpu = gpu;
  if (!axis_ready)
    return false; // 资产轴未就绪 (数据库未扫), 读不了特征库
  const auto id = features::store::pool_id(pool);
  features::LibMask mask = 0;
  for (auto tier : features::kTierIds) {
    const auto l = features::lib_id(id, tier);
    (shared ? *shared : sc.libs).load(l);
    mask |= features::lib_bit(l);
  }
  if (shared)
    sc.libs = shared->select(mask);
  return sc.libs[label_lib(id)].ready();
}

namespace {
std::mutex g_caps_mu;
std::map<std::pair<std::string, FactorLevelId>, int> g_caps;
} // namespace

void cap_years(const std::string &pool, FactorLevelId lv, int years) {
  assert(years >= 1);
  std::lock_guard<std::mutex> lock(g_caps_mu);
  const auto [it, fresh] = g_caps.try_emplace({pool, lv}, years);
  if (!fresh)
    it->second = std::min(it->second, years);
}

int year_cap(const std::string &pool, FactorLevelId lv) {
  std::lock_guard<std::mutex> lock(g_caps_mu);
  const auto it = g_caps.find({pool, lv});
  return it == g_caps.end() ? 0 : it->second;
}

} // namespace alpha::factors
