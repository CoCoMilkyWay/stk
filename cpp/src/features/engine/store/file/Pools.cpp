#include "features/engine/store/file/Pools.hpp"
#include "features/engine/schema/Pool.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/thread/Epoch.hpp"

#include <algorithm>
#include <cassert>
#include <vector>

namespace features::store {

// ============================================================================
// 池表 (store/file/Pools.hpp 声明): [0] = all; 其余 = 子池表 (output/config/beta/pools.json), 每进程代首次用到时读
// ============================================================================
namespace {
struct PoolTable {
  std::vector<PoolDef> defs;
  uint64_t hash = base::hash::kFnv; // 各名连 '\0' 收尾接成链
  PoolTable() {
    const std::vector<pool::Spec> specs = pool::load_pools();
    assert(specs.size() + 1 <= kMaxPools && "子池表超出库号 / 库集位宽");
    const std::vector<std::string> cn = pool::aliases(specs);
    defs.push_back({kAllPoolName, "全市场", {}});
    for (size_t i = 0; i < specs.size(); ++i) {
      assert(pool::code(specs[i]) != kAllPoolName);
      defs.push_back({pool::code(specs[i]), cn[i], specs[i]});
    }
    for (const pool::Weight w : {pool::kWeightEq, pool::kWeightCap})
      assert(defs.size() > kAllAPool[w] && defs[kAllAPool[w]].spec == pool::all_a(w) && "子池表须以全A 等权 / 加权起头");
    for (const PoolDef &d : defs)
      hash = base::hash::fnv(hash, std::string_view(d.name.c_str(), d.name.size() + 1));
  }
};
const PoolTable &table() {
  static base::Epochal<PoolTable> t;
  return t.get();
}
const std::vector<PoolDef> &pools() { return table().defs; }
} // namespace

std::span<const PoolDef> feature_pools() { return pools(); }
bool has_pool(std::string_view name) {
  return std::ranges::any_of(pools(), [&](const PoolDef &p) { return p.name == name; });
}
std::string lib_name(LibId lib) { return pool_def(lib_pool(lib)).name + "." + tier_name(lib_tier(lib)); }
std::string lib_cn(LibId lib) { return pool_def(lib_pool(lib)).name_cn + "." + tier_name(lib_tier(lib)); }

const PoolDef &pool_def(PoolId pool) {
  assert(pool < pools().size() && "池下标越界");
  return pools()[pool];
}
const PoolDef &pool_def(std::string_view name) { return pools()[pool_id(name)]; }
PoolId pool_id(std::string_view name) {
  for (size_t i = 0; i < pools().size(); ++i)
    if (name == pools()[i].name)
      return static_cast<PoolId>(i);
  assert(false && "不是池名 (all / 子池表 output/config/beta/pools.json)");
  return kAllPool;
}

} // namespace features::store

namespace features {

size_t n_pools() { return store::pools().size(); }
uint64_t pool_hash() { return store::table().hash; }

} // namespace features
