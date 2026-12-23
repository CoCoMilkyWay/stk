#include "features/engine/store/file/Lib.hpp"
#include "features/engine/schema/Levels.hpp"
#include "features/engine/schema/Schema.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/thread/Epoch.hpp"
#include "lib/disk/Json.hpp"

#include <algorithm>
#include <cassert>
#include <map>

namespace features::store {

// ============================================================================
// 池表 (store/file/Lib.hpp 声明): [0] = all; 其余 = 子池表 (output/config/beta/pools.json), 每进程代首次用到时读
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

// ============================================================================
// 特征库清单: <库>/lib.json = {"tier", "dates": [YYYYMMDD...], "codes": ["CODE.EX"...], "outside": [...] (非空才有),
//   "levels": {层名: {"fingerprint", "cols": [列名...]}} (本档各层的字段表: 列下标 = 日文件列序; 只给库外读者 (py/), 读端不读)}
// ============================================================================
disk::Key lib_key(LibId id) { return {.pool = pool_def(lib_pool(id)).name, .tier = std::string(tier_name(lib_tier(id)))}; }

std::string lib_dir(LibId id) { return disk::path(disk::Lib, lib_key(id)).string(); }

disk::Key lib_day_key(LibId id, base::Ymd d, size_t level) {
  disk::Key k = lib_key(id);
  k.lvl = level_name(level);
  k.date = d;
  return k;
}

std::string lib_day_file(LibId id, base::Ymd d, size_t level) { return disk::path(disk::LibDayFile, lib_day_key(id, d, level)).string(); }

std::string lib_snap_file(LibId id) { return disk::path(disk::LibSnapshot, lib_key(id)).string(); }

namespace {

// 库清单 lib.json (读写同一份清单): 档 / 日期轴 / A 轴代码 / 轴外代码 (全局 id 升序) + 各层列名与字段表指纹 (给库外读者 py/, 读端不看)
struct LevelDoc {
  uint64_t fingerprint = 0;
  std::vector<std::string> cols;
};
struct Manifest {
  std::string tier;
  std::vector<base::Ymd> dates;
  std::vector<std::string> codes, outside;
  std::map<std::string, LevelDoc> levels;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(LevelDoc, fingerprint, cols)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE_WITH_DEFAULT(Manifest, tier, dates, codes, outside, levels)

// 代码 → 全局 id (须在 A 轴上)
std::vector<uint32_t> ids_of(const std::vector<std::string> &codes) {
  const data::fund::AssetAxis &table = data::fund::asset_axis();
  std::vector<uint32_t> ids;
  ids.reserve(codes.size());
  for (const std::string &c : codes) {
    const std::size_t id = table.find(c);
    assert(id < table.size() && "库清单代码不在 A 轴上");
    ids.push_back(static_cast<uint32_t>(id));
  }
  return ids;
}
// 全局 id → 代码
std::vector<std::string> codes_of(std::span<const uint32_t> ids) {
  const data::fund::AssetAxis &table = data::fund::asset_axis();
  std::vector<std::string> codes;
  codes.reserve(ids.size());
  for (const uint32_t a : ids)
    codes.push_back(table.code(a));
  return codes;
}

} // namespace

Lib load_lib(LibId id) {
  Lib lib;
  lib.id = id;
  lib.dir = lib_dir(id);
  // 坏 (坏 JSON / 档与目录不符 / 日期轴空或非升序) → 按布局表删整库 (Cache 单元: 日文件列序随清单); 过期 (代码不在资产注册表上: 注册表丢过) → 不删; 皆同未建库
  const data::fund::AssetAxis &table = data::fund::asset_axis();
  const auto on_axis = [&](const std::vector<std::string> &cs) { return std::ranges::all_of(cs, [&](const std::string &c) { return table.find(c) < table.size(); }); };
  Manifest m;
  if (!disk::load_json(disk::LibManifest, lib_key(id), m, [&](const Manifest &x) {
        disk::current(on_axis(x.codes) && on_axis(x.outside), "库清单: 代码不在资产注册表上");
        return x.tier == tier_name(lib.tier()) && !x.dates.empty() && std::ranges::is_sorted(x.dates) && std::ranges::is_sorted(ids_of(x.outside));
      }))
    return lib; // 未建库
  lib.dates = m.dates;
  lib.axis = data::fund::pool_axis(ids_of(m.codes));
  lib.outside = ids_of(m.outside);
  return lib;
}

void save_lib(const Lib &lib) {
  assert(lib.ready() && !lib.dates.empty() && "空库不落清单");
  Manifest m{.tier = tier_name(lib.tier()), .dates = lib.dates, .codes = codes_of(lib.axis.ids), .outside = codes_of(lib.outside)};
  for (size_t level = 0; level < kLevelCount; ++level)
    if (has_level(lib.tier(), level)) {
      const LevelInfo &L = level_info(lib.tier(), level);
      LevelDoc &d = m.levels[L.level_name];
      d.fingerprint = L.fingerprint;
      for (size_t f = 0; f < L.n_fields; ++f)
        d.cols.push_back(L.fields[f].code);
    }
  disk::write_json(disk::LibManifest, lib_key(lib.id), m); // 原子替换: 读端要么见旧清单要么见新清单
}

} // namespace features::store

namespace features {

size_t n_pools() { return store::pools().size(); }
uint64_t pool_hash() { return store::table().hash; }

} // namespace features
