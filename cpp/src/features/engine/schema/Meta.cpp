// ============================================================================
// Meta — 字段表元数据的唯一数据 TU
// ============================================================================
// 全项目只有这个 TU (加上写端 worker) include 生成的字段表 (FieldsGenerated.inc 经
// features/engine/schema/Tier.hpp; 分类表 / 节点依赖 MetaGenerated.hpp) —— 其余消费者只 include
// 稳定头 (features/engine/schema/Meta.hpp / features/engine/schema/Schema.hpp), 增删改特征时
// 它们不重编, 只重编本文件 + 写端, 再重链.
//   level_info / level_col     features/engine/schema/Schema.hpp 声明的运行时层表入口 (层表 / 按名取列 / 直读列集 / K 线列)
//   meta::features     每档每层 ColMeta 表 (编译期展开, 运行时只读)
//   meta::categories_* 每档分类表 (MetaGenerated.hpp kFeatureCategoryL1s / L2s)
//   meta::deps         字段直接依赖解析 (node_deps)
//   两档 TS / CS 列名全局唯一 (编译期断言): 因子层按列名拼两档, 重名即歧义
// ============================================================================

#include "features/engine/schema/Meta.hpp"
#include "features/bar/MetaGenerated.hpp"  // 分类表 / node_deps
#include "features/engine/schema/Tier.hpp" // 编译期 <tier>::kLevels / 字段表 / FieldSource
#include "features/lob/MetaGenerated.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace features {

// ============================================================================
// 运行时层表入口 (features/engine/schema/Schema.hpp 声明)
// ============================================================================
namespace {
#define TIER_LEVELS_PTR(T, ns) &ns::kLevels,
constexpr const std::array<LevelInfo, kLevelCount> *kTierLevelTables[kTierCount] = {ALL_TIERS(TIER_LEVELS_PTR)};
#undef TIER_LEVELS_PTR
#define TIER_LAST_LEVEL(T, ns) ns::Tier::kLastLevel,
constexpr size_t kTierLast[kTierCount] = {ALL_TIERS(TIER_LAST_LEVEL)};
#undef TIER_LAST_LEVEL
} // namespace

bool has_level(TierId tier, size_t level) {
  assert(static_cast<size_t>(tier) < kTierCount && level < kLevelCount);
  return (*kTierLevelTables[static_cast<size_t>(tier)])[level].fields != nullptr;
}

const LevelInfo &level_info(TierId tier, size_t level) {
  assert(has_level(tier, level));
  return (*kTierLevelTables[static_cast<size_t>(tier)])[level];
}

size_t last_level(TierId tier) {
  assert(static_cast<size_t>(tier) < kTierCount);
  return kTierLast[static_cast<size_t>(tier)];
}

size_t level_col(TierId tier, size_t level, std::string_view code, std::optional<ts::TfId> tf) {
  const LevelInfo &L = level_info(tier, level);
  for (size_t i = 0; i < L.n_fields; ++i)
    if (code == L.fields[i].code) {
      assert((!tf || L.fields[i].ts_tf == *tf) && "列的落盘变换与读法不符");
      return i;
    }
  assert(false && "字段表里没有这一列 (库须按当前字段表重算)");
  return 0;
}

std::vector<size_t> level_cols(TierId tier, size_t level, std::span<const ColDef> defs) {
  std::vector<size_t> o;
  for (const ColDef &d : defs)
    o.push_back(level_col(tier, level, d.code, d.tf));
  return o;
}

std::string kline_code(size_t level, std::string_view f) {
  assert((level == L_1min || is_bin_level(level) || level == L_1day) && "K 线列只在 L_1min / 分钟箱 / 日层");
  return level == L_1min ? std::string(f) : std::string(f) + (level == L_1day ? "_day" : "_" + std::to_string(level_bin_minutes(level)) + "min");
}

std::vector<size_t> kline_cols(size_t level) {
  const std::string c[kKCols] = {"ts_valid", kline_code(level, "open"), kline_code(level, "high"), kline_code(level, "low"), kline_code(level, "close"), kline_code(level, "amount")};
  std::vector<size_t> o;
  for (size_t k = 0; k < kKCols; ++k)
    o.push_back(level_col(TierId::Bar, level, c[k], k == kKAmount ? ts::TfId::Log : ts::TfId::None));
  return o;
}

// ============================================================================
// 两档 TS / CS 列名唯一 (META 元列 / LB 标签列各档同名同语义, 豁免)
// ============================================================================
// 两档全部列按名 hash 排序后查同 hash 段 (两两比较 O(Fa·Fb·len) 会撞 constexpr 步数上限)
namespace {
using TierLevels = std::array<LevelInfo, kLevelCount>;
struct TierCode {
  uint64_t h;
  uint8_t tier;
  bool ts_cs; // TS / CS 列 (与对档任意同名列冲突); 其余 (META / LB / FLAG) 只与对档 TS / CS 同名才算
  const char *code;
};
constexpr size_t field_total(const TierLevels &L) {
  size_t n = 0;
  for (const LevelInfo &l : L)
    n += l.fields ? l.n_fields : 0;
  return n;
}
constexpr void collect(const TierLevels &L, uint8_t tier, TierCode *out, size_t &n) {
  for (const LevelInfo &l : L)
    for (size_t i = 0; l.fields && i < l.n_fields; ++i) {
      const FeatureDataType k = l.fields[i].kind;
      out[n++] = {base::hash::fnv(base::hash::kFnv, l.fields[i].code), tier, k == FeatureDataType::TS || k == FeatureDataType::CS, l.fields[i].code};
    }
}
constexpr bool tiers_unique() {
#define TIER_FIELD_TOTAL(T, ns) +field_total(ns::kLevels)
  constexpr size_t N = 0 ALL_TIERS(TIER_FIELD_TOTAL);
#undef TIER_FIELD_TOTAL
  std::array<TierCode, N> v{};
  size_t n = 0;
#define TIER_COLLECT(T, ns) collect(ns::kLevels, static_cast<uint8_t>(TierId::T), v.data(), n);
  ALL_TIERS(TIER_COLLECT)
#undef TIER_COLLECT
  std::sort(v.begin(), v.end(), [](const TierCode &a, const TierCode &b) { return a.h < b.h; });
  for (size_t i = 0; i < N;) {
    size_t j = i;
    while (j < N && v[j].h == v[i].h)
      ++j;
    for (size_t p = i; p < j; ++p)
      for (size_t q = p + 1; q < j; ++q)
        if (v[p].tier != v[q].tier && (v[p].ts_cs || v[q].ts_cs) && std::string_view(v[p].code) == v[q].code)
          return false;
    i = j;
  }
  return true;
}
static_assert(tiers_unique(), "跨档 TS / CS 列名重复 (因子层按名拼接两档, 须全局唯一; Lob 档 K 线用 lob_* 前缀)");
} // namespace

// ============================================================================
// Compile-time Metadata Generation: 每档每层一张表 (字段表行 + 层信息)
// ============================================================================
// 一级分类 / 节点文件取自 CAT1 二元组 (CAT_CAT / CAT_FILE, 见 features/engine/schema/Wiring.hpp)
#define GENERATE_METADATA(code, cat_l1, cat_l2, name_en, name_cn, description, formula, src)                           \
  {#code, SRC_VALID_##src, SRC_KIND_##src, CAT_CAT cat_l1, CAT_FILE cat_l1, #cat_l2, SRC_TS_TF_##src, SRC_CS_TF_##src, \
   SRC_CS_METHOD_##src, formula, name_en, name_cn, description, kLevel},
#define GENERATE_METADATA_TABLE(T, ns, LVL)                                       \
  namespace ns::LVL##_meta_detail {                                               \
    constexpr uint8_t kLevel = LVL;                                               \
    inline constexpr ColMeta kTable[] = {TIER_FIELDS(T, LVL)(GENERATE_METADATA)}; \
  }
TIER_LEVELS(GENERATE_METADATA_TABLE)

// 格表 (与 kLevelCells 同序) → 每档 kMeta[level] / kSrcs[level] (档缺的层为空 span) + 依赖表 / 分类表
struct MetaCell {
  TierId tier;
  size_t index;
  std::span<const ColMeta> meta;
  std::span<const FieldSource> srcs;
};
#define META_CELL_ONE(T, ns, LVL) MetaCell{TierId::T, LVL, ns::LVL##_meta_detail::kTable, ns::LVL##_FIELD_SOURCE},
constexpr MetaCell kMetaCells[] = {TIER_LEVELS(META_CELL_ONE)};
#undef META_CELL_ONE
template <class V>
constexpr std::array<V, kLevelCount> tier_spans(TierId tier, V MetaCell::*field) {
  std::array<V, kLevelCount> out{};
  for (const MetaCell &c : kMetaCells)
    if (c.tier == tier)
      out[c.index] = c.*field;
  return out;
}
#define GENERATE_TIER_META(T, ns)                                                                                 \
  namespace ns {                                                                                                  \
  constexpr std::array<std::span<const ColMeta>, kLevelCount> kMeta = tier_spans(TierId::T, &MetaCell::meta);     \
  constexpr std::array<std::span<const FieldSource>, kLevelCount> kSrcs = tier_spans(TierId::T, &MetaCell::srcs); \
  constexpr std::span<const char *const> kCat1{kFeatureCategoryL1s.data(), kFeatureCategoryL1s.size()};           \
  constexpr std::span<const char *const> kCat2{kFeatureCategoryL2s.data(), kFeatureCategoryL2s.size()};           \
  }
ALL_TIERS(GENERATE_TIER_META)

namespace {
struct TierMeta {
  const std::array<std::span<const ColMeta>, kLevelCount> *meta;
  const std::array<std::span<const FieldSource>, kLevelCount> *srcs;
  std::span<const char *const> cat1, cat2;
};
#define TIER_META_ONE(T, ns) {&ns::kMeta, &ns::kSrcs, ns::kCat1, ns::kCat2},
const TierMeta kTierMetas[kTierCount] = {ALL_TIERS(TIER_META_ONE)};
#undef TIER_META_ONE

const TierMeta &tier_meta(TierId tier) {
  assert(static_cast<size_t>(tier) < kTierCount);
  return kTierMetas[static_cast<size_t>(tier)];
}
} // namespace

#undef GENERATE_METADATA
#undef GENERATE_METADATA_TABLE
#undef GENERATE_TIER_META

namespace meta {

std::span<const ColMeta> features(TierId tier, size_t level) {
  assert(level < kLevelCount);
  return (*tier_meta(tier).meta)[level];
}

std::span<const char *const> cats_l1(TierId tier) { return tier_meta(tier).cat1; }

std::span<const char *const> cats_l2(TierId tier) { return tier_meta(tier).cat2; }

namespace {
using LevelDeps = std::array<std::vector<std::string>, kLevelCount>;

LevelDeps build_deps(TierId t) {
  const TierMeta &tm = tier_meta(t);
  // 1. 节点上游依赖表: node name → 直接依赖项 (来自 CMake 生成的 <tier>::node_deps::kTable)
  //    项 = "Up" (整节点: Up.out() / Up.member) 或 "Up.port" (单口: Up.out(Up.port) / Up.y[Up.port])
  std::unordered_map<std::string, std::vector<std::string>> node_deps_map;
  auto load_deps = [&](const auto &table) {
    for (const auto &e : table)
      node_deps_map.emplace(e.node, std::vector<std::string>(e.deps, e.deps + e.count));
  };
#define TIER_DEPS_ONE(T, ns) \
  if (t == TierId::T)        \
    load_deps(ns::node_deps::kTable);
  ALL_TIERS(TIER_DEPS_ONE)
#undef TIER_DEPS_ONE

  // 2. 节点 → 产出字段 (code, 口名) (跨所有层)
  //    FieldSource.source: TS → 节点名 (在 node_deps_map 中); CS → 源字段 code; "" → 无
  struct NodeField {
    std::string code, port;
  };
  std::unordered_map<std::string, std::vector<NodeField>> node_fields;
  auto add_node_fields = [&](std::span<const FieldSource> srcs) {
    for (size_t i = 0; i < srcs.size(); ++i) {
      std::string_view s = srcs[i].src;
      if (!s.empty() && node_deps_map.count(std::string(s)))
        node_fields[std::string(s)].push_back({srcs[i].code, srcs[i].port});
    }
  };
  for (size_t level = 0; level < kLevelCount; ++level)
    add_node_fields((*tm.srcs)[level]);

  // 3. 逐字段解析直接依赖 (字段 code, 分号分隔)
  auto resolve_level = [&](std::span<const FieldSource> srcs, std::vector<std::string> &out) {
    const size_t n = srcs.size();
    out.assign(n, {});
    for (size_t i = 0; i < n; ++i) {
      std::string_view s = srcs[i].src;
      if (s.empty())
        continue;
      std::string key(s);
      if (node_deps_map.count(key)) {
        // TS 字段: 依赖 = 上游节点产出的字段 code; 单口引用只取该口的字段
        std::unordered_set<std::string> seen;
        for (const auto &dep : node_deps_map[key]) {
          const size_t dot = dep.find('.');
          const std::string up = dep.substr(0, dot);
          const std::string port = dot == std::string::npos ? "" : dep.substr(dot + 1);
          auto it = node_fields.find(up);
          if (it == node_fields.end())
            continue;
          for (const auto &f : it->second) {
            if (!port.empty() && f.port != port)
              continue;
            if (seen.insert(f.code).second)
              out[i] += (out[i].empty() ? "" : ";") + f.code;
          }
        }
      } else {
        // CS 字段: 依赖 = 源字段 code
        out[i] = key;
      }
    }
  };
  LevelDeps out;
  for (size_t level = 0; level < kLevelCount; ++level)
    resolve_level((*tm.srcs)[level], out[level]);
  return out;
}

} // namespace

std::span<const std::string> deps(TierId tier, size_t level) {
  static const PerTier<LevelDeps> by_tier = [] {
    PerTier<LevelDeps> out;
    for (const TierId t : kTierIds)
      out[t] = build_deps(t);
    return out;
  }();
  assert(level < kLevelCount);
  return by_tier[tier][level];
}

} // namespace meta

} // namespace features
