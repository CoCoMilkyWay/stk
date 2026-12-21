#pragma once

// ============================================================================
// FEATURE LEVELS — 特征存储的"字段表无关"稳定层
// ============================================================================
// 读端 (store::Reader / GUI / shared) 只需要这里的结构体 + 运行时层表访问, 不 include
// 字段表 (FieldsGenerated) —— 增删改特征不触发它们重编, 只重编 features/schema/Meta.cpp + 写端.
//   level_info(tier, level)   运行时层表 (定义在 src/features/schema/Meta.cpp, 指向编译期 <tier>::kLevels)
//   编译期 <tier>::kLevels[] (写端定址折叠用) 在 features/schema/Tier.hpp, 仅写端 include.
// 层号 / 行数 / 层名 (文件名) 与档无关 (L_sec 秒 / L_1min 分钟 / L_5min .. L_60min 分钟箱 / L_1day 日, 全档同一套), 是这里的常量; 字段数 / 字段表 / 指纹才随档.
// 日文件格式 / 落盘编码在 store/Day.hpp.
// ============================================================================

#include "data/orders/Order.hpp"         // data::orders::ValidType (FieldInfo.valid)
#include "features/method/Ts.hpp"        // ts::TfId (FieldInfo.ts_tf)
#include "features/schema/Schema.hpp"    // FeatureDataType / ALL_TIERS
#include "features/schema/TimeIndex.hpp" // kLSecRows / kL1minRows / bin_rows / kL1dayRows
#include <array>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace features {

// 存储类型: _Float16 (内存/磁盘减半, F16C/AVX-512 FP16/NEON 硬件转换, ±65504, ~3.3 位有效数字)
using FeatureFloat = _Float16;

// 每列 {code, valid, kind, ts_tf, settle} (由字段表 SRC 列推出); 列下标 = 存储列
struct FieldInfo {
  const char *code;
  data::orders::ValidType valid;
  FeatureDataType kind;
  ts::TfId ts_tf; // TS 行落盘前套用的元素变换 (改变落盘值 → 进指纹); 非 TS 行 None
  bool settle;    // 盘后列: 行值含收盘后才可知的信息 (L_1day 的 onSettle 节点 TS 列 + 同档同层继承它的 CS 列), emit 晚于同层盘中列;
                  // 只定读端 as-of (level_asof), 不改落盘值 → 不进指纹
};

// 档: 数据源 (见 features/schema/Schema.hpp ALL_TIERS)
#define TIER_ID_ONE(T, ns) T,
enum class TierId : uint8_t { ALL_TIERS(TIER_ID_ONE) };
#undef TIER_ID_ONE
#define TIER_COUNT_ONE(...) +1
inline constexpr size_t kTierCount = 0 ALL_TIERS(TIER_COUNT_ONE);
#undef TIER_COUNT_ONE
inline constexpr const char *tier_name(TierId t) {
#define TIER_NAME_ONE(T, ns) \
  if (t == TierId::T)        \
    return #ns;
  ALL_TIERS(TIER_NAME_ONE)
#undef TIER_NAME_ONE
  return "?";
}
#define TIER_ID_LIST(T, ns) TierId::T,
inline constexpr std::array<TierId, kTierCount> kTierIds{ALL_TIERS(TIER_ID_LIST)};
#undef TIER_ID_LIST

// 按档下标的数组: 一切 "本档 + 旁读档" 成对的东西 (池 / reader / 轴映射 / 按档配置) 都用它, 不设具名槽
template <class X>
struct PerTier {
  std::array<X, kTierCount> v{};
  constexpr X &operator[](TierId t) { return v[static_cast<size_t>(t)]; }
  constexpr const X &operator[](TierId t) const { return v[static_cast<size_t>(t)]; }
  bool operator==(const PerTier &) const = default;
};

// 池: 池表 feature_pools() 下标 (features/store/Lib.hpp; [0] = all, 其余 = 子池)
using PoolId = uint8_t;
inline constexpr PoolId kAllPool = 0;
size_t n_pools();     // 池表长 (= 1 + 子池表; 定义在 store/Lib.cpp)
uint64_t pool_hash(); // 池表指纹 (各池名依序; 按池下标存的缓存以此判废)
inline auto pool_ids() { return std::views::iota(PoolId{0}, static_cast<PoolId>(n_pools())); }

// 库 = 池 × 档 (每池每档一库, 字段表按档, 数据按库): 库号 = 池 × kTierCount + 档
using LibId = uint8_t;
inline constexpr LibId lib_id(PoolId pool, TierId tier) { return static_cast<LibId>(pool * kTierCount + static_cast<size_t>(tier)); }
inline constexpr PoolId lib_pool(LibId l) { return static_cast<PoolId>(l / kTierCount); }
inline constexpr TierId lib_tier(LibId l) { return static_cast<TierId>(l % kTierCount); }
inline constexpr LibId kAllBar = lib_id(kAllPool, TierId::Bar); // 全市场 Bar 库: 选股表 (子池成员) / 池篮子的来源
inline size_t n_libs() { return n_pools() * kTierCount; }
// 库表全部下标 (与 kTierIds 对仗, 运行时长)
inline auto lib_ids() { return std::views::iota(LibId{0}, static_cast<LibId>(n_libs())); }

// 按库号的数组 (与 PerTier 对仗): 一切 "主库 + 列所在库" 成组的东西 (库清单 / reader / 轴映射) 都用它
template <class X>
struct PerLib {
  std::vector<X> v = std::vector<X>(n_libs());
  X &operator[](LibId l) {
    assert(l < v.size());
    return v[l];
  }
  const X &operator[](LibId l) const {
    assert(l < v.size());
    return v[l];
  }
  bool operator==(const PerLib &) const = default;
};
// 库集位 (位 = LibId; PerLib<bool> 的紧凑形): 日轴每天哪些库落了盘 / 日轴取哪些库
//   位宽 = LibId 值域 (clang _BitInt: 整数运算 / 比较照常, std::popcount 等不收 → 按 64 位分段)
inline constexpr int kLibBits = 256;
using LibMask = unsigned _BitInt(kLibBits);
// 池表上限 (含 all): 库号 LibId 与库集位宽都要装得下
inline constexpr size_t kMaxPools = UINT8_MAX / kTierCount;
static_assert(kMaxPools * kTierCount <= static_cast<size_t>(kLibBits));
inline constexpr LibMask lib_bit(LibId l) { return LibMask{1} << l; }
inline constexpr int lib_popcount(LibMask m) {
  int n = 0;
  for (int w = 0; w < kLibBits; w += 64)
    n += std::popcount(static_cast<uint64_t>(m >> w));
  return n;
}
inline constexpr LibId lib_first(LibMask m) { // 最低位的库
  assert(m != 0);
  int w = 0;
  while (static_cast<uint64_t>(m >> w) == 0)
    w += 64;
  return static_cast<LibId>(w + std::countr_zero(static_cast<uint64_t>(m >> w)));
}
// 池集位 (位 = PoolId; 与库集位对仗): 一格当日所在的池 (篮子成员判据 features/pool/Basket.hpp BasketTable::each); 位宽 = 库集位宽 / 档数
inline constexpr int kPoolBits = kLibBits / static_cast<int>(kTierCount);
using PoolMask = unsigned _BitInt(kPoolBits);
inline constexpr PoolMask pool_bit(PoolId p) {
  assert(p < kPoolBits && "池表超出 PoolMask 位宽");
  return PoolMask{1} << p;
}
inline constexpr PoolId pool_first(PoolMask m) { // 最低位的池
  assert(m != 0);
  int w = 0;
  while (static_cast<uint64_t>(m >> w) == 0)
    w += 64;
  return static_cast<PoolId>(w + std::countr_zero(static_cast<uint64_t>(m >> w)));
}

// 档间旁读 (TIER_SIDES 的运行时版): main 档可旁读同池 side 档 (写端截面; 读端不受它约束, 列读自己的库)
namespace tier_of {
#define TIER_OF_ONE(T, ns) inline constexpr TierId ns = TierId::T;
ALL_TIERS(TIER_OF_ONE)
#undef TIER_OF_ONE
} // namespace tier_of
inline constexpr bool tier_side(TierId main, TierId side) {
#define TIER_SIDE_RT(ns, s)                      \
  if (main == tier_of::ns && side == tier_of::s) \
    return true;
  TIER_SIDES(TIER_SIDE_RT)
#undef TIER_SIDE_RT
  return false;
}
// 定轴档: 池的 A 轴由不旁读别档的那档定, 同池别档的轴是它的子集 (旁读档 = 它旁读的那档; 不旁读 = 自身)
inline constexpr TierId tier_base(TierId t) {
  for (const TierId s : kTierIds)
    if (tier_side(t, s))
      return s;
  return t;
}
static_assert([] {
  for (const TierId t : kTierIds)
    if (tier_base(tier_base(t)) != tier_base(t))
      return false;
  return true;
}(),
              "旁读档不再旁读: 定轴档自己不旁读");
// 档的依赖序: 定轴档在前 (随轴档的轴与成员取自它); 规划 / 库表两组列 / 核布局两栏同序
inline constexpr std::array<TierId, kTierCount> kTierOrder = [] {
  std::array<TierId, kTierCount> o{};
  size_t n = 0;
  for (const bool base : {true, false})
    for (const TierId t : kTierIds)
      if ((tier_base(t) == t) == base)
        o[n++] = t;
  return o;
}();

// 层表项: 运行时按 (档, 层) 取 rows / n_fields / fingerprint; 档缺的层 fields == nullptr (见 has_level)
struct LevelInfo {
  const char *level_name;  // "L_sec" / "L_1min" / "L_5min" / .. / "L_1day": 文件名 features_<name>.bin
  size_t rows;             // T
  size_t n_fields;         // F
  const FieldInfo *fields; // [n_fields]
  uint64_t fingerprint;    // 字段表指纹
};

// 语义层数 (FeatureLevel: L_sec 秒 / L_1min 分钟 / L_5min .. L_60min 分钟箱 / L_1day 日, 见 features/schema/Schema.hpp ALL_LEVELS), 与档无关; 档可以缺层
#define LEVEL_COUNT_ONE(...) +1
inline constexpr size_t kLevelCount = 0 ALL_LEVELS(LEVEL_COUNT_ONE);
#undef LEVEL_COUNT_ONE
// 分钟箱层的箱长 (分钟)
inline constexpr size_t level_bin_minutes(size_t level) {
  assert(is_bin_level(level));
  return kBinLens[level - L_5min];
}
#define LEVEL_NAME_ONE(name, unit, token) #name,
#define LEVEL_UNIT_ONE(name, unit, token) unit,
#define LEVEL_TOKEN_ONE(name, unit, token) token,
inline constexpr const char *kLevelName[kLevelCount] = {ALL_LEVELS(LEVEL_NAME_ONE)};
inline constexpr const char *kLevelUnit[kLevelCount] = {ALL_LEVELS(LEVEL_UNIT_ONE)};
inline constexpr const char *kLevelToken[kLevelCount] = {ALL_LEVELS(LEVEL_TOKEN_ONE)}; // 因子表达式叶名的层标 (bar.5m.x)
#undef LEVEL_NAME_ONE
#undef LEVEL_UNIT_ONE
#undef LEVEL_TOKEN_ONE
inline constexpr const char *level_name(size_t level) {
  assert(level < kLevelCount);
  return kLevelName[level];
}
// 一网格行的时间单位 (UI 周期 / 滞后轴标注)
inline constexpr const char *level_unit(size_t level) {
  assert(level < kLevelCount);
  return kLevelUnit[level];
}
inline constexpr size_t level_rows(size_t level) {
  assert(level < kLevelCount);
  return level == L_sec ? kLSecRows : level == L_1min ? kL1minRows
                                  : level == L_1day   ? kL1dayRows
                                                      : bin_rows(level_bin_minutes(level));
}

// 运行时层表访问 (定义在 src/features/schema/Meta.cpp — 唯一依赖字段表的元数据 TU)
bool has_level(TierId tier, size_t level);
const LevelInfo &level_info(TierId tier, size_t level); // 档缺该层 → assert
size_t last_level(TierId tier);                         // 档内最后一层 (落盘层序末位 = 本日 commit 标记)
// 字段 code → 该档该层的列下标 (按名取列的唯一入口); 找不到 = 字段表与消费方脱节, assert. tf 给了即核落盘变换 (直读原值的读者按它解码)
size_t level_col(TierId tier, size_t level, std::string_view code, std::optional<ts::TfId> tf = std::nullopt);
// 直读的列集写法 (选池日行 / 价格库 / 成本模型 / K 线同一份): 名 + 落盘变换 (恒核; 读者按它解码原值) → 列下标
struct ColDef {
  const char *code;
  ts::TfId tf = ts::TfId::None;
};
std::vector<size_t> level_cols(TierId tier, size_t level, std::span<const ColDef> defs);
// Bar 档各层的 K 线列 (全仓一处): 有成交 · 开高低收 (不复权) · 额 (对数落盘); 列名 = 本层式 (L_1min 裸名 / 分钟箱 <f>_<n>min / 日 <f>_day)
enum KCol : size_t { kKTs,
                     kKOpen,
                     kKHigh,
                     kKLow,
                     kKClose,
                     kKAmount,
                     kKCols };
std::string kline_code(size_t level, std::string_view f); // 本层式化名: close → close_5min
std::vector<size_t> kline_cols(size_t level);             // Bar 档 level 层 [KCol] 的列下标

// 有效行数 = 落盘行数 - 1: 末行是哨兵 (label lookahead 的落点, 不是真实时间).
// rows 用于缓冲区 / stride; 消费端迭代时间轴一律用本函数, 不要用 rows.
inline constexpr size_t level_valid_rows(size_t level) {
  assert(level < kLevelCount);
  return level_rows(level) - 1;
}

// ---- 行时间代数 (与档无关): 行 t 覆盖交易秒 [., level_end_sec) ----
// 列 emit 全序 = (行末秒, 层, 盘后): 同刻细层先写 (for_each_close 级联, core::Ts / core::Cs 同一路径); L_1day = 收盘一行,
// 其盘后列 (FieldInfo::settle) 再晚于同层盘中列 (onClose → onSettle). 读端网格行一律盘中 (settle = false)
inline constexpr size_t level_end_sec(size_t level, size_t t) {
  assert(t < level_valid_rows(level));
  return level == L_sec ? t + 1 : level == L_1min ? L_1min_to_L_sec(t) + 60
                              : level == L_1day   ? kTradeSecsPerDay
                                                  : L_1min_to_L_sec(bin_last_min(level_bin_minutes(level), t)) + 60;
}
// 交易秒 s 所在行
inline constexpr size_t level_row_of_sec(size_t level, size_t s) {
  assert(level < kLevelCount && s < kTradeSecsPerDay);
  return level == L_sec ? s : level == L_1min ? L_sec_to_L_1min(s)
                          : level == L_1day   ? 0
                                              : L_1min_to_bin(level_bin_minutes(level), L_sec_to_L_1min(s));
}
// 同刻次序: src 列 (层, 盘后) 晚于 dst 列 emit
inline constexpr bool level_later(size_t src, bool src_settle, size_t dst, bool dst_settle) {
  return std::pair(src, src_settle) > std::pair(dst, dst_settle);
}
// as-of 投影: dst 列行 t emit 时刻, src 列已 emit 的最新一行 (同日); -1 = 当日尚无 → 前一交易日末行.
// src 不晚于 dst → 含 dst 末秒的那行 (同刻先写, 已可见); 晚于 → 其前一行 (同刻后写 / 尚未收; L_1day 盘后列对盘中网格恒 -1)
inline constexpr ptrdiff_t level_asof(size_t src, bool src_settle, size_t dst, bool dst_settle, size_t t) {
  const ptrdiff_t r = static_cast<ptrdiff_t>(level_row_of_sec(src, level_end_sec(dst, t) - 1));
  return level_later(src, src_settle, dst, dst_settle) ? r - 1 : r;
}

// 收行 (哪层在哪刻收行的唯一判据): 层 level 在交易秒 s 末收行 ⇔ s 所在行的末秒 = s
inline constexpr bool level_closes(size_t level, size_t s) { return level_end_sec(level, level_row_of_sec(level, s)) == s + 1; }
static_assert(level_closes(L_sec, 0) && !level_closes(L_1min, 58) && level_closes(L_1min, 59) && !level_closes(L_5min, 59) &&
                  level_closes(L_5min, kOpenBinMinutes * 60 - 1) && !level_closes(L_1day, kTradeSecsPerDay - 2) &&
                  level_closes(L_1day, kTradeSecsPerDay - 1) && level_closes(L_60min, kTradeSecsPerDay - 1),
              "收行: 每秒收 L_sec, 分钟末秒收 L_1min, 箱末分钟末秒收箱层, 收盘末秒全层收行");

// 分钟收行表: L_1min 及以上只在分钟末秒收行, 收哪些层 / 各层第几行只随分钟 m 变 (level_closes 判据逐分钟展开)
struct MinuteClose {
  uint8_t mask = 0;                       // 位 level = 层 level 在分钟 m 末收行
  std::array<uint8_t, kLevelCount> row{}; // 收行层的行
};
inline constexpr std::array<MinuteClose, kTradeMinutesPerDay> kMinuteClose = [] {
  static_assert(kL1minRows <= 256 && kLevelCount <= 8, "MinuteClose: 行 / 层位宽 uint8_t");
  std::array<MinuteClose, kTradeMinutesPerDay> table{};
  for (size_t m = 0; m < kTradeMinutesPerDay; ++m) {
    const size_t s = level_end_sec(L_1min, m) - 1;
    for (size_t level = L_1min; level < kLevelCount; ++level)
      if (level_closes(level, s)) {
        table[m].mask = static_cast<uint8_t>(table[m].mask | 1u << level);
        table[m].row[level] = static_cast<uint8_t>(level_row_of_sec(level, s));
      }
  }
  return table;
}();
// L_1min 行 [0, n) 走完时层 level (≥ L_1min) 已收的行数 (日内特征库推进到 n ⇄ 实盘因子取的末收行同一判据)
inline constexpr size_t level_closed(size_t level, size_t n) {
  assert(level >= L_1min && level < kLevelCount && n <= kTradeMinutesPerDay);
  size_t c = 0;
  for (size_t m = 0; m < n; ++m)
    if (kMinuteClose[m].mask >> level & 1u)
      c = kMinuteClose[m].row[level] + size_t{1};
  return c;
}

// 层 From (节拍层: L_sec / L_1min) 行 t 末收行的层 (层号 ≥ From), 细 → 粗逐层 f.template operator()<LVL>(该层行);
// L_1min 及以上查分钟收行表 kMinuteClose
template <size_t From, class F>
[[gnu::always_inline]] inline void for_each_close(size_t t, F &&f) {
  static_assert(From == L_sec || From == L_1min, "节拍层只有 L_sec / L_1min");
  assert(t < level_valid_rows(From));
  size_t m = t;
  if constexpr (From == L_sec) {
    f.template operator()<L_sec>(t);
    if (!level_closes(L_1min, t))
      return;
    m = L_sec_to_L_1min(t);
  }
  const MinuteClose &c = kMinuteClose[m];
  [&]<size_t... L>(std::index_sequence<L...>) {
    (((c.mask >> (L_1min + L) & 1u) ? f.template operator()<L_1min + L>(c.row[L_1min + L]) : void()), ...);
  }(std::make_index_sequence<kLevelCount - L_1min>{});
}

// 一列特征的全局身份 (库 × 层 × 存储列; 列下标 = 该 (档, 层) 字段表行号): GUI 跨库跨层选择 / 分析请求的列单位.
// 序 = (档, 库, 层, 列): 同库相邻, Lob 档在前 (picked 首个 = primary)
struct ColRef {
  LibId lib = kAllBar;
  uint8_t level = L_1min;
  uint16_t col = 0;
  TierId tier() const { return lib_tier(lib); }
  PoolId pool() const { return lib_pool(lib); }
  bool operator==(const ColRef &) const = default;
  auto operator<=>(const ColRef &o) const { return std::tuple(tier(), lib, level, col) <=> std::tuple(o.tier(), o.lib, o.level, o.col); }
};

} // namespace features
