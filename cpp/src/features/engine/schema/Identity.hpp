#pragma once

#include <array>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <ranges>
#include <vector>

namespace features {

// ----------------------------------------------------------------------------
// 特征档 (tier) = 数据源. 一档一套节点表 / 字段表 / 特征库:
//   Lob  lob/node/   L2 逐笔 → 订单簿还原 (K 线亦由逐笔重采样); 池内算, 池在 features/<pool>/
//   Bar  bar/node/   分钟 K (bar1m, 非订单簿还原) + 基本面; 全市场算, 池在 features/all/ (池名单也由它产出)
//   两档 TS / CS 列名全局唯一 (features/engine/schema/Meta.cpp 断言; 因子层按名拼接), META 元列 / LB 标签列各档同名同语义.
//   档间只许截面旁读 (TIER_SIDES): 时序是资产内纯函数, 不跨档; 同一列只在一档算 (Lob 要基本面就旁读 Bar, 不重算).
//
// 档注册: X(Tier, ns) —— Tier = CMake 生成宏前缀 / TierId 枚举名, ns = C++ 命名空间
#define ALL_TIERS(X) \
  X(Lob, lob)        \
  X(Bar, bar)

// 档间旁读: X(ns, side) —— ns 档的截面行可读 side 档任意层的列 (CS(side, level, src, ...) / NeutralRank 上下文);
// 跨档跨层读一律 level_asof 投影 (读端 Source 同一份); side 档当日缺池 → 断言 (不等它, 不替它算)
#define TIER_SIDES(X) X(lob, bar)

// 档: 数据源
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

// 池: 池表 feature_pools() 下标 (features/engine/store/file/Pools.hpp; [0] = all, 其余 = 子池)
using PoolId = uint8_t;
inline constexpr PoolId kAllPool = 0;
size_t n_pools();     // 池表长 (= 1 + 子池表; 定义在 store/file/Pools.cpp)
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
// 池集位 (位 = PoolId; 与库集位对仗): 一格当日所在的池 (篮子成员判据 features/engine/pool/Basket.hpp BasketTable::each); 位宽 = 库集位宽 / 档数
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

} // namespace features
