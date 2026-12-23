// 语义层与时间投影对所有档相同。层号细到粗，rows 含末哨兵。
#pragma once

#include "features/engine/schema/Identity.hpp"
#include "features/engine/schema/TimeIndex.hpp"
#include <cassert>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <tuple>
#include <utility>

namespace features {

// 层注册表 (唯一事实源): X(LVL, unit, token) —— 层名 = FeatureLevel 枚举名 = 字段表 / CS / 文件层标; 层号细 → 粗.
//   L_sec 秒: 事件秒才有行 (稀疏)    L_1min 分钟: 每分钟边界一行 (稠密)
//   L_5min / L_15min / L_30min / L_60min 分钟箱: 每箱末一行 (稠密, 箱长 = kBinLens, 箱见 TimeIndex.hpp)
//   L_1day 日: 收盘一行
#define ALL_LEVELS(X, ...)                              \
  X(L_sec, "s", "1s" __VA_OPT__(, ) __VA_ARGS__)        \
  X(L_1min, "min", "1m" __VA_OPT__(, ) __VA_ARGS__)     \
  X(L_5min, "5min", "5m" __VA_OPT__(, ) __VA_ARGS__)    \
  X(L_15min, "15min", "15m" __VA_OPT__(, ) __VA_ARGS__) \
  X(L_30min, "30min", "30m" __VA_OPT__(, ) __VA_ARGS__) \
  X(L_60min, "60min", "60m" __VA_OPT__(, ) __VA_ARGS__) \
  X(L_1day, "d", "1d" __VA_OPT__(, ) __VA_ARGS__)

// 落盘层 (语义层号, 全档同一套; 档可以缺层; 层号 细 → 粗). 枚举名 = 层名 = 字段表层标 (FIELDS_<LVL>_ / CS(ns, <LVL>, ...)) = 日文件名
// 行由 worker 在本层节拍写 (core::Ts / core::Cs), 值 = 被引节点输出口的最新值 (Node::out = 节点 y), 与节点 flush 域无关:
//   高频行引低频节点 = 最近一次低频值 (日频节点 → 分钟行读到前一交易日 L_1day 行的值; on30Min 节点 → 分钟行读到上一箱值);
//   低频行引高频节点 = 节拍时刻 (箱末 / 收盘) 的值.
//   节点间只经输出口传值, 对齐由输出口天然完成, DAG 里不写对齐; 张量只经 worker 预设接口 (store::Store) 读写, 节点不碰.
#define LEVEL_ENUM_ONE(name, unit, token) name,
enum FeatureLevel : size_t { ALL_LEVELS(LEVEL_ENUM_ONE) };
#undef LEVEL_ENUM_ONE
// 分钟箱层: 层号连续, 第 i 个箱层 (L_5min + i) 的箱长 = kBinLens[i]
inline constexpr bool is_bin_level(size_t level) { return level >= L_5min && level < L_5min + kBinLevels; }
static_assert(L_5min + kBinLevels == L_1day && kBinLens[0] == 5 && kBinLens[1] == 15 && kBinLens[2] == 30 && kBinLens[3] == 60,
              "分钟箱层号须与 kBinLens 同序连续");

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
