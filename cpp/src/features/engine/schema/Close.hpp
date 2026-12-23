#pragma once

#include "features/engine/schema/Levels.hpp"
#include <array>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace features {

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

} // namespace features
