// 新浪外盘的接口族: 一族一行 kFuts (码前缀 / 快照字段位 / 分钟 K 与日 K 的 host / 有的分钟 K 级); 取法 (回包形) 在 Client::fut_bars ⇄ fut_daily 各一处
#pragma once

#include <cstddef>
#include <cstdint>
#include <iterator>

namespace sina {

inline constexpr const char *kGlobalHost = "gu.sina.cn";                // 外盘期货分钟 K getMink
inline constexpr const char *kInnerHost = "stock2.finance.sina.com.cn"; // 国内期货分钟 K getFewMinLine + 期货日 K (外盘 / 国内)
inline constexpr const char *kIndexHost = "gi.finance.sina.com.cn";     // 全球指数当日分时 /hq/min + 日 K /hq/daily

enum class Fut : uint8_t { Global, // 外盘期货
                           Inner,  // 国内期货主连
                           Index   // 全球指数
};
inline constexpr int kFutMins[] = {1, 5, 15, 30, 60}; // 分钟 K 的级 [分]
// 快照一行的字段位 (−1 = 该族无此字段, 记 0)
struct TickAt {
  int8_t price, open, high, low, ref, volume, hold, date, clock;
};
struct FutDef {
  Fut id;
  const char *prefix;       // 新浪码前缀
  TickAt at;                // 快照字段位 (实测)
  const char *bars, *daily; // 分钟 K / 日 K 的 host
  uint8_t mins;             // 有的分钟 K 级 (位 j = kFutMins[j]; 指数只给当日分时 = 1 分钟)
};
inline constexpr FutDef kFuts[] = {
    {Fut::Global, "hf_", {0, 8, 4, 5, 7, 14, 9, 12, 6}, kGlobalHost, kInnerHost, 0b11111},
    {Fut::Inner, "nf_", {3, 0, 1, 2, 13, 4, 6, 36, 37}, kInnerHost, kInnerHost, 0b00111},
    {Fut::Index, "znb_", {1, 8, 10, 11, 9, -1, -1, 6, 7}, kIndexHost, kIndexHost, 0b00001},
};
constexpr const FutDef &fut_def(Fut f) { return kFuts[static_cast<size_t>(f)]; }
// f 族有 minutes 分钟 K
constexpr bool fut_has(Fut f, int minutes) {
  for (size_t j = 0; j < std::size(kFutMins); ++j)
    if (kFutMins[j] == minutes)
      return fut_def(f).mins >> j & 1;
  return false;
}
static_assert([] {
  for (size_t i = 0; i < std::size(kFuts); ++i)
    if (static_cast<size_t>(kFuts[i].id) != i)
      return false;
  return true;
}(),
              "kFuts 行序须同 Fut");

} // namespace sina
