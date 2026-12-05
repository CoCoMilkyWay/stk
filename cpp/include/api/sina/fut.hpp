// 新浪外盘的接口族: 一族一行 kFuts (码前缀 / 快照字段位 / 分钟 K 与日 K 的 host / 有的分钟 K 级 / 分钟 K 标号的钟与端); 取法 (回包形) 在 Client::fut_bars ⇄ fut_daily 各一处
#pragma once

#include <cstddef>
#include <cstdint>
#include <iterator>

namespace sina {

inline constexpr const char *kGlobalHost = "gu.sina.cn";                   // 外盘期货分钟 K getMink
inline constexpr const char *kInnerHost = "stock2.finance.sina.com.cn";    // 国内期货分钟 K getFewMinLine + 期货日 K (外盘 / 国内)
inline constexpr const char *kIndexHost = "gi.finance.sina.com.cn";        // 全球指数当日分时 /hq/min + 日 K /hq/daily
inline constexpr const char *kUsHost = "stock.finance.sina.com.cn";        // 美股分钟 K getMinK + 日 K getDailyK (+ 指数 5 日分时 getMinline)
inline constexpr const char *kForexHost = "vip.stock.finance.sina.com.cn"; // 外汇分钟 K getMinKline (美元指数 getOldMinKline) + 日 K getDayKLine
inline constexpr const char *kOpenHost = "quotes.sina.cn";                 // 港股指数 5 日分时 getMinline / 数字币分钟 K + 日 K (openapi)
inline constexpr const char *kPageHost = "finance.sina.com.cn";            // 港股指数日 K 全史 klc_kl.js (新浪自家编码串)

enum class Fut : uint8_t { Global,  // 外盘期货
                           Inner,   // 国内金融期货主连 (中金所)
                           Commod,  // 国内商品期货主连 (快照首字段 = 名称)
                           Index,   // 全球指数
                           Us,      // 美股 / ETF
                           UsIndex, // 美指数 (新浪码 gb_$ + 码; 分钟 / 日 K 的码 = "." + 码)
                           Forex,   // 外汇
                           Dollar,  // 美元指数 (码无前缀)
                           Hk,      // 港股指数
                           Coin     // 数字币 (Investing 综合报价)
};
inline constexpr int kFutMins[] = {1, 5, 15, 30, 60}; // 分钟 K 的级 [分]
// 快照一行的字段位 (−1 = 该族无此字段, 记 0; date == clock = 一个字段 "日期 时刻")
struct TickAt {
  int8_t price, open, high, low, ref, volume, hold, date, clock;
};
struct FutDef {
  Fut id;
  const char *prefix;       // 新浪码前缀 (空 = 码即全码)
  TickAt at;                // 快照字段位 (实测)
  bool named;               // 快照首字段为名称 (同前缀的两族据此分: nf_ 金融 ⇄ 商品)
  const char *bars, *daily; // 分钟 K / 日 K 的 host
  uint8_t mins;             // 有的分钟 K 级 (位 j = kFutMins[j]; 指数 / 港股只给分时 = 1 分钟)
  bool ny;                  // 分钟 K 标号为美东本地钟 (余为北京时间)
  bool start;               // 分钟 K 标号为 bar 起点 (余为终点)
};
inline constexpr FutDef kFuts[] = {
    {Fut::Global, "hf_", {0, 8, 4, 5, 7, 14, 9, 12, 6}, false, kGlobalHost, kInnerHost, 0b11111, false, false},
    {Fut::Inner, "nf_", {3, 0, 1, 2, 13, 4, 6, 36, 37}, false, kInnerHost, kInnerHost, 0b00111, false, false},
    {Fut::Commod, "nf_", {8, 2, 3, 4, 10, 14, 13, 17, 1}, true, kInnerHost, kInnerHost, 0b00111, false, false},
    {Fut::Index, "znb_", {1, 8, 10, 11, 9, -1, -1, 6, 7}, true, kIndexHost, kIndexHost, 0b00001, false, false},
    {Fut::Us, "gb_", {1, 5, 6, 7, 26, 10, -1, 3, 3}, true, kUsHost, kUsHost, 0b11111, true, false},
    {Fut::UsIndex, "gb_$", {1, 5, 6, 7, 26, 10, -1, 3, 3}, true, kUsHost, kUsHost, 0b11111, true, false},
    {Fut::Forex, "fx_", {8, 5, 6, 7, 3, -1, -1, 17, 0}, false, kForexHost, kForexHost, 0b11111, false, true},
    {Fut::Dollar, "", {8, 5, 6, 7, 3, -1, -1, 10, 0}, false, kForexHost, kForexHost, 0b11111, false, true},
    {Fut::Hk, "rt_hk", {6, 2, 4, 5, 3, 12, -1, 17, 18}, true, kOpenHost, kPageHost, 0b00001, false, false},
    {Fut::Coin, "btc_", {8, 5, 6, 7, 3, -1, -1, 11, 0}, false, kOpenHost, kOpenHost, 0b11111, false, true},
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
