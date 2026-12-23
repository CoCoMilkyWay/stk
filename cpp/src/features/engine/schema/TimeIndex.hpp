#pragma once

#include "lib/rule/AClock.hpp"
#include "lib/rule/Geo.hpp" // 分钟号 / 分钟箱长 / 行的时刻 (层几何同一份)
#include <array>
#include <cstddef>

namespace features {

// ============================================================================
// 时间索引: 时刻 Clock (当日秒) ↔ L_sec (秒) ↔ L_1min (分钟) → 分钟箱 (n 分钟, n ∈ kBinLens); L_1day (日) 一日一行 = 收盘
// ============================================================================
// L_sec = 时段表 (lib/rule/AClock.hpp) 自开盘集合竞价起去掉午休的折叠 (fold ⇄ unfold); 分钟 / 分钟箱 = 层几何 (lib/rule/Geo.hpp) 的分钟号 / 行:
//
//   时段       时钟时间         分钟数    秒数      L_sec 范围        L_1min 范围     5 / 15 / 30 / 60 分钟箱范围
//   ──────────────────────────────────────────────────────────────────────────────────────────
//   上午       09:15 - 11:30    135 min   8100 s    [0, 8099]      [0, 134]       [0, 24] / [0, 8] / [0, 4] / [0, 2]
//   午休       11:30 - 13:00    (非交易, Clock 映射到 8100)
//   下午       13:00 - 15:00    120 min   7200 s    [8100, 15299]  [135, 254]     [25, 48] / [9, 16] / [5, 8] / [3, 4]
//   ──────────────────────────────────────────────────────────────────────────────────────────
//   合计                        255 min   15300 s                                 49 / 17 / 9 / 5 箱
//
// n 分钟箱 k 按收盘时刻标 (09:30, 09:30 + n, ..., 11:30, 13:00 + n, ..., 15:00):
//   首箱 k=0 = [09:15, 09:30) 15 分钟 (集合竞价段, 各 n 同一首箱), 其余 [09:30, 11:30) + [13:00, 15:00) 各 n 分钟;
//   午休前后恰好对齐 (120 % n == 0), 箱 k 末分钟 = n·k + 14 (统一式, k=0 亦然).
//
// 命名规则: X_to_Y (X / Y = clock / 层名 L_*). 落盘 T 维 = k*Rows (多一行哨兵).

inline constexpr size_t kMorningSecs = rule::aclock::kAmClose - rule::aclock::kOpenCall; // 8100, 也是下午 L_sec 起点
inline constexpr size_t kTradeSecsPerDay = rule::aclock::span(rule::aclock::kOpenCall);  // 15300
inline constexpr size_t kMorningMinutes = kMorningSecs / 60;                             // 135
inline constexpr size_t kTradeMinutesPerDay = rule::kSegMax;                             // 255
inline constexpr size_t kOpenBinMinutes = rule::kOpenBin;                                // 15: 分钟箱首箱 [09:15, 09:30)

inline constexpr std::array<size_t, rule::kBinCount> kBinLens = [] { // 分钟箱层的箱长 (细 → 粗, 与 FeatureLevel L_5min.. 同序)
  std::array<size_t, rule::kBinCount> a{};
  for (int i = 0; i < rule::kBinCount; ++i)
    a[static_cast<size_t>(i)] = static_cast<size_t>(rule::kBinMinutes[i]);
  return a;
}();
inline constexpr size_t kBinLevels = kBinLens.size();
inline constexpr size_t bins_per_day(size_t n) { return static_cast<size_t>(rule::bin_geo(static_cast<int>(n)).S); }

inline constexpr size_t kLSecRows = kTradeSecsPerDay + 1;     // 15301
inline constexpr size_t kL1minRows = kTradeMinutesPerDay + 1; // 256
inline constexpr size_t kL1dayRows = 1 + 1;                   // 2
inline constexpr size_t bin_rows(size_t n) { return bins_per_day(n) + 1; }

// 时刻 → L_sec: 分钟起点按时段折叠, 分内秒照加 (盘前 / 午休的分内秒不钳); 收盘集合竞价起 → 盘后哨兵 15299
// 09:15:00→0, 11:29:59→8099, 13:00:00→8100, 14:56:59→15119, 14:57:00→15299
inline constexpr size_t clock_to_L_sec(int clock) {
  const int s = clock % 60, m0 = clock - s;
  return m0 >= rule::aclock::kCloseCall ? kTradeSecsPerDay - 1 : static_cast<size_t>(rule::aclock::fold(m0, rule::aclock::kOpenCall) + s);
}

// 0→0, 59→0, 60→1, 8099→134, 8100→135, 15299→254
inline constexpr size_t L_sec_to_L_1min(size_t t_sec) {
  return t_sec < kMorningSecs ? t_sec / 60 : kMorningMinutes + (t_sec - kMorningSecs) / 60;
}

// 分钟起始秒: 0→0, 134→8040, 135→8100, 254→15240
inline constexpr size_t L_1min_to_L_sec(size_t t_min) {
  return t_min < kMorningMinutes ? t_min * 60 : kMorningSecs + (t_min - kMorningMinutes) * 60;
}

// 0→09:15:00, 8099→11:29:59, 8100→13:00:00, 15299→14:59:59
inline constexpr int L_sec_to_clock(size_t t_sec) { return rule::aclock::unfold(static_cast<int>(t_sec), rule::aclock::kOpenCall); }

// 分钟起点: 0→09:15, 134→11:29, 135→13:00, 254→14:59
inline constexpr int L_1min_to_clock(size_t t_min) { return L_sec_to_clock(L_1min_to_L_sec(t_min)); }
// 分钟终点 (= bar 终点, 行的时刻标号): 0→09:16, 134→11:30, 135→13:01, 254→15:00
inline constexpr int L_1min_end_clock(size_t t_min) { return rule::kGeos[0].end_clock(static_cast<int>(t_min)); }

// 分钟 → 所在 n 分钟箱 (n = 10 例): 0..14→0, 15..24→1, 134→12, 135→13, 254→24
inline constexpr size_t L_1min_to_bin(size_t n, size_t t_min) {
  return t_min < kOpenBinMinutes ? 0 : 1 + (t_min - kOpenBinMinutes) / n;
}

// 箱末分钟 (该箱的结算分钟; n = 10 例): 0→14, 1→24, 12→134, 13→144, 24→254
inline constexpr size_t bin_last_min(size_t n, size_t k) { return k * n + kOpenBinMinutes - 1; }

// 箱收盘时刻 (箱标签; n = 10 例): 0→09:30, 12→11:30, 13→13:10, 24→15:00
inline constexpr int bin_to_clock(size_t n, size_t k) { return L_1min_end_clock(bin_last_min(n, k)); }

static_assert(clock_to_L_sec(rule::aclock::kOpenCall) == 0);
static_assert(clock_to_L_sec(rule::aclock::kAmClose - 1) == 8099);
static_assert(clock_to_L_sec(rule::aclock::kPmOpen) == 8100);
static_assert(clock_to_L_sec(rule::aclock::kCloseCall - 1) == 15299 - 180);
static_assert(clock_to_L_sec(rule::aclock::kClose - 1) == 15299);
static_assert(L_sec_to_L_1min(8099) == 134 && L_sec_to_L_1min(8100) == 135 && L_sec_to_L_1min(15299) == 254);
static_assert(L_1min_to_L_sec(135) == 8100 && L_1min_to_L_sec(254) == 15240);
static_assert(L_sec_to_clock(15299) == rule::aclock::kClose - 1 && L_1min_to_clock(kMorningMinutes) == rule::aclock::kPmOpen);
static_assert(L_1min_end_clock(kMorningMinutes - 1) == rule::aclock::kAmClose && L_1min_end_clock(kTradeMinutesPerDay - 1) == rule::aclock::kClose);
static_assert(bins_per_day(5) == 49 && bins_per_day(15) == 17 && bins_per_day(30) == 9 && bins_per_day(60) == 5);
constexpr bool bins_consistent() {
  for (const size_t n : kBinLens) {
    const size_t K = bins_per_day(n);
    if (L_1min_to_bin(n, 0) != 0 || L_1min_to_bin(n, kOpenBinMinutes - 1) != 0 || L_1min_to_bin(n, kOpenBinMinutes) != 1 ||
        L_1min_to_bin(n, kTradeMinutesPerDay - 1) != K - 1 || bin_last_min(n, K - 1) != kTradeMinutesPerDay - 1 ||
        L_1min_to_bin(n, kMorningMinutes) != L_1min_to_bin(n, kMorningMinutes - 1) + 1)
      return false;
    for (size_t k = 0; k < K; ++k)
      if (L_1min_to_bin(n, bin_last_min(n, k)) != k || (k + 1 < K && L_1min_to_bin(n, bin_last_min(n, k) + 1) != k + 1))
        return false;
  }
  return true;
}
static_assert(bins_consistent(), "L_1min_to_bin / bin_last_min 互逆, 首末箱与午休对齐");
static_assert(bin_to_clock(10, 0) == rule::aclock::kAmOpen && bin_to_clock(10, 13) == rule::aclock::at(13, 10) && bin_to_clock(10, 24) == rule::aclock::kClose);
static_assert(bin_to_clock(60, 2) == rule::aclock::kAmClose && bin_to_clock(60, 3) == rule::aclock::at(14, 0));

} // namespace features
