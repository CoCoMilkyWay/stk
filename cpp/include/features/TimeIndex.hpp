#pragma once

#include "rule/AClock.hpp"
#include "rule/Geo.hpp" // 分钟号 / 分钟箱长 / 行的时刻 (层几何同一份)
#include <array>
#include <cstddef>

namespace features {

// ============================================================================
// 时间索引: 时刻 Clock (当日秒) ↔ L_sec (秒) ↔ L_1min (分钟) → 分钟箱 (n 分钟, n ∈ BIN_MINUTES); L_1day (日) 一日一行 = 收盘
// ============================================================================
// L_sec = 时段表 (rule/AClock.hpp) 自开盘集合竞价起去掉午休的折叠 (fold ⇄ unfold); 分钟 / 分钟箱 = 层几何 (rule/Geo.hpp) 的分钟号 / 行:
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
// 命名规则: X_to_Y. 落盘 T 维 = *_ROWS (多一行哨兵).

constexpr size_t MORNING_SECONDS = rule::aclock::kAmClose - rule::aclock::kOpenCall;  // 8100, 也是下午 L_sec 起点
constexpr size_t TRADE_SECONDS_PER_DAY = rule::aclock::span(rule::aclock::kOpenCall); // 15300
constexpr size_t MORNING_MINUTES = MORNING_SECONDS / 60;                              // 135
constexpr size_t TRADE_MINUTES_PER_DAY = rule::kSegMax;                               // 255
constexpr size_t OPEN_BIN_MINUTES = rule::kOpenBin;                                   // 15: 分钟箱首箱 [09:15, 09:30)

inline constexpr std::array<size_t, rule::kBinCount> BIN_MINUTES = [] { // 分钟箱层的箱长 (细 → 粗, 与 FeatureLevel L_5min.. 同序)
  std::array<size_t, rule::kBinCount> a{};
  for (int i = 0; i < rule::kBinCount; ++i)
    a[static_cast<size_t>(i)] = static_cast<size_t>(rule::kBinMinutes[i]);
  return a;
}();
inline constexpr size_t BIN_COUNT = BIN_MINUTES.size();
inline constexpr size_t bins_per_day(size_t n) { return static_cast<size_t>(rule::bin_geo(static_cast<int>(n)).S); }

constexpr size_t L_SEC_ROWS = TRADE_SECONDS_PER_DAY + 1;  // 15301
constexpr size_t L_1MIN_ROWS = TRADE_MINUTES_PER_DAY + 1; // 256
constexpr size_t L_1DAY_ROWS = 1 + 1;                     // 2
inline constexpr size_t bin_rows(size_t n) { return bins_per_day(n) + 1; }

// 时刻 → L_sec: 分钟起点按时段折叠, 分内秒照加 (盘前 / 午休的分内秒不钳); 收盘集合竞价起 → 盘后哨兵 15299
// 09:15:00→0, 11:29:59→8099, 13:00:00→8100, 14:56:59→15119, 14:57:00→15299
inline constexpr size_t Clock_to_L_sec(int clock) {
  const int s = clock % 60, m0 = clock - s;
  return m0 >= rule::aclock::kCloseCall ? TRADE_SECONDS_PER_DAY - 1 : static_cast<size_t>(rule::aclock::fold(m0, rule::aclock::kOpenCall) + s);
}

// 0→0, 59→0, 60→1, 8099→134, 8100→135, 15299→254
inline constexpr size_t L_sec_to_L_1min(size_t t_sec) {
  return t_sec < MORNING_SECONDS ? t_sec / 60 : MORNING_MINUTES + (t_sec - MORNING_SECONDS) / 60;
}

// 分钟起始秒: 0→0, 134→8040, 135→8100, 254→15240
inline constexpr size_t L_1min_to_L_sec(size_t t_min) {
  return t_min < MORNING_MINUTES ? t_min * 60 : MORNING_SECONDS + (t_min - MORNING_MINUTES) * 60;
}

// 0→09:15:00, 8099→11:29:59, 8100→13:00:00, 15299→14:59:59
inline constexpr int L_sec_to_Clock(size_t t_sec) { return rule::aclock::unfold(static_cast<int>(t_sec), rule::aclock::kOpenCall); }

// 分钟起点: 0→09:15, 134→11:29, 135→13:00, 254→14:59
inline constexpr int L_1min_to_Clock(size_t t_min) { return L_sec_to_Clock(L_1min_to_L_sec(t_min)); }
// 分钟终点 (= bar 终点, 行的时刻标号): 0→09:16, 134→11:30, 135→13:01, 254→15:00
inline constexpr int L_1min_end_Clock(size_t t_min) { return rule::kGeos[0].end_clock(static_cast<int>(t_min)); }

// 分钟 → 所在 n 分钟箱 (n = 10 例): 0..14→0, 15..24→1, 134→12, 135→13, 254→24
inline constexpr size_t L_1min_to_bin(size_t n, size_t t_min) {
  return t_min < OPEN_BIN_MINUTES ? 0 : 1 + (t_min - OPEN_BIN_MINUTES) / n;
}

// 箱末分钟 (该箱的结算分钟; n = 10 例): 0→14, 1→24, 12→134, 13→144, 24→254
inline constexpr size_t bin_last_min(size_t n, size_t k) { return k * n + OPEN_BIN_MINUTES - 1; }

// 箱收盘时刻 (箱标签; n = 10 例): 0→09:30, 12→11:30, 13→13:10, 24→15:00
inline constexpr int bin_to_Clock(size_t n, size_t k) { return L_1min_end_Clock(bin_last_min(n, k)); }

static_assert(Clock_to_L_sec(rule::aclock::kOpenCall) == 0);
static_assert(Clock_to_L_sec(rule::aclock::kAmClose - 1) == 8099);
static_assert(Clock_to_L_sec(rule::aclock::kPmOpen) == 8100);
static_assert(Clock_to_L_sec(rule::aclock::kCloseCall - 1) == 15299 - 180);
static_assert(Clock_to_L_sec(rule::aclock::kClose - 1) == 15299);
static_assert(L_sec_to_L_1min(8099) == 134 && L_sec_to_L_1min(8100) == 135 && L_sec_to_L_1min(15299) == 254);
static_assert(L_1min_to_L_sec(135) == 8100 && L_1min_to_L_sec(254) == 15240);
static_assert(L_sec_to_Clock(15299) == rule::aclock::kClose - 1 && L_1min_to_Clock(MORNING_MINUTES) == rule::aclock::kPmOpen);
static_assert(L_1min_end_Clock(MORNING_MINUTES - 1) == rule::aclock::kAmClose && L_1min_end_Clock(TRADE_MINUTES_PER_DAY - 1) == rule::aclock::kClose);
static_assert(bins_per_day(5) == 49 && bins_per_day(15) == 17 && bins_per_day(30) == 9 && bins_per_day(60) == 5);
constexpr bool bins_consistent() {
  for (const size_t n : BIN_MINUTES) {
    const size_t K = bins_per_day(n);
    if (L_1min_to_bin(n, 0) != 0 || L_1min_to_bin(n, OPEN_BIN_MINUTES - 1) != 0 || L_1min_to_bin(n, OPEN_BIN_MINUTES) != 1 ||
        L_1min_to_bin(n, TRADE_MINUTES_PER_DAY - 1) != K - 1 || bin_last_min(n, K - 1) != TRADE_MINUTES_PER_DAY - 1 ||
        L_1min_to_bin(n, MORNING_MINUTES) != L_1min_to_bin(n, MORNING_MINUTES - 1) + 1)
      return false;
    for (size_t k = 0; k < K; ++k)
      if (L_1min_to_bin(n, bin_last_min(n, k)) != k || (k + 1 < K && L_1min_to_bin(n, bin_last_min(n, k) + 1) != k + 1))
        return false;
  }
  return true;
}
static_assert(bins_consistent(), "L_1min_to_bin / bin_last_min 互逆, 首末箱与午休对齐");
static_assert(bin_to_Clock(10, 0) == rule::aclock::kAmOpen && bin_to_Clock(10, 13) == rule::aclock::at(13, 10) && bin_to_Clock(10, 24) == rule::aclock::kClose);
static_assert(bin_to_Clock(60, 2) == rule::aclock::kAmClose && bin_to_Clock(60, 3) == rule::aclock::at(14, 0));

} // namespace features
