#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// 通用日期工具: Ymd / Ym 与 std::chrono::sys_days 互转 + 日历日运算 + 日轴查询. 业务无关.
namespace base {

// ============================================================================
// 日期的唯一内部表示: Ymd = int32 YYYYMMDD, Ym = int32 YYYYMM; 0 = 缺失.
// 整数序 = 时间序, 可直接比较 / 排序 / 作下标键; 拆字段只经 year_of / month_of / mday_of. 字符串只在边界 (SQL / 路径 / API / UI) 生成:
//   dense "YYYYMMDD" · dash "YYYY-MM-DD" · slash "YYYY/MM/DD" · dash_ym "YYYY-MM" (图表刻度的短写 YY/MM/DD 见 shared/gui/chart/DayAxis.hpp ymd_text)
// ============================================================================
using Ymd = std::int32_t;
using Ym = std::int32_t;

Ymd today_ymd(); // 本地时间

// 本地时刻: 日 + 当日秒
struct Local {
  Ymd date = 0;
  int sec = 0;
};
Local local_at(std::time_t t);
Local local_now();

std::chrono::sys_days to_days(Ymd d); // d > 0
Ymd from_days(std::chrono::sys_days d);
Ymd add_days(Ymd d, int n);
int weekday_of(Ymd d); // Mon=0 .. Sun=6

constexpr int year_of(Ymd d) { return d / 10000; }
constexpr int month_of(Ymd d) { return d / 100 % 100; } // 1..12
constexpr int mday_of(Ymd d) { return d % 100; }        // 1..31
// [lo, hi] 的整月数: 年月差, 末日的日 < 首日的日 少算一月
constexpr int months_full(Ymd lo, Ymd hi) { return (year_of(hi) - year_of(lo)) * 12 + month_of(hi) - month_of(lo) - (mday_of(hi) < mday_of(lo) ? 1 : 0); }

constexpr Ym ym_of(Ymd d) { return d / 100; }
constexpr Ymd first_day(Ym m) { return m * 100 + 1; }
Ymd last_day(Ym m);
constexpr Ym next_ym(Ym m) { return m % 100 == 12 ? (m / 100 + 1) * 100 + 1 : m + 1; }

std::string dense(Ymd d);  // 0 → ""
std::string dash(Ymd d);   // 0 → ""
std::string slash(Ymd d);  // "YYYY/MM/DD" (按日分层的目录); 0 → assert
std::string dash_ym(Ym m); // 0 → ""
std::string hms(int sec);  // 当日秒 → "HH:MM:SS"; < 0 → "—"
std::string hm(int min);   // 当日分 → "HH:MM"; < 0 → "—"

// "YYYYMMDD" / "YYYY-MM-DD" → Ymd; 其余 → 0
Ymd parse_ymd(std::string_view s);
// "YYYY-MM" → Ym; 其余 → 0
Ym parse_ym(std::string_view s);

// [ym_of(lo), ym_of(hi)] 覆盖的月份, 升序 (lo > hi → 空)
std::vector<Ym> months_between(Ymd lo, Ymd hi);

// ============================================================================
// 日轴 = 升序 Ymd 序列 (交易日历 / 库日期轴 / 日脊 …) 上的查询, 全仓唯一. 两个切点 (∈ [0, n]) 生出其余各问:
//   lower(d) = #{< d} = 首个 ≥ d 的下标 · upper(d) = #{≤ d} = 首个 > d 的下标 · index(d) = 恰为 d 的下标 (无 → n)
//   早于 d 的末日 = lower − 1 · 不晚于 d 的末日 = upper − 1 · [lo, hi] = [lower(lo), upper(hi))
// ============================================================================
inline std::size_t lower(std::span<const Ymd> a, Ymd d) { return static_cast<std::size_t>(std::ranges::lower_bound(a, d) - a.begin()); }
inline std::size_t upper(std::span<const Ymd> a, Ymd d) { return static_cast<std::size_t>(std::ranges::upper_bound(a, d) - a.begin()); }
inline std::size_t index(std::span<const Ymd> a, Ymd d) {
  const std::size_t i = lower(a, d);
  return i < a.size() && a[i] == d ? i : a.size();
}

} // namespace base
