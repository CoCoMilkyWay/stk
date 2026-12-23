// 层几何 Geo: 一层 (L_1min / 分钟箱 n / 日) 只由三个数刻画 —— S = 每段 (交易日) 行数, N = 每行分钟数, M0 = 行 0 的末分钟
//   分钟号 = 时段表 (lib/rule/AClock.hpp) 自开盘集合竞价起去掉午休的分钟 (L_1min 行号 0..254), 行 t_seg 覆盖的最后一分钟 = minute(t_seg) = M0 + t_seg·N:
//     L_1min  S 255, N 1,   M0 0
//     分钟箱 n (kBinMinutes)  S = 1 + 240/n, N = n, M0 = 14 (首箱 = 09:15–09:30 集合竞价 15 分钟, 其后每箱 n 分钟)
//     日     S 1,   N 255, M0 254 (收盘行)
//   行的时刻: 首 begin_clock = 覆盖的第一分钟之首 ⇄ 末 end_clock = 末分钟之尾 (= bar 终点, 行的时刻标号; 日层 = 15:00)
//   S 两两不同, 故 S 唯一确定层 (geo_of). 算子 / 标签协议 (lib/rule/Label.hpp Hold) / 评估 / 引擎 / 特征时间索引 (features/engine/schema/TimeIndex.hpp) 同一份
#pragma once

#include "lib/base/os/HostDev.hpp"
#include "lib/rule/AClock.hpp"

#include <cassert>
#include <numeric>

namespace rule {

// 步长至少 want，与每日行数互素，避免抽样锁在固定几个时段。
template <class I>
constexpr I row_step(I want, I rows) {
  assert(rows > 0);
  I step = want > 0 ? want : 1;
  while (std::gcd(step, rows) != 1)
    ++step;
  return step;
}
static_assert(row_step(6, 255) == 7 && row_step(0, 1) == 1);

inline constexpr int kSegMax = aclock::span(aclock::kOpenCall) / 60;        // 一日分钟数 255 = 最大段长 (L_1min; GPU EXPAND 块容量 256 须盖住)
inline constexpr int kOpenBin = (aclock::kAmOpen - aclock::kOpenCall) / 60; // 分钟箱首箱 [09:15, 09:30) 的分钟数 15
inline constexpr int kBinMinutes[] = {5, 15, 30, 60};                       // 分钟箱层的箱长 (细 → 粗); 加层只改这一行与 kGeos
inline constexpr int kBinCount = static_cast<int>(sizeof(kBinMinutes) / sizeof(kBinMinutes[0]));

struct Geo {
  int S = 0, N = 0, M0 = 0;                                                 // 每段行数 / 每行分钟数 / 行 0 的末分钟
  HOST_DEV constexpr int minute(int t_seg) const { return M0 + t_seg * N; } // 行 t_seg 的末分钟 (分钟号)
  constexpr int begin_clock(int t_seg) const { return aclock::unfold(60 * (t_seg ? minute(t_seg - 1) + 1 : 0), aclock::kOpenCall); }
  constexpr int end_clock(int t_seg) const { return aclock::unfold(60 * minute(t_seg), aclock::kOpenCall) + 60; }
};
constexpr Geo bin_geo(int n) { return {1 + (kSegMax - kOpenBin) / n, n, kOpenBin - 1}; }
// 全部层, 细 → 粗
inline constexpr Geo kGeos[] = {{kSegMax, 1, 0}, bin_geo(kBinMinutes[0]), bin_geo(kBinMinutes[1]), bin_geo(kBinMinutes[2]), bin_geo(kBinMinutes[3]), {1, kSegMax, kSegMax - 1}};
inline constexpr int kGeoCount = static_cast<int>(sizeof(kGeos) / sizeof(kGeos[0]));
static_assert(kGeoCount == kBinCount + 2, "kGeos = L_1min + 各分钟箱 + 日");
constexpr bool geos_consistent() {
  for (int i = 0; i < kGeoCount; ++i) {
    const Geo &g = kGeos[i];
    if (g.S < 1 || g.S > kSegMax || g.minute(g.S - 1) != kSegMax - 1 || g.end_clock(g.S - 1) != aclock::kClose) // 末行 = 收盘分钟 254
      return false;
    for (int j = 0; j < i; ++j)
      if (kGeos[j].S == g.S)
        return false;
  }
  for (const int n : kBinMinutes) // 箱与午休 / 收盘对齐
    if ((aclock::kAmClose - aclock::kAmOpen) / 60 % n || (aclock::kClose - aclock::kPmOpen) / 60 % n)
      return false;
  return true;
}
static_assert(geos_consistent(), "层几何: S 须两两不同且 ∈ [1, kSegMax], 末行末分钟 = 254 (15:00), 箱与午休 / 收盘对齐");
static_assert(kSegMax == 255 && kOpenBin == 15 && bin_geo(5).S == 49 && bin_geo(60).end_clock(1) == aclock::at(10, 30) && bin_geo(60).end_clock(2) == aclock::kAmClose &&
              bin_geo(60).begin_clock(3) == aclock::kPmOpen && bin_geo(5).begin_clock(0) == aclock::kOpenCall);
constexpr bool is_seg(int S) {
  for (const Geo &g : kGeos)
    if (g.S == S)
      return true;
  return false;
}
constexpr int geo_index(int S) {
  for (int i = 0; i < kGeoCount; ++i)
    if (kGeos[i].S == S)
      return i;
  assert(false && "seg 不是任何层的每日行数 (kGeos)");
  return 0;
}
constexpr Geo geo_of(int S) { return kGeos[geo_index(S)]; }

} // namespace rule
