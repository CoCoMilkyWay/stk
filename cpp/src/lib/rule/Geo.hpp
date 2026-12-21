// 层几何 Geo: 一层 (L_1min / 分钟箱 n / 日) 只由三个数刻画 —— S = 每段 (交易日) 行数, N = 每行分钟数, M0 = 行 0 的末分钟
//   分钟号 = 时段表 (lib/rule/AClock.hpp) 自开盘集合竞价起去掉午休的分钟 (L_1min 行号 0..254), 行 t_seg 覆盖的最后一分钟 = minute(t_seg) = M0 + t_seg·N:
//     L_1min  S 255, N 1,   M0 0
//     分钟箱 n (kBinMinutes)  S = 1 + 240/n, N = n, M0 = 14 (首箱 = 09:15–09:30 集合竞价 15 分钟, 其后每箱 n 分钟)
//     日     S 1,   N 255, M0 254 (收盘行)
//   第四个数 D = 行 0 相对等距线的偏移 (层恒 0; 只有提频相位那一套 Lift::geo 的首行另落)
//   行的时刻: 首 begin_clock = 覆盖的第一分钟之首 ⇄ 末 end_clock = 末分钟之尾 (= bar 终点, 行的时刻标号; 日层 = 15:00)
//   S 两两不同, 故 S 唯一确定层 (geo_of). 算子 / 标签协议 (lib/rule/Label.hpp Hold) / 评估 / 引擎 / 特征时间索引 (features/schema/TimeIndex.hpp) 同一份
//
// 提频几何 Lift: 因子层 lv 在 L_1min 网格上逐分钟评的相位平面 (alpha/factors/Table.hpp【提频】)
//   层时间 u: lv 行 k 占 (k − 1, k], 行内按分钟均分; 相位 = u 的小数部分, 每 1/P 一个, P = lcm(首行分钟数, N);
//   相位平面 = [日][lv 行 k][相位 j][资产]: 行 (k, j) 在层时间 k − 1 + (j + 1)/P, 取不晚于它的末个整分钟 = 网格行 grid(k, j) (−1 = 前一交易日末行);
//     恰落整分钟的是真行 (每个网格分钟恰是一个真行: row_of), 落不到的是假行 (随该分钟 as-of); j = P − 1 恰是 lv 行末 = 原层的行;
//     相位 j 那一套 = 行末分钟为 grid(k, j) 的一套层几何 geo(j) (j = P − 1 即 lv); 行 (k, j) 的窗 (u − 1, u] = 网格行 (grid(k − 1, j), grid(k, j)]
//   等长层 (min / 15min / day) P = N, 每日 S·P = 255 行 = 网格 (flat: 相位平面即网格, 网格行 t 落相位 t mod P; min 层 P = 1 = 不提频);
//   分钟箱 5 / 30 / 60min 首箱 15 分钟: P = 15 / 30 / 60, 每日 735 / 270 / 300 行
#pragma once

#include "lib/base/os/HostDev.hpp"
#include "lib/rule/AClock.hpp"

#include <cassert>
#include <numeric>

namespace rule {

inline constexpr int kSegMax = aclock::span(aclock::kOpenCall) / 60;        // 一日分钟数 255 = 最大段长 (L_1min; GPU EXPAND 块容量 256 须盖住)
inline constexpr int kOpenBin = (aclock::kAmOpen - aclock::kOpenCall) / 60; // 分钟箱首箱 [09:15, 09:30) 的分钟数 15
inline constexpr int kBinMinutes[] = {5, 15, 30, 60};                       // 分钟箱层的箱长 (细 → 粗); 加层只改这一行与 kGeos
inline constexpr int kBinCount = static_cast<int>(sizeof(kBinMinutes) / sizeof(kBinMinutes[0]));

struct Geo {
  int S = 0, N = 0, M0 = 0;                                                                   // 每段行数 / 每行分钟数 / 行 0 的末分钟
  int D = 0;                                                                                  // 行 0 相对等距线的偏移 (层恒 0)
  HOST_DEV constexpr int minute(int t_seg) const { return M0 + t_seg * N + (t_seg ? 0 : D); } // 行 t_seg 的末分钟 (分钟号)
  constexpr int begin_clock(int t_seg) const { return aclock::unfold(60 * (t_seg ? minute(t_seg - 1) + 1 : 0), aclock::kOpenCall); }
  constexpr int end_clock(int t_seg) const { return aclock::unfold(60 * minute(t_seg), aclock::kOpenCall) + 60; }
  constexpr bool operator==(const Geo &) const = default;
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

// 提频几何 (文件头 Lift): 缺省 = 不提频 (P = 1)
struct Lift {
  Geo lv = kGeos[0];                                                                     // 因子层几何
  int P = 1;                                                                             // 相位数
  constexpr int R() const { return lv.S * P; }                                           // 相位平面每日行数
  constexpr bool flat() const { return R() == kSegMax; }                                 // 相位平面即网格
  constexpr int start(int k) const { return k ? lv.minute(k - 1) + 1 : 0; }              // lv 行 k 的首分钟
  constexpr int len(int k) const { return lv.minute(k) - start(k) + 1; }                 // lv 行 k 的分钟数
  constexpr int grid(int k, int j) const { return start(k) - 1 + (j + 1) * len(k) / P; } // 行 (k, j) 的网格行 (−1 = 前一交易日末行)
  constexpr int row(int m) const { return m <= lv.M0 ? 0 : (m - lv.M0 - 1) / lv.N + 1; } // 网格行 m 所在的 lv 行
  constexpr int row_of(int m) const {                                                    // 网格行 m 的真行 (日内 k · P + j)
    const int k = row(m);
    return k * P + (m - start(k) + 1) * P / len(k) - 1;
  }
  constexpr bool end(int m) const { return lv.minute(row(m)) == m; }                              // m 恰是 lv 行末
  constexpr int held(int m) const { return end(m) ? row(m) : row(m) - 1; }                        // m 时已收的末一根 lv 行 (−1 = 前一交易日末行)
  constexpr int look(int rows) const { return (rows + 1) * (len(0) > lv.N ? len(0) : lv.N) - 1; } // lv 行回看 → 网格行 (另加窗本身)
  constexpr Geo geo(int j) const {                                                                // 相位 j 那一套的层几何
    const int m1 = lv.S > 1 ? grid(1, j) - lv.N : grid(0, j);
    return {lv.S, lv.N, m1, grid(0, j) - m1};
  }
};
constexpr Lift lift_of(const Geo &lv) {
  Lift L{lv, 1};
  L.P = std::lcm(L.len(0), lv.N);
  return L;
}
constexpr bool lifts_consistent() {
  for (const Geo &g : kGeos) {
    const Lift L = lift_of(g);
    if (!(L.geo(L.P - 1) == g) || L.R() < kSegMax)
      return false;
    for (int m = 0; m < kSegMax; ++m) // 每个网格分钟恰落自己的真行
      if (const int r = L.row_of(m); L.grid(r / L.P, r % L.P) != m || L.end(m) != (r % L.P == L.P - 1))
        return false;
  }
  return true;
}
static_assert(lifts_consistent() && lift_of(kGeos[0]).P == 1 && lift_of(bin_geo(15)).flat() && lift_of(kGeos[kGeoCount - 1]).flat() && lift_of(bin_geo(5)).R() == 735 &&
                  lift_of(bin_geo(30)).R() == 270 && lift_of(bin_geo(60)).R() == 300,
              "提频几何: 相位 P − 1 即 lv, 每个网格分钟恰落一个真行; 等长层相位平面即网格");

} // namespace rule
