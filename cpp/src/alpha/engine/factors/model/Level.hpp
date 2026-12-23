#pragma once

#include "features/engine/schema/Levels.hpp"
#include "lib/rule/Geo.hpp"
#include "lib/rule/Label.hpp"
#include <array>
#include <cassert>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace alpha::factors {

// ---- 因子层 (唯一真相 FACTOR_LEVELS: 加层只加一行) ↔ 网格层 / 因子子目录 / K 线列 ----
//   因子层 = 网格 (行 / d 的单位) = 所用特征的最细层; 因子基只按层分 (output/alpha/factors/<层>/, 各池共享), 权重按池 × 层 (output/alpha/weights/<池>/<层>/; 任何池都能用任何层).
//   标签库 (门控 ts / cs_valid + 标签 + K 线, 恒取网格层本层列, 同行) = 因子池的 Bar 库 (label_lib); 截面 = 该库 cs_valid
//   (all: 当日活跃; 子池: 当日成员 = all Bar 库选股表在 D 之前调仓行选出的).
//   特征叶写全名 档.层.列 (kLevelToken): bar.* / lob.* = 因子池的 Bar / Lob 库; 叶可来自任意不细于网格的层 (level_asof 投影).
//   成本: 各层都有全部金额段; 冲击平面 = 成本模型 (alpha/engine/cost/Model.hpp) 逐格现算, 输入 = 标签库 (Bar) 的前一交易日 L_1day 列 ⇄ L_1min 列按本层行 as-of
//   评估期 = 标签库 + 所用库 落盘日的交集的最近 N 年 (FactorScope::years; 不看 config 区间)
//   层间的差别全在表里 (网格层 / 名; K 线列名式随网格层 kline_code); 层几何 Geo 由网格层定 (行数 = level_valid_rows, 行末分钟与 level_end_sec 对账),
//   服务 / 装载 / UI 不按层分支
// 档 → 库 (因子池 pool 下): 各档列在 pool 的该档库 (lib_id). 叶 / 门控 / 标签 / 成本 / K 线 / 日频原料同一条
inline features::LibId label_lib(features::PoolId pool) { return features::lib_id(pool, features::TierId::Bar); } // 标签库 = 因子池的 Bar 库
// 因子层下标 (kFactorLevels, 细 → 粗; 与 PoolId / TierId 对仗)
using FactorLevelId = uint8_t;
struct FactorLevel {
  FactorLevelId id = 0;
  size_t level = 0;                                             // 网格层 (FeatureLevel)
  const char *name = "";                                        // 子目录名 / UI 名
  int seg = 0;                                                  // 每日行数 (= level_valid_rows(level) = Geo::S)
  constexpr rule::Geo geo() const { return rule::geo_of(seg); } // 层几何 (lib/rule/Geo.hpp)
};
#define FACTOR_LEVELS(X)        \
  X(features::L_1min, "min")    \
  X(features::L_5min, "5min")   \
  X(features::L_15min, "15min") \
  X(features::L_30min, "30min") \
  X(features::L_60min, "60min") \
  X(features::L_1day, "day")
#define FACTOR_LEVEL_ROW(level, name) FactorLevel{0, level, name, static_cast<int>(features::level_valid_rows(level))},
inline constexpr auto kFactorLevels = [] {
  std::array a{FACTOR_LEVELS(FACTOR_LEVEL_ROW)};
  for (size_t i = 0; i < a.size(); ++i)
    a[i].id = static_cast<FactorLevelId>(i);
  return a;
}();
#undef FACTOR_LEVEL_ROW
inline constexpr size_t kFactorLevelCount = kFactorLevels.size();
// 整数下标 i 的因子层 (作用域 / 界面里的 int 下标; 越界 → assert)
inline constexpr FactorLevelId factor_level_id(int i) {
  assert(i >= 0 && static_cast<size_t>(i) < kFactorLevelCount);
  return static_cast<FactorLevelId>(i);
}
inline constexpr const FactorLevel &factor_level(FactorLevelId lv) {
  assert(lv < kFactorLevelCount);
  return kFactorLevels[lv];
}
// 网格层 level 的因子层 (不在表里 → assert)
inline constexpr FactorLevelId factor_level_of(size_t level) {
  for (const FactorLevel &l : kFactorLevels)
    if (l.level == level)
      return l.id;
  assert(false && "网格层不是因子层");
  return 0;
}
FactorLevelId factor_level_of(std::string_view name); // name (FactorLevel::name) 不在表里 → assert
// 按因子层下标的数组 (与 PerTier / PerLib 对仗)
template <class X>
struct PerFactorLevel {
  std::array<X, kFactorLevelCount> v{};
  constexpr X &operator[](FactorLevelId l) { return v[l]; }
  constexpr const X &operator[](FactorLevelId l) const { return v[l]; }
};
// 叶名里的层段 (档.层.列 的中段) = kLevelToken (features/engine/schema/Levels.hpp, ALL_LEVELS 表), 下标 = FeatureLevel
// 持有期在因子层 lv 上的开 / 清仓 = lib/rule/Label.hpp【协议表 1】的一行: 各一个 时点 @ 价 (UI 凡显示开关仓处同一份; 由层表 + Geo 推, 不按层分支)
struct HoldPoint {
  std::string at, price;
};
struct HoldPts {
  HoldPoint open, close;
};
HoldPts hold_pts(rule::HoldId hold, FactorLevelId lv);
std::string hold_desc(rule::HoldId hold, FactorLevelId lv); // "开仓: C(层) @ 价, 清仓: 点 @ 价"
std::vector<std::string> row_clocks(FactorLevelId lv);      // [seg] 各行的行末时刻 HH:MM (日层 = 15:00)

} // namespace alpha::factors
