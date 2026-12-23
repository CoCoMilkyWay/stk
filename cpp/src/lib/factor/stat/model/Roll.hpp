#pragma once

#include <algorithm>
#include <cassert>
#include <cmath>
#include <limits>

namespace factor::stat {

inline constexpr const char *kTargetName = "mono";     // 窗目标名 (文案)
inline constexpr const char *kScoreName = "中位 mono"; // score 的名 (表头 / 图例)
inline constexpr int kRollParts = 10;                  // 滚动窗长 = 评估期交易日数 / kRollParts (10 年 → 1 年窗)
inline constexpr int kRollMinRows = 3;                 // 一个滚动窗至少的 ok 行数

// 评估期 days 个交易日上的窗长 (交易日)
inline int roll_win(int days) {
  assert(days >= 1);
  return std::max(1, static_cast<int>(std::lround(static_cast<double>(days) / kRollParts)));
}

// 滚动窗统计 (n = 0 → 无窗, 其余为 0)
struct Roll {
  int win = 0, n = 0;           // 窗长 (交易日) / 计入的窗数
  double med = 0.0, mean = 0.0; // 窗 mono 的中位 (= score) / 平均
  double ann_med = 0.0;         // 窗年化多空的中位
  bool ok() const { return n > 0; }
};

// 打分 (Search 挑候选 / 因子表排序同一份): 定向后的中位窗 mono; 无窗 → −∞
inline double score_of(const Roll &r) { return r.ok() ? r.med : -std::numeric_limits<double>::infinity(); }

} // namespace factor::stat
