// Roll — 滚动窗目标 (Stat 二级逐日 Sum 的派生; Search 打分 / 因子表 score / Run 分年同一份)
//   一个固定持有期 h 上: score = 中位窗 mono (按所评方向) = 评估期上全部滚动窗的窗 mono 的中位
//     · 窗 mono  窗内各组 Σ group 对组号的 Spearman (Fold mono_of; 各组分母同为窗内行数, 不影响秩) —— 看全截面分层是否处处单调
//     · 滚动窗   窗长 W = round(D / kRollParts) 个交易日 (≥ 1; D = 评估期交易日数), 以每个交易日收尾一个窗 (满 W 日才计);
//                ok 行 < kRollMinRows 的窗不计. 中位压得住少数窗的极端行情
//     · 窗 = 逐日 Sum 的前缀之差 (组和) 与日净值 LS (Fold ls_days: 钱按平仓日) 的 Path 之差 (窗年化多空, 取各窗的中位; 只作展示)
//   【方向】Search 自动定向: 号 = 正向中位窗 mono 的号; 反向时组倒序 ⇒ 窗 mono 变号, 复利按定向后的逐日收益累积,
//     规范串加前导 '-' 落进 weights, Run 按它评一致.
#pragma once

#include "lib/factor/stat/Fold.hpp"
#include "lib/math/stat/Median.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <limits>
#include <span>
#include <vector>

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

struct Summary {
  HoldStat hold;
  Roll roll;
  int sign = 1;
};

// 前缀只留一个窗的组和与样本数。全期统计和窗年化共用定向后的日净值。
inline Summary summarize(std::span<const Sum> d, const rule::Hold &hd, bool orient = false, std::vector<double> *wins = nullptr) {
  Summary out;
  Roll &r = out.roll;
  r.win = roll_win(static_cast<int>(d.size()));
  const size_t W = static_cast<size_t>(r.win);
  if (wins)
    wins->assign(d.size(), std::numeric_limits<double>::quiet_NaN());
  struct Prefix {
    int n = 0;
    double group[kGroups] = {};
  };
  std::vector<Prefix> pre(W);
  std::vector<size_t> ends;
  ends.reserve(d.size());
  math::RunMedian<double> med;
  Sum sum;
  for (size_t b = 1; b <= d.size(); ++b) {
    sum.merge(d[b - 1]);
    Prefix &p = pre[b % W];
    const int n = sum.ok() - p.n;
    p.n = sum.ok();
    double group[kGroups];
    for (int k = 0; k < kGroups; ++k) {
      group[k] = sum.group[k] - p.group[k];
      p.group[k] = sum.group[k];
    }
    if (b < W || n < kRollMinRows)
      continue;
    const double w = mono_of(group, kGroups);
    ends.push_back(b);
    med.push(w);
    r.mean += w;
    if (wins)
      (*wins)[b - 1] = w;
  }
  r.n = static_cast<int>(ends.size());
  if (r.ok()) {
    r.med = med.mid();
    r.mean /= r.n;
    if (orient && r.med < 0) {
      out.sign = -1;
      sum = sum.reversed();
      r.med = -r.med, r.mean = -r.mean;
      if (wins)
        for (size_t b : ends)
          (*wins)[b - 1] = -(*wins)[b - 1];
    }
  }
  rule::Path path;
  path.pre.reserve(d.size() + 1);
  ls_days(d, hd, out.sign, [&](double x) { path.add(x); });
  out.hold = sum.finish(hd, path.pre.back());
  math::RunMedian<double> ann;
  for (size_t b : ends)
    ann.push(path.win(b - W, b).ann());
  if (r.ok())
    r.ann_med = ann.mid();
  return out;
}

// 打分 (Search 挑候选 / 因子表排序同一份): 定向后的中位窗 mono; 无窗 → −∞
inline double score_of(const Roll &r) { return r.ok() ? r.med : -std::numeric_limits<double>::infinity(); }

} // namespace factor::stat
