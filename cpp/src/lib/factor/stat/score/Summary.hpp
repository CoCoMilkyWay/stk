// Roll — 滚动窗目标 (Stat 二级逐日 Sum 的派生; Search 打分 / 因子表 score / Run 分年同一份)
//   一个固定持有期 h 上: score = 中位窗 mono (按所评方向) = 评估期上全部滚动窗的窗 mono 的中位
//     · 窗 mono  窗内各组 Σ group 对组号的 Spearman (Fold mono_of; 各组分母同为窗内行数, 不影响秩) —— 看全截面分层是否处处单调
//     · 滚动窗   窗长 W = round(D / kRollParts) 个交易日 (≥ 1; D = 评估期交易日数), 以每个交易日收尾一个窗 (满 W 日才计);
//                ok 行 < kRollMinRows 的窗不计. 中位压得住少数窗的极端行情
//     · 窗 = 逐日 Sum 的前缀之差 (组和) 与日净值 LS (Fold ls_days: 钱按平仓日) 的 Path 之差 (窗年化多空, 取各窗的中位; 只作展示)
//   【方向】Search 自动定向: 号 = 正向中位窗 mono 的号; 反向时组倒序 ⇒ 窗 mono 变号, 复利按定向后的逐日收益累积,
//     规范串加前导 '-' 落进 weights, Run 按它评一致.
#pragma once

#include "lib/factor/stat/model/Roll.hpp"
#include "lib/factor/stat/reduce/Fold.hpp"
#include <span>
#include <vector>

namespace factor::stat {

struct Summary {
  HoldStat hold;
  Roll roll;
  int sign = 1;
};

// 前缀只留一个窗的组和与样本数。全期统计和窗年化共用定向后的日净值。
Summary summarize(std::span<const Sum> d, const rule::Hold &hd, bool orient = false, std::vector<double> *wins = nullptr);

} // namespace factor::stat
