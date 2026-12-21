#pragma once

// ============================================================================
// 成本模型的训练 (一个入口, 无超参): 本地逐笔日里抽样 (alpha/cost/Sample.hpp, 缓存) → 事前输入 + 目标 → 留出最后一年评估 → 全样本拟合
// ============================================================================
//   输入 (alpha/cost/Model.hpp day_of ⇄ row_of): all.bar 特征库 (须已落到样本日) 的前一交易日 L_1day 行 + 全市场 market ⇄ 样本时刻 as-of 的 L_1min 行 (level_asof); 与因子评估装载同一份.
//     涨跌停 (前一交易日 L_1day 的 lim_up / lim_dn = 当日适用) 只作目标: 全簿吃不完的余额按涨跌停价成交
//   目标: c = 吃 Q 的均价相对中间价的偏离, h = 一档价差 / 2, e = clamp(c − h, 0, kCap); 两侧都有挂单且输入可用的样本才进
//   观测数: 至多 kKeep 条 (按 (日, 资产, 时刻) 哈希定抽); 每次拟合至多 kFitRows 条 (学习曲线 2 万条即收敛)
//   进度 p: Loading (样本日, 读缓存或还原盘口 + 读分钟 K) → Running (两次拟合: 留出评估 / 全样本); cancel 置位 → 弃, 返回无
// ============================================================================

#include "alpha/cost/Model.hpp"
#include "base/thread/Progress.hpp"

#include <atomic>
#include <cstddef>
#include <optional>

namespace alpha::cost {

inline constexpr std::size_t kKeep = 1'200'000;
inline constexpr std::size_t kFitRows = 500'000;

std::optional<Model> train(base::Progress &p, const std::atomic<bool> &cancel);

} // namespace alpha::cost
