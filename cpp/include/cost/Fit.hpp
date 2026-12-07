#pragma once

// ============================================================================
// 成本模型的训练 (一个入口, 无超参): 本地逐笔日里抽样 (cost/Sample.hpp, 缓存) → 事前输入 + 目标 → 留出最后一年评估 → 全样本拟合
// ============================================================================
//   输入 (cost/Model.hpp Input): 日线 cn_stock_real_bar1d 的前 20 日 (成交额 / 高低 / 笔数) + 前一日 + 当日前收; 当日 bar1m 已走完的根;
//     全市场 = 前一日 bar1d 全部行的中位收益. 涨跌停 (cn_stock_limit_price) 只作目标: 全簿吃不完的余额按涨跌停价成交
//   目标: c = 吃 Q 的均价相对中间价的偏离, h = 一档价差 / 2, e = clamp(c − h, 0, kCap); 两侧都有挂单 / 前 20 日过半有量的样本才进
//   行数: 至多 kKeep 行 (按 (日, 资产, 时刻) 哈希定抽); 每次拟合至多 kFitRows 行 (学习曲线 2 万行即收敛)
//   进度 p: Loading (样本日, 读缓存或还原盘口 + 读分钟 K) → Running (两次拟合: 留出评估 / 全样本); cancel 置位 → 弃, 返回无
// ============================================================================

#include "cost/Model.hpp"
#include "shared/Progress.hpp"

#include <atomic>
#include <cstddef>
#include <optional>

namespace cost {

inline constexpr std::size_t kKeep = 1'200'000;
inline constexpr std::size_t kFitRows = 500'000;

std::optional<Model> train(Progress &p, const std::atomic<bool> &cancel);

} // namespace cost
