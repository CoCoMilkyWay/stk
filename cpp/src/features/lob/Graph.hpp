#pragma once

#include "features/core/Graph.hpp"         // core::Node + TIER_DAG (两档共用)
#include "features/lob/NodesGenerated.hpp" // IWYU pragma: keep
#include "features/lob/book/Order.hpp"     // book::TickData

// ============================================================================
// Lob 档 DAG (namespace lob; 与 bar/Graph.hpp 对仗, 一个 TU 只许 include 其一). 公共体见 core/Graph.hpp TIER_DAG.
// 源 = 逐笔 (book::TickData, 订单簿还原写出) + 分钟 K (MinuteData, 由逐笔重采样) + 日频 PIT (fund::Panel).
// 不落标签 (core::NoLabel): 收益标签在 Bar 档, 冲击由成本模型 (alpha/cost/Model.hpp) 现算.
// ============================================================================

namespace features::lob {

// book::TickData 自持而非引用 worker 订单簿的: DAG 节点引用它 (终身有效), 订单簿经 bind() 把写出口换到这里 →
// 资产可在 worker 间转移处置权 (负载再平衡), 任意 worker 的订单簿都能驱动本资产
struct DAG_Root : core::Root {
  book::TickData tick_data; // L_sec 输入 (订单簿还原写出)
  using core::Root::Root;
};

#define DAG_TIER Lob
TIER_DAG(core::NoLabel)
#undef DAG_TIER

} // namespace features::lob
