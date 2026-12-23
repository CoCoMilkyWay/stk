#pragma once

#include "features/bar/NodesGenerated.inc"
#include "features/engine/graph/Graph.hpp" // core::Node + TIER_DAG (两档共用)
#include "features/engine/tier/bar/node/ts/label/LabelBar.hpp"

// ============================================================================
// Bar 档 DAG (namespace bar; 与 lob/core/Graph.hpp 对仗, 一个 TU 只许 include 其一). 公共体见 core/Graph.hpp TIER_DAG.
// 源 = 分钟 K (MinuteData, bar::Core 由 bar1m 填充) + 分钟箱 K / 日 K (BinData, core::Ts 重采样) + 日频 PIT (fund::Panel),
// 触发域只有 onMinute / on5Min / on15Min / on30Min / on60Min / onClose / onSettle.
// ============================================================================

namespace features::bar {

struct DAG_Root : core::Root {
  using core::Root::Root;
};

#define DAG_TIER Bar
TIER_DAG(node::LabelBar, minute_data, Tradable.out(Tradable.can_buy), Tradable.out(Tradable.can_sell), Fund.out(Fund.lim_up), Fund.out(Fund.lim_dn), Fund.out(Fund.adj_ratio))
#undef DAG_TIER

} // namespace features::bar
