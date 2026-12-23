// TabOrderFlow — 订单流页
// 首帧启动 OrderFlowService worker (幂等), 切页不停; 随任务析构 join
#pragma once

namespace data::asset {
struct Asset;
struct Events;
} // namespace data::asset

namespace features::app {
class OrderFlowService;
struct Preview;
} // namespace features::app

namespace features::gui {

struct Selection;

// pv: 图例 Cat2 标注 / flag 轴缩放, 与 Table 页同口径
void render_tab_order_flow(app::OrderFlowService &service, const data::asset::Asset &assets, const data::asset::Events &events, const Selection &sel, const app::Preview &pv);

} // namespace features::gui
