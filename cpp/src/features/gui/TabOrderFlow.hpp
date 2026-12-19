// TabOrderFlow - OrderFlow Visualization Tab
// Lifecycle:
//   - render_tab_order_flow: 首帧启动 OrderFlowService worker (幂等)
//   - 切 tab 不停 worker (流式继续, 回来即全); 任务析构时 service 析构 join
#pragma once

namespace state {
struct SharedData;
}

namespace features::app {
class OrderFlowService;
struct Preview;
} // namespace features::app
namespace features::gui {

// Render OrderFlow tab - starts service on first call (pv: legend Cat2 标注 / flag 轴缩放, 与 Table 页同口径)
void render_tab_order_flow(features::app::OrderFlowService &service, state::SharedData &data, const app::Preview &pv);

} // namespace features::gui
