// 工具结果展示的内部件 (ToolResult 的件组 tool_result/): 版式 Page.cpp + 有图的工具各一件; 入口 draw_res (agent/gui/widget/ToolResult.hpp) 在 Page.cpp 按调用的工具分派
#pragma once
#include "agent/gui/widget/ToolResult.hpp" // IWYU pragma: export

#include "agent/engine/rig/Page.hpp"
#include "agent/engine/tools/eval_factor/EvalFactor.hpp"
#include "agent/engine/tools/view/View.hpp"
#include "agent/engine/tools/view_book/ViewBook.hpp"
#include "agent/engine/tools/view_stock/ViewStock.hpp"

#include <functional>

namespace agent::gui {

void draw_page(const Page &pg, const std::function<void(int)> &plot); // 版式: 与原文同一组节点与块, 图块按编号交 plot
void plot_view(const ViewRes &r, int i);                              // 0 = 20 组 / 1 = LS 累计 / 2 = 各式分布
void plot_stock(const StockRes &r);                                   // 一天 = 价 / 量 / 因子分位 / 表达式; 多日 = 收盘价 / 因子日均分位 / 表达式
void plot_book(const BookRes &r, int i);                              // 0 = 逐秒成交价 / 累计主动净额; 1 = 全簿剖面
void draw_trial(const TrialRes &k);                                   // eval_factor: 版式 + 累计分层一节另画

} // namespace agent::gui
