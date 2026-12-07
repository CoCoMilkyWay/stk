// Alpha→Cost: 成本模型 (cost/Model.hpp) 的训练按钮 + 模型输出随输入的变化.
//   顶行: 训练 / 取消 + 进度; 模型摘要 (样本 + 留出年成绩, 对照固定千 1)
//   图: 成本随金额 (两侧, 其余输入在中位) + 逐个输入的敏感度 (该输入在训练样本 1%–99% 分位间变, 其余在中位; 几个金额档各一条线, 侧可选)
#pragma once

#include "define/Fee.hpp" // Side
#include "gui/task_alpha/services/CostService.hpp"

namespace GUI::Alpha {

struct CostUIState {
  Side side = kBuy;
};

void RenderTabCost(CostService &svc, CostUIState &ui);

} // namespace GUI::Alpha
