// Alpha→Cost: 成本模型 (cost/Model.hpp) 的训练按钮 + 模型输出随各维的变化.
//   顶行: 训练 / 取消 + 进度; 模型摘要 (样本 + 留出年成绩, 对照固定千 1)
//   维度表 (一行一维: 吃单金额 + 各输入): 基点 (可改, 各行同一个基点) / 样本 5%–95% / 该维走过 5%–95% 的成本变化 (两侧) /
//     曲线格 (两侧成本随该维, 背景 = 样本分布, 竖线 = 基点)
//   大图: 选 1 行 = 该维的成本曲线 (两侧 + 分布); 选 2 行 = 两维联立的热力图 (所选侧); 再选即替换最早选的
#pragma once

#include "cost/Model.hpp"
#include "define/Fee.hpp" // Side
#include "gui/task_alpha/services/CostService.hpp"

#include <vector>

namespace GUI::Alpha {

struct CostUIState {
  const cost::Model *of = nullptr; // 基点所属的模型 (换了即复位到中位)
  cost::Inputs base{};             // 基点 (各输入)
  double amount = 30e4;            // 基点吃单金额 (元)
  Side side = kBuy;                // 热力图的侧
  std::vector<int> sel;            // 选中的行 (≤ 2, 先选的在前)
};

void RenderTabCost(CostService &svc, CostUIState &ui);

} // namespace GUI::Alpha
