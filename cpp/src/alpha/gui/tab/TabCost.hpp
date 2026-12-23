// Alpha→Cost: 成本模型 (alpha/engine/cost/Model.hpp) 的训练 + 看板. 买卖两侧同显 (买红卖绿)
//   顶行: 训练 / 取消 + 进度; 模型摘要 (样本 + 留出年成绩, 对照固定千 1)
//   金额档 = 拖动条 (停在成本网格各档上): 表 / 各维图 / 热力图同一口径
//   表: 三组列 自变量 | 买 | 卖, 各 1% · 中位 · 均值 · 99% (组内同一底色)
//     首两行 = 当前档上训练样本全部观测的成本分布: 实测 ⇄ 模型 (逐条预测); 其下一行一维 (吃单金额 + 各输入):
//     自变量 = 该维的样本分位 / 均值, 买 · 卖 = 该维取那个值 (其余维在中位, 金额 = 当前档) 的模型成本 (bp)
//   行首勾选 → 下方各维一张图: x = 该维取值 (对数维对数轴), 背景 = 样本分布, 点 = 实测分箱均值, 线 = 模型分箱均值 (同一批观测的逐条预测: 校准); 恰勾两维可切联立热力图 (模型, 买 | 卖)
#pragma once

#include "alpha/app/service/CostService.hpp"
#include "alpha/engine/cost/Model.hpp"

#include <vector>

namespace alpha::gui {

struct TabCostState {
  int amount = cost::kAmountGrid[rule::kAmt30w]; // 当前金额档 (成本网格下标; 拖动条)
  std::vector<int> picked;                       // 勾选的维 (勾选序; 0 = 吃单金额, 1 + i = 输入 i)
  bool heat = false;                             // 恰勾两维时画联立热力图
};

void render_tab_cost(app::CostService &service, TabCostState &ui);

} // namespace alpha::gui
