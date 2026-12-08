// Alpha→Cost: 成本模型 (cost/Model.hpp) 的训练 + 看板 (同因子看板: 一行一维, 列 = 统计; 行首勾选 → 下方各维一张图). 买卖两侧同显 (买红卖绿)
//   顶行: 训练 / 取消 + 进度; 模型摘要 (样本 + 留出年成绩, 对照固定千 1); 口径 = 冲击金额段 (define/Label.hpp LABEL_AMTS)
//   口径段摘要: 两侧实测成本 (训练样本全部观测) 的均值 / 中位 / 5%–95% + 模型均值
//   维度表 (一行一维: 吃单金额 + 各输入; 统计列可排序):
//     分布 (训练样本) / 1% · 中位 · 99% / 模型迷你线 (该维走过样本 1%–99%, 其余维在中位; 两侧同一 y 域) /
//     两侧 × 曲线统计: 均值 · 中位 (按该维样本分布加权; 金额 = 网格各档等权) · 最小 · 最大
//   各维图: x = 该维取值 (对数维对数轴), 背景 = 样本分布, 线 = 模型, 点 = 实测分箱均值; 恰勾两维可切联立热力图 (模型, 买 | 卖)
#pragma once

#include "define/Label.hpp" // AmtId
#include "gui/task_alpha/services/CostService.hpp"

#include <vector>

namespace GUI::Alpha {

struct CostUIState {
  AmtId amt = kAmt30w;     // 口径金额段
  std::vector<int> picked; // 勾选的维 (勾选序; 0 = 吃单金额, 1 + i = 输入 i)
  bool heat = false;       // 恰勾两维时画联立热力图
  int sort_col = -1;       // 排序列 (−1 = 维度序)
  bool sort_asc = false;
};

void RenderTabCost(CostService &svc, CostUIState &ui);

} // namespace GUI::Alpha
