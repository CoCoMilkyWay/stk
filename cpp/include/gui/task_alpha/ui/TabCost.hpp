// Alpha→Cost: 成本模型 (cost/Model.hpp) 的训练 + 看板 (同因子看板: 一行一维, 列 = 统计; 行首勾选 → 下方一张多维图).
//   顶行: 训练 / 取消 + 进度; 模型摘要 (样本 + 留出年成绩, 对照固定千 1); 口径 = 冲击金额段 (define/Label.hpp LABEL_AMTS) × 侧
//   维度表 (一行一维: 吃单金额 + 各输入; 统计列可排序):
//     分布 (训练样本) / 5% · 中位 · 95% / 实测 (按分布格分箱的实测成本均值) · 模型 (该维走过样本 1%–99%, 其余维在中位) 同一 y 域的两条迷你线 /
//     变化 (模型: 该维 5% → 95% 的成本变化) / 相关 (该维与实测成本) / 偏差 (分箱的实测均值 − 模型均值, 按样本加权的平均绝对值)
//   多维图: 勾选的维同一张, x = 该维的样本分位 (金额 = 网格档位), 一维一色: 线 = 模型, 点 = 实测分箱均值; 恰勾两维可切联立热力图 (模型)
#pragma once

#include "define/Fee.hpp" // Side / AmtId
#include "gui/task_alpha/services/CostService.hpp"

#include <vector>

namespace GUI::Alpha {

struct CostUIState {
  AmtId amt = kAmt30w;     // 口径金额段
  Side side = kBuy;        // 口径侧
  std::vector<int> picked; // 勾选的维 (勾选序; 0 = 吃单金额, 1 + i = 输入 i)
  bool heat = false;       // 恰勾两维时画联立热力图
  int sort_col = -1;       // 排序列 (−1 = 维度序)
  bool sort_asc = false;
};

void RenderTabCost(CostService &svc, CostUIState &ui);

} // namespace GUI::Alpha
