// Alpha→Factors 页 1. 区右侧的两个组合小框 + 当前组合 (Market Lines 页的因子 / 策略两组读它; Live Board 的策略 = 组合, 因子 = 其条目).
//   两框同形 = 小表, 加的按钮在表头首格, 删 / 改名在行右键; 表头点击排序 (三态: 升 / 降 / 不排 = 文件序; 无值恒末):
//   小框 1: 组合小表 (output/market/portfolios/<name>.json: 名 · 池显示名 · 条目数 · 总容量), 表头 = 组合 (组合数) · New | 池 | 因子 | 容量; 点行 = 选为当前组合,
//     New = 末行就地输入新名 (回车定, Esc / 点开 = 弃); 右键 改名 (= 双击名, 就地) / 删除 (表头就地确认); 悬停 = 各池中英文名;
//   小框 2: 当前组合的条目小表 (中文名 · 周期 · 容量 · 年换手 · 净超额), 表头 = 因子 (条目数) · Add | 周期 | 容量 | 换手 | 超额; Add = 加入 Factors 表里高光的
//     权重 (持有期 = Factors 页 Hold), 连同其缓冲热力图的最优格 (实盘调仓的进 / 出线); 右键 移除; 悬停 = 池 · 名字 · 进 / 出线; 失效条目 (因子文件里找不到该规范串等) 红.
//     选中与 Factors 表高光行同步: 点条目 → 表里选中该权重 (本池本层才有), 表里换了高光行 → 条目跟到该权重 (不在组合里 = 不选). 组合选择在内存, 内容即文件.
#pragma once

#include "alpha/engine/File.hpp" // FactorRow
#include "app/alpha/Portfolio.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace alpha::gui {

// 两框宽 (按字号; 调用方按它右对齐, 框间再隔一个 ItemSpacing)
float PortfolioBoxW(int i);
// Factors 页 1. 区右侧两框. view_row = Factors 表高光行 (nullptr = 无); (pool, lv, hold) = Factors 页当前池 / 层 / Hold;
//   (m, n) = 该行在 Hold 下缓冲热力图的最优格 (m < 0 = 无有效本: 加不了); (fee, amt) = Config 费率 / 成本口径段 (条目的净超额).
//   返回本帧点选的条目下标 (−1 = 无): 调用方在表里选中它
int RenderPortfolioBoxes(app::PortfolioState &ui, const engine::FactorRow *view_row, const std::string &pool, engine::FactorLevelId lv, rule::HoldId hold, int m, int n, const rule::Fee &fee, rule::AmtId amt);

} // namespace alpha::gui
