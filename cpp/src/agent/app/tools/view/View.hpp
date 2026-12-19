#pragma once

// =============================================================================
// view — 看表达式: 纯后台 (Pure 形), 读台面 Bay 的观察口径
// =============================================================================
//   两种模式 (给不给 factor):
//     特征 {exprs}          流式观察核一趟 (tools/Stream.hpp): 表达式 → 分布 (叶 · 表达式) → 结构 (时间 · 资产 · 记忆 · 相关 · 例图)
//     因子 {factor, exprs}  因子作业一趟 (alpha::engine::eval_job 分块; 全部持有期, 与 Run 同一份 EvalStat) + 流式观察核一趟 (本持有期的行 / 真持有格 / 对照):
//                           表达式 → 总览 → 分布 → 收益 (期限 · 尾部 · 时间) → 对照 (参照) → 持仓 (总体 · 盘面标签 · 开仓前后 · 调仓 · 例图)
//   例图 (两种模式同一写法, tools/view/Chart.hpp): 一只票一段窗口的价 (3 行) + 细线, 权重随机抽样后按时间排
//   from / to = 评估域截取 (FactorScope::clip); 原文 ⇄ 展示同一份 Page, 展示另画 20 组 / LS 累计 / 各式分布 (agent/gui/tools/view/View.cpp)
//   实现: tools/view/View.cpp (入口 / 张量头 / 特征部分) + Factor.cpp (因子部分); 说明 tools/view/README.md
// =============================================================================

#include "agent/app/tools/Rig.hpp"

#include <string>
#include <vector>

namespace agent::app {

struct ViewRes final : Res {
  std::vector<double> groups;        // 因子模式: 20 组每期超额
  std::vector<double> ls;            // 因子模式: LS 累计 (净, 对数), 逐日
  std::vector<std::string> ls_ticks; // 其日期
  struct Dist {
    std::string name;
    std::vector<double> hist;
    double lo = 0, hi = 0;
  };
  std::vector<Dist> dists;         // 各表达式的分布 (展示)
  void plot(int i) const override; // 0 = 20 组 / 1 = LS 累计 / 2 = 各式分布
};

} // namespace agent::app
