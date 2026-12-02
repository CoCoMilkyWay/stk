#pragma once

// =============================================================================
// find — 查系统 (组工具: leaves / tried / library / notes / help): 全部当场 (Sync 形), 读候选台 Desk 的上下文与候选 / 全局记录
// =============================================================================
//   各子操作的结果都是列表型 Res (Res::list / none): ### 命中 → ### 列表 → #### 节 (口径) + 表 + 没列完的接着看;
//   query 同一套命中 (text::match), 无命中 = 各词单独命中数; 没列完 = text::tail
//   实现: tools/find/<子操作>.cpp (计算 + 版式 + 随机输入); 说明 tools/find/README.md
// =============================================================================

#include "gui/task_agent/tools/Kit.hpp"

#include <string>

namespace GUI::Agent::find {

std::string verdict_cn(const Result &r); // 有权重 / 无权重 / 没做成 / 未评完
std::string formula(const Weight &w);    // 具体式 (负号前置) 带反引号

} // namespace GUI::Agent::find
