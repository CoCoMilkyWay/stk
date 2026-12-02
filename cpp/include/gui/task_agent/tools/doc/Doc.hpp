#pragma once

// =============================================================================
// doc — 查研报 (组工具: reports / factors / read / help): reports / factors / read 纯后台 (Pure 形), 只看台面 Bay 的取消旗, 不看作用域; 研报库见 Docs.hpp
// =============================================================================
//   结果都是列表版式 ListRes (tools/Page.hpp): ### 命中 → ### 版图 → ### 列表 (read: ### 卡片 / 目录 / 原文); query 的词也认阶段 / 流派 / 机构 / 年份 / 价值
//   实现: tools/doc/<子操作>.cpp; 说明 tools/doc/README.md
// =============================================================================

#include "gui/task_agent/tools/Page.hpp"

#include <string>
#include <utility>
#include <vector>

namespace GUI::Agent {

using Ranks = std::vector<std::pair<std::string, int>>; // 计数降序

using ReportsRes = ListRes;
using FactorsRes = ListRes;
using ReadRes = ListRes;

} // namespace GUI::Agent
