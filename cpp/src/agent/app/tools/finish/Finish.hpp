// finish — 收尾: 当场 (Sync 形): 提交一个已评候选 (查门槛并拷进正式库; 自检会话 / 工作台 / 输出样例只查门槛) + 结束会话
//   结局 入库 / 未入库 / 不提交 (都结束) ⇄ 没收尾 (name 对不上候选或已在正式库: 不结束, ok=false); 结局即折叠后那句; 账本作用 = 提交 / 入库的英文名 + 结束
//   说明 tools/finish/README.md; 实现 tools/finish/Finish.cpp
#pragma once

#include "agent/app/tools/Rig.hpp" // IWYU pragma: export
