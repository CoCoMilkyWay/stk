#pragma once

// =============================================================================
// finish — 收尾: 当场 (Sync 形): 提交一个已评候选 (查门槛并拷进正式库; 自检会话 / 工作台 / 输出样例只查门槛) + 结束会话
// =============================================================================
//   结局 入库 / 未入库 / 不提交 (都结束) ⇄ 没收尾 (name 对不上候选: 不结束, ok=false); 账本作用 = 提交 / 入库的英文名 + 结束
//   说明 tools/finish/README.md; 实现 tools/finish/Finish.cpp
// =============================================================================

#include "gui/task_agent/tools/Page.hpp"

namespace GUI::Agent {

struct FinishRes final : PageRes {
  std::string name, outcome; // outcome = 结局 (入库 / 未入库 / 不提交 / 没收尾)
  bool ended = true, adopted = false, dry = false;
  std::string fold(const Call &c) const override { return c.text() + " — " + outcome; }
  std::string verdict() const override { return outcome; }
  std::string title() const override;
  Effect effect() const override;
};

} // namespace GUI::Agent
