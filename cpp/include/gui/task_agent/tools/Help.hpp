#pragma once

// =============================================================================
// Help — 组工具 (find / doc / note) 的 op=help: 原文 = 该组的说明 README (BoxDoc), 折叠后原文照留; 三组共持 HelpRes (tools/Help.cpp)
// =============================================================================

#include "gui/task_agent/tools/Kit.hpp"

namespace GUI::Agent {

struct HelpRes final : Res {
  Box box = Box::Find;
  std::string text() const override;
  std::string fold(const Call &c) const override;
  std::string title() const override;
  void draw() const override;
};

} // namespace GUI::Agent
