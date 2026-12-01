// 各组 help 的展示: 该组完整说明的原文 (只读)
#include "gui/task_agent/tools/Misc.hpp"
#include "gui/task_agent/ui/Widgets.hpp"

namespace GUI::Agent {

using namespace ui;

void HelpRes::draw() const {
  heading(title());
  wrapped(text());
}

} // namespace GUI::Agent
