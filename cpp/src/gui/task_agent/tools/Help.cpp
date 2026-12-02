// find.help / doc.help / note.help — 组的完整说明: 无输入 → HelpRes (该组 README 原文) → 原文
#include "gui/task_agent/tools/Help.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/ui/Widgets.hpp"

namespace GUI::Agent {

namespace {

ToolOut help(const Call &c) {
  auto r = std::make_shared<HelpRes>();
  r->box = def(c.tool).box;
  return Done(std::move(r));
}

} // namespace

std::string HelpRes::text() const { return BoxDoc(box); }
std::string HelpRes::fold(const Call &c) const { return c.text() + " — 原文照留 (说明不折)\n\n" + text(); }
std::string HelpRes::title() const { return std::string(def(box).id) + " 的完整说明"; }
void HelpRes::draw() const { ui::wrapped(text()); }

ToolOut FindHelp(const Call &c, Seat &) { return help(c); }
ToolOut DocHelp(const Call &c, Seat &) { return help(c); }
ToolOut NoteHelp(const Call &c, Seat &) { return help(c); }
std::string HeadFindHelp(const Call &c) { return c.text(); }
std::string HeadDocHelp(const Call &c) { return c.text(); }
std::string HeadNoteHelp(const Call &c) { return c.text(); }

Draw SampleFindHelp(Feed &) { return {.tool = Tool::FindHelp}; }
Draw SampleDocHelp(Feed &) { return {.tool = Tool::DocHelp}; }
Draw SampleNoteHelp(Feed &) { return {.tool = Tool::NoteHelp}; }

} // namespace GUI::Agent
