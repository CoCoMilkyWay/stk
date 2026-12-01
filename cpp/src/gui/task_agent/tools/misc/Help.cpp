// find.help / doc.help / note.help — 组的完整说明: 无输入 → HelpRes (该组各子工具的用途 / 参数 / 返回, GroupHelp) → 原文; 展示见 ui/misc/Help.cpp
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/Misc.hpp"

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace {

ToolOut help(const Call &c) {
  auto r = std::make_shared<HelpRes>();
  r->cat = def(c.tool).cat;
  return Done(std::move(r));
}

} // namespace

std::string HelpRes::text() const { return GroupHelp(cat); }

std::string HelpRes::title() const { return std::string(def(cat).group) + " 各子操作的完整说明"; }

ToolOut FindHelp(const Call &c, Seat &) { return help(c); }
ToolOut DocHelp(const Call &c, Seat &) { return help(c); }
ToolOut NoteHelp(const Call &c, Seat &) { return help(c); }

json SampleFindHelp(Feed &) { return json::object(); }
json SampleDocHelp(Feed &) { return json::object(); }
json SampleNoteHelp(Feed &) { return json::object(); }

} // namespace GUI::Agent
