// find.help / doc.help / note.help — 组的完整说明 (三组共用一个实现): 无输入 → 该组 README 原文, 折叠后原文照留
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Kit.hpp"

namespace GUI::Agent {

ResPtr Help(const Call &c, Seat &) {
  const Box b = def(c.tool).box;
  auto r = std::make_shared<Res>();
  r->mode = ModeIn(b, "help");
  r->pg.line(std::string(text::trim(BoxDoc(b))));
  r->title = std::string(def(b).id) + " 的完整说明";
  r->gist = "原文照留 (说明不折)", r->keep = true;
  return r;
}

} // namespace GUI::Agent
