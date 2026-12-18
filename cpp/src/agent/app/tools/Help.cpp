// find.help / doc.help / note.help — 组的完整说明 (三组共用一个实现): 无输入 → 该组 README 原文, 折叠后原文照留
#include "agent/app/Text.hpp"
#include "agent/app/tools/Rig.hpp"

namespace agent::app {

ResPtr Help(const Call &c, Seat &) {
  const Box b = def(c.tool).box;
  auto r = std::make_shared<Res>();
  r->mode = ModeIn(b, "help");
  r->pg.line(std::string(text::trim(BoxDoc(b))));
  r->title = std::string(def(b).id) + " 的完整说明";
  r->gist = "原文照留 (说明不折)", r->keep = true;
  return r;
}

} // namespace agent::app
