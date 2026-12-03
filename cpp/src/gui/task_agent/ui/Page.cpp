// Page 的展示: 与原文同一组节点与块 (原文见 tools/Page.cpp)
#include "gui/task_agent/tools/Page.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/ui/Widgets.hpp"

#include "imgui.h"
#include "implot.h"

#include <string>

namespace GUI::Agent {

using namespace ui;

namespace {

using text::plain;

void bullet_draw(const Item &it) {
  ImGui::Bullet();
  ImGui::TextWrapped("%s", plain(it.s).c_str());
  if (it.kids.empty())
    return;
  ImGui::Indent();
  for (const Item &k : it.kids)
    bullet_draw(k);
  ImGui::Unindent();
}

} // namespace

void Page::draw(const std::function<void(int)> &plot) const {
  int &zoom = ImPlot::GetInputMap().ZoomMod; // 图不接滚轮 (缩放要按住全部修饰键 = 不缩): 滚轮恒滚外层的交互历史, 不卡在图上
  const int zoom0 = zoom;
  zoom = ImGuiMod_Mask_;
  int id = 0;
  for (const Node &n : nodes) {
    ImGui::PushID(id++);
    if (n.level == 3)
      heading(plain(n.title));
    else if (n.level == 4)
      ImGui::TextColored(kColExpr, "%s", plain(n.title).c_str());
    for (size_t i = 0; i < n.blocks.size(); ++i) {
      const Block &b = n.blocks[i];
      ImGui::PushID(static_cast<int>(i));
      switch (b.kind) {
      case BlockKind::Bullets:
        for (const Item &it : b.items)
          bullet_draw(it);
        break;
      case BlockKind::Table: {
        std::vector<std::string> head;
        for (const std::string &h : b.tab.head)
          head.push_back(plain(h));
        if (grid("##tab", head)) {
          for (size_t r = 0; r < b.tab.rows.size(); ++r) {
            ImGui::TableNextRow();
            if (static_cast<int>(r) == b.tab.mark)
              ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg0, ImGui::GetColorU32(ImGuiCol_TableHeaderBg));
            for (const Cell &c : b.tab.rows[r])
              cell_tint(plain(c.s), c.tint);
          }
          ImGui::EndTable();
        }
        break;
      }
      case BlockKind::Lines:
        for (const std::string &l : b.lines)
          ImGui::TextUnformatted(l.empty() ? " " : l.c_str());
        break;
      case BlockKind::Plot:
        plot(b.plot);
        break;
      }
      ImGui::PopID();
    }
    ImGui::PopID();
  }
  zoom = zoom0;
}

} // namespace GUI::Agent
