// 工具结果的展示: 版式 Page 与原文同一组节点与块 (原文见 agent/engine/rig/Page.cpp) + 按调用的工具分派 (有图的工具各一件)
#include "agent/engine/base/Text.hpp"
#include "agent/engine/tools/registry/Registry.hpp"
#include "agent/gui/widget/Controls.hpp"
#include "agent/gui/widget/ToolResult.hpp"
#include "agent/gui/widget/tool_result/Common.hpp"

#include "imgui.h"
#include "implot.h"

#include <string>

namespace agent::gui {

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

void draw_page(const Page &pg, const std::function<void(int)> &plot) {
  int &zoom = ImPlot::GetInputMap().ZoomMod; // 图不接滚轮 (缩放要按住全部修饰键 = 不缩): 滚轮恒滚外层的交互历史, 不卡在图上
  const int zoom0 = zoom;
  zoom = ImGuiMod_Mask_;
  int id = 0;
  for (const Node &n : pg.nodes) {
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

void draw_res(const Act &a) {
  if (const TrialRes *k = as<Tool::EvalFactor>(a))
    return draw_trial(*k);
  draw_page(a.out.res->pg, [&](int i) {
    if (const ViewRes *v = as<Tool::View>(a))
      plot_view(*v, i);
    else if (const StockRes *s = as<Tool::ViewStock>(a))
      plot_stock(*s);
    else if (const BookRes *b = as<Tool::ViewBook>(a))
      plot_book(*b, i);
  });
}

} // namespace agent::gui
