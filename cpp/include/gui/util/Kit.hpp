#pragma once

// 界面小件 (各页同一套, 色取 Theme.hpp; 悬停卡见 Tip.hpp):
//   面板 Panel = 圆角淡底 + 很浅的边, 层级靠底色深浅 (外层深 → 内层浅), 选中描白细边; outline = 白细边描住上一项 (块里被选中的一行)
//   选中行 (各表 / 列表同一种) = 选中底 + 左缘一道点睛色竖条: accent = 给上一项 (整行的 Selectable) 描竖条, sel_row = 表格的一行 (首列格内调)
//   表头 head_row = TableHeadersRow, 字用次要色 (同 Sheet.hpp sheet_head)
//   分段按钮 seg = 几个选项连成一排 (各按钮 = Chart.hpp toggle_button), 选中的亮底、余者淡; 表格样式 kSheetFlags = 只留淡横线 (无行底色、无竖线)

#include "gui/util/Chart.hpp" // toggle_button
#include "gui/util/Theme.hpp"
#include "gui/util/Tip.hpp"
#include "imgui.h"

#include <cstdint>
#include <span>

namespace GUI {

inline constexpr ImGuiTableFlags kSheetFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH;

enum class Tone : uint8_t { Deep,  // 最外层 (如账户块)
                            Mid,   // 中层 (池 / 侧栏 / 一页的主面板)
                            Light, // 内层 (策略 / 面板里的小块)
};
// 面板: size.y = 0 → 高随内容; wf = 窗口旗 (如横滚); pad = 内边距 [字号倍] (图为主体的面板压窄); 配 end_panel
inline constexpr ImVec2 kPanelPad(0.4f, 0.25f), kPanelPadTight(0.15f, 0.15f);
inline void begin_panel(const char *id, Tone t, bool sel = false, ImVec2 size = ImVec2(0, 0), ImGuiWindowFlags wf = 0, ImVec2 pad = kPanelPad) {
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleColor(ImGuiCol_ChildBg, theme::kPanel[static_cast<int>(t)]);
  ImGui::PushStyleColor(ImGuiCol_Border, sel ? ImVec4(1.f, 1.f, 1.f, 0.85f) : theme::kLineFaint);
  ImGui::PushStyleVar(ImGuiStyleVar_ChildRounding, em * 0.3f);
  ImGui::PushStyleVar(ImGuiStyleVar_ChildBorderSize, 1.f);
  ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(em * pad.x, em * pad.y));
  ImGui::BeginChild(id, size, ImGuiChildFlags_Borders | (size.y == 0 ? ImGuiChildFlags_AutoResizeY : ImGuiChildFlags_None), wf);
  ImGui::PopStyleVar(3);
  ImGui::PopStyleColor(2);
}
inline void end_panel() { ImGui::EndChild(); }

inline void accent() {
  const ImVec2 a = ImGui::GetItemRectMin(), b = ImGui::GetItemRectMax();
  ImGui::GetWindowDrawList()->AddRectFilled(a, ImVec2(a.x + 2.f, b.y), ImGui::GetColorU32(theme::kAcc));
}
inline void sel_row() {
  ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, ImGui::GetColorU32(theme::kSel));
  const ImVec2 pad = ImGui::GetStyle().CellPadding, p = ImGui::GetCursorScreenPos();
  ImGui::GetWindowDrawList()->AddRectFilled(ImVec2(p.x - pad.x, p.y - pad.y), ImVec2(p.x - pad.x + 2.f, p.y + ImGui::GetTextLineHeight() + pad.y),
                                            ImGui::GetColorU32(theme::kAcc));
}
inline void head_row() {
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kSub);
  ImGui::TableHeadersRow();
  ImGui::PopStyleColor();
}
inline void outline() { ImGui::GetWindowDrawList()->AddRect(ImGui::GetItemRectMin(), ImGui::GetItemRectMax(), IM_COL32(255, 255, 255, 215), ImGui::GetFontSize() * 0.2f); }

// 分段按钮: 返回点了的下标 (−1 = 没点); tips 空 = 不悬停, 否则与 labels 同长
inline int seg(const char *id, std::span<const char *const> labels, int cur, std::span<const char *const> tips = {}) {
  const float em = ImGui::GetFontSize();
  int hit = -1;
  ImGui::PushID(id);
  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(1.f, 0));
  ImGui::PushStyleVar(ImGuiStyleVar_FrameRounding, em * 0.2f);
  for (size_t i = 0; i < labels.size(); ++i) {
    if (i)
      ImGui::SameLine();
    if (toggle_button(labels[i], static_cast<int>(i) == cur))
      hit = static_cast<int>(i);
    if (!tips.empty() && ImGui::IsItemHovered())
      tip("%s", tips[i]);
  }
  ImGui::PopStyleVar(2);
  ImGui::PopID();
  return hit;
}

} // namespace GUI
