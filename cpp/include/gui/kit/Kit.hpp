#pragma once

// 界面小件 (各页同一套, 色取 Theme.hpp; 悬停卡见 Tip.hpp):
//   面板 = 圆角淡底 + 很浅的边, 层级靠底色深浅 (外层深 → 内层浅): begin_panel = 定尺 / 撑满 (尺寸同 BeginChild), begin_box = 高随内容的块 (可选中, 选中描白细边);
//     outline = 白细边描住上一项 (块里被选中的一行)
//   选中行 (各表 / 列表同一种) = 选中底 + 左缘一道点睛色竖条: accent = 给上一项 (整行的 Selectable) 描竖条, sel_row = 表格的一行 (首列格内调)
//   节 (各页同一种): section = 节标题色小字 + 其后一道淡线 (SeparatorText); 带注的 section (表单页) = 上留半行, 标题写 "名  ·  注";
//     fold = 可折叠的节 (节标题色字 + 箭头, 不铺底)
//   输入框 input_text / input_multiline 直接编辑 std::string (缓冲随串扩)
//   按钮三种: primary = 主操作 (点睛色实底, 一页一两个: Run / Search / 执行…); tone = 带语义色的操作 (同色淡底 + 细边 + 提亮字: 核对 / 修复 / 取消…,
//     在同色系的面板上也立得住); 其余一律 SmallButton
//   开关小按钮 toggle_button (各页的开 / 关与档位同一种); 分段按钮 seg = 几个 toggle_button 连成一排, 选中的亮底、余者淡; 档位按钮条 button_bar (单选, 返回换了没);
//   表格的列 (表头 head_row / 自适应表 Fit / 表格样式 kSheetFlags) 见 Columns.hpp; 节标题色 kHead
//   只依赖主题与 ImGui (不含非有限值的用法): -ffast-math 档的页面也可放心引

#include "gui/kit/Theme.hpp"
#include "gui/kit/Tip.hpp"
#include "imgui.h"

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <type_traits>

namespace kit {

inline constexpr ImVec4 kHead(0.4f, 0.8f, 1.0f, 1.0f); // 节标题

enum class Tone : uint8_t { Deep,  // 最外层 (如账户块)
                            Mid,   // 中层 (池 / 侧栏 / 一页的主面板)
                            Light, // 内层 (策略 / 面板里的小块)
};
// wf = 窗口旗 (如横滚); pad = 内边距 [字号倍] (图为主体的面板压窄); 两者都配 end_panel
inline constexpr ImVec2 kPanelPad(0.4f, 0.25f), kPanelPadTight(0.15f, 0.15f);
namespace kit_detail {
inline void begin(const char *id, Tone t, bool sel, ImVec2 size, ImGuiChildFlags cf, ImGuiWindowFlags wf, ImVec2 pad) {
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleColor(ImGuiCol_ChildBg, theme::kPanel[static_cast<int>(t)]);
  ImGui::PushStyleColor(ImGuiCol_Border, sel ? ImVec4(1.f, 1.f, 1.f, 0.85f) : theme::kLineFaint);
  ImGui::PushStyleVar(ImGuiStyleVar_ChildRounding, em * 0.3f);
  ImGui::PushStyleVar(ImGuiStyleVar_ChildBorderSize, 1.f);
  ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(em * pad.x, em * pad.y));
  ImGui::BeginChild(id, size, ImGuiChildFlags_Borders | cf, wf);
  ImGui::PopStyleVar(3);
  ImGui::PopStyleColor(2);
}
} // namespace kit_detail
// 定尺 / 撑满的面板: size 同 BeginChild (0 = 撑满余下, 负 = 留出该数)
inline void begin_panel(const char *id, Tone t, ImVec2 size, ImGuiWindowFlags wf = 0, ImVec2 pad = kPanelPad) {
  kit_detail::begin(id, t, false, size, ImGuiChildFlags_None, wf, pad);
}
// 高随内容的块 (宽撑满); sel = 选中 (白细边)
inline void begin_box(const char *id, Tone t, bool sel = false) { kit_detail::begin(id, t, sel, ImVec2(0, 0), ImGuiChildFlags_AutoResizeY, 0, kPanelPad); }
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
inline void section(const char *title) {
  ImGui::PushStyleColor(ImGuiCol_Text, kHead);
  ImGui::SeparatorText(title);
  ImGui::PopStyleColor();
}
inline void section(const char *title, const char *note) {
  ImGui::Dummy(ImVec2(0.0f, ImGui::GetFontSize() * 0.5f));
  section((std::string(title) + "  ·  " + note).c_str());
}
inline bool fold(const char *label, ImGuiTreeNodeFlags flags = 0) {
  ImGui::PushStyleColor(ImGuiCol_Text, kHead);
  ImGui::PushStyleColor(ImGuiCol_Header, ImVec4(0, 0, 0, 0));
  ImGui::PushStyleColor(ImGuiCol_HeaderHovered, theme::kHover);
  ImGui::PushStyleColor(ImGuiCol_HeaderActive, theme::kPress);
  const bool open = ImGui::CollapsingHeader(label, flags);
  ImGui::PopStyleColor(4);
  return open;
}
inline bool primary(const char *label, ImVec2 size = ImVec2(0, 0)) {
  const ImVec4 a = theme::kAcc;
  ImGui::PushStyleColor(ImGuiCol_Button, ImVec4(a.x, a.y, a.z, 0.30f));
  ImGui::PushStyleColor(ImGuiCol_ButtonHovered, ImVec4(a.x, a.y, a.z, 0.45f));
  ImGui::PushStyleColor(ImGuiCol_ButtonActive, ImVec4(a.x, a.y, a.z, 0.60f));
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kHi);
  const bool hit = ImGui::Button(label, size);
  ImGui::PopStyleColor(4);
  return hit;
}
// 色调按钮: 底 = c 的淡层 (悬停 / 按下渐深), 边 = c 半透, 字 = c 提亮; small = SmallButton 的高 (表格格内)
inline bool tone(const char *label, const ImVec4 &c, ImVec2 size = ImVec2(0, 0), bool small = false) {
  const auto a = [&](float k) { return ImVec4(c.x, c.y, c.z, k); };
  ImGui::PushStyleColor(ImGuiCol_Button, a(0.16f));
  ImGui::PushStyleColor(ImGuiCol_ButtonHovered, a(0.30f));
  ImGui::PushStyleColor(ImGuiCol_ButtonActive, a(0.45f));
  ImGui::PushStyleColor(ImGuiCol_Border, a(0.55f));
  ImGui::PushStyleColor(ImGuiCol_Text, ImVec4(c.x + (1.f - c.x) * 0.35f, c.y + (1.f - c.y) * 0.35f, c.z + (1.f - c.z) * 0.35f, 1.f));
  ImGui::PushStyleVar(ImGuiStyleVar_FrameBorderSize, 1.f);
  const bool hit = small ? ImGui::SmallButton(label) : ImGui::Button(label, size);
  ImGui::PopStyleVar();
  ImGui::PopStyleColor(5);
  return hit;
}
inline void outline() { ImGui::GetWindowDrawList()->AddRect(ImGui::GetItemRectMin(), ImGui::GetItemRectMax(), IM_COL32(255, 255, 255, 215), ImGui::GetFontSize() * 0.2f); }

// 开关小按钮: 开 = 亮底亮字, 关 = 控件底淡字; 悬停提亮; 返回是否点了
inline bool toggle_button(const char *label, bool on) {
  ImGui::PushStyleColor(ImGuiCol_Text, on ? theme::kHi : theme::kSub);
  ImGui::PushStyleColor(ImGuiCol_Button, on ? theme::kFrameOn : theme::kFrame);
  ImGui::PushStyleColor(ImGuiCol_ButtonHovered, on ? theme::kFrameOn : theme::kFrameHi);
  ImGui::PushStyleColor(ImGuiCol_ButtonActive, theme::kFrameOn);
  const bool hit = ImGui::SmallButton(label);
  ImGui::PopStyleColor(4);
  return hit;
}
// 一排小按钮单选 (toggle_button, 选中的开): 点 = cur 换成它; 返回是否换了. 项 = 名 (const char *) 或定义表的项 (按钮名取 .name)
template <class T>
bool button_bar(std::span<const T> items, int &cur) {
  bool changed = false;
  for (int i = 0; i < static_cast<int>(items.size()); ++i) {
    if (i)
      ImGui::SameLine(0, 2);
    const T &x = items[static_cast<size_t>(i)];
    const char *name;
    if constexpr (std::is_convertible_v<const T &, const char *>)
      name = x;
    else
      name = x.name;
    if (toggle_button(name, cur == i) && cur != i) {
      cur = i;
      changed = true;
    }
  }
  return changed;
}
template <class T, size_t N>
bool button_bar(const T (&items)[N], int &cur) { return button_bar(std::span<const T>(items), cur); }
inline bool button_bar(const char *const names[], int n, int &cur) { return button_bar(std::span<const char *const>(names, static_cast<size_t>(n)), cur); }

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

namespace kit_detail {
inline int resize_cb(ImGuiInputTextCallbackData *d) {
  if (d->EventFlag == ImGuiInputTextFlags_CallbackResize) {
    auto *s = static_cast<std::string *>(d->UserData);
    s->resize(static_cast<size_t>(d->BufTextLen));
    d->Buf = s->data();
  }
  return 0;
}
} // namespace kit_detail
inline bool input_text(const char *id, std::string &s, const char *hint = nullptr) {
  return ImGui::InputTextWithHint(id, hint, s.data(), s.capacity() + 1, ImGuiInputTextFlags_CallbackResize, kit_detail::resize_cb, &s);
}
inline bool input_multiline(const char *id, std::string &s, ImVec2 size) {
  return ImGui::InputTextMultiline(id, s.data(), s.capacity() + 1, size, ImGuiInputTextFlags_CallbackResize | ImGuiInputTextFlags_WordWrap, kit_detail::resize_cb, &s);
}

} // namespace kit
