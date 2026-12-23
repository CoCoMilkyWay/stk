#pragma once

// 界面小件 (各页同一套, 色取 Theme.hpp; 悬停卡见 Tip.hpp):
//   尺寸一律按字宽 em (随字号 / DPI 缩放), 不写像素; 右对齐的字 text_right
//   面板 = 圆角淡底 + 很浅的边, 层级靠底色深浅 (外层深 → 内层浅): begin_panel = 定尺 / 撑满 (尺寸同 BeginChild), begin_box = 高随内容的块 (可选中, 选中描白细边);
//     outline = 白细边描住上一项 (块里被选中的一行)
//   选中行 (各表 / 列表同一种) = 选中底 + 左缘一道点睛色竖条: accent = 给上一项 (整行的 Selectable) 描竖条, sel_row = 表格的一行 (首列格内调)
//   节 (各页同一种): section = 点睛色小字 + 其后一道淡线 (SeparatorText); 带注的 section (表单页) = 上留半行, 标题写 "名  ·  注";
//     fold = 可折叠的节 (点睛色字 + 箭头, 不铺底)
//   输入框 input_text / input_multiline 直接编辑 std::string (缓冲随串扩)
//   按钮: 一排控件里的 = Button 定宽 btn_size (容四字; 字多的 btn_size(n)), 嵌在文字行 / 表格行里的 = SmallButton; 着色三种:
//     primary = 主操作 (点睛色实底, 一页一两个: 运行 / 开始 / 确定…); tone = 带语义色的操作 (同色淡底 + 细边 + 提亮字: 停止 / 删除 = kBad, 核对 / 修复…,
//     在同色系的面板上也立得住); 其余 (弹窗的取消 / 刷新…) 不着色
//   开关小按钮 toggle_btn (各页的开 / 关与档位同一种); 档位按钮条 btn_bar = 几个 toggle_btn 连成一排单选 (选中的亮底、余者淡; 可带逐项悬停说明), 返回换了没;
//     档位 / 模式的单选一律用它; 长选项的列表 (一项一行, 如问答的选项) 才用 RadioButton, 与多选的 Checkbox 对仗
//   表格的列 (表头 head_row / 自适应表 Fit / 表格样式 kSheetFlags) 见 Columns.hpp
//   只依赖主题与 ImGui (不含非有限值的用法): -ffast-math 档的页面也可放心引

#include "imgui.h"
#include "lib/kit/theme/Theme.hpp"
#include "lib/kit/widget/Tip.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>

namespace kit {

inline float em(float n) { return ImGui::GetFontSize() * n; }
// 右对齐的字: 右缘 = 光标 + w (格内撑满 = GetContentRegionAvail().x; 同列各格同一 w ⇒ 右缘对齐), col 色
inline void text_right(float w, const ImVec4 &col, std::string_view s) {
  ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.0f, w - ImGui::CalcTextSize(s.data(), s.data() + s.size()).x));
  ImGui::TextColored(col, "%.*s", static_cast<int>(s.size()), s.data());
}
inline constexpr float kBtnEm = 5.0f; // 定宽按钮 [字宽] (容四字)
inline ImVec2 btn_size(float n = kBtnEm) { return ImVec2(em(n), 0.0f); }

enum class Tone : uint8_t { Deep,  // 最外层 (如账户块)
                            Mid,   // 中层 (池 / 侧栏 / 一页的主面板)
                            Light, // 内层 (策略 / 面板里的小块)
};
// wf = 窗口旗 (如横滚); pad = 内边距 [字号倍] (图为主体的面板压窄); 两者都配 end_panel
inline constexpr ImVec2 kPanelPad(0.4f, 0.25f), kPanelPadTight(0.15f, 0.15f);
namespace detail {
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
} // namespace detail
// 定尺 / 撑满的面板: size 同 BeginChild (0 = 撑满余下, 负 = 留出该数)
inline void begin_panel(const char *id, Tone t, ImVec2 size, ImGuiWindowFlags wf = 0, ImVec2 pad = kPanelPad) {
  detail::begin(id, t, false, size, ImGuiChildFlags_None, wf, pad);
}
// 高随内容的块 (宽撑满); sel = 选中 (白细边)
inline void begin_box(const char *id, Tone t, bool sel = false) { detail::begin(id, t, sel, ImVec2(0, 0), ImGuiChildFlags_AutoResizeY, 0, kPanelPad); }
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
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kAcc);
  ImGui::SeparatorText(title);
  ImGui::PopStyleColor();
}
inline void section(const char *title, const char *note) {
  ImGui::Dummy(ImVec2(0.0f, ImGui::GetFontSize() * 0.5f));
  section((std::string(title) + "  ·  " + note).c_str());
}
inline bool fold(const char *label, ImGuiTreeNodeFlags flags = 0) {
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kAcc);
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

// 开关小按钮: 开 = 亮底亮字, 关 = 控件底淡字 (faint = 字更淡: 关且此刻无内容; tint = 字色另定, 开关只差底); 悬停提亮; 返回是否点了
inline bool toggle_btn(const char *label, bool on, bool faint = false, const ImVec4 *tint = nullptr) {
  ImGui::PushStyleColor(ImGuiCol_Text, tint ? *tint : on  ? theme::kHi
                                                  : faint ? theme::kDim
                                                          : theme::kSub);
  ImGui::PushStyleColor(ImGuiCol_Button, on ? theme::kFrameOn : theme::kFrame);
  ImGui::PushStyleColor(ImGuiCol_ButtonHovered, on ? theme::kFrameOn : theme::kFrameHi);
  ImGui::PushStyleColor(ImGuiCol_ButtonActive, theme::kFrameOn);
  const bool hit = ImGui::SmallButton(label);
  ImGui::PopStyleColor(4);
  return hit;
}
// 档位按钮条 (单选): 一排 toggle_btn, 选中的开; 点 = cur 换成它; 返回是否换了. 项 = 名 (const char *) 或定义表的项 (按钮名取 .name);
//   tips 空 = 不悬停, 否则与 items 同长
template <class T>
bool btn_bar(std::span<const T> items, int &cur, std::span<const char *const> tips = {}) {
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
    if (toggle_btn(name, cur == i) && cur != i) {
      cur = i;
      changed = true;
    }
    if (!tips.empty() && ImGui::IsItemHovered())
      tip("%s", tips[static_cast<size_t>(i)]);
  }
  return changed;
}
template <class T, size_t N>
bool btn_bar(const T (&items)[N], int &cur, std::span<const char *const> tips = {}) { return btn_bar(std::span<const T>(items), cur, tips); }
inline bool btn_bar(const char *const names[], int n, int &cur) { return btn_bar(std::span<const char *const>(names, static_cast<size_t>(n)), cur); }

namespace detail {
inline int resize_cb(ImGuiInputTextCallbackData *d) {
  if (d->EventFlag == ImGuiInputTextFlags_CallbackResize) {
    auto *s = static_cast<std::string *>(d->UserData);
    s->resize(static_cast<size_t>(d->BufTextLen));
    d->Buf = s->data();
  }
  return 0;
}
} // namespace detail
inline bool input_text(const char *id, std::string &s, const char *hint = nullptr) {
  return ImGui::InputTextWithHint(id, hint, s.data(), s.capacity() + 1, ImGuiInputTextFlags_CallbackResize, detail::resize_cb, &s);
}
inline bool input_multiline(const char *id, std::string &s, ImVec2 size) {
  return ImGui::InputTextMultiline(id, s.data(), s.capacity() + 1, size, ImGuiInputTextFlags_CallbackResize | ImGuiInputTextFlags_WordWrap, detail::resize_cb, &s);
}

} // namespace kit
