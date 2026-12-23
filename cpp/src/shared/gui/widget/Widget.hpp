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
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Tip.hpp"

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
void text_right(float w, const ImVec4 &col, std::string_view s);
inline constexpr float kBtnEm = 5.0f; // 定宽按钮 [字宽] (容四字)
inline ImVec2 btn_size(float n = kBtnEm) { return ImVec2(em(n), 0.0f); }

enum class Tone : uint8_t { Deep,  // 最外层 (如账户块)
                            Mid,   // 中层 (池 / 侧栏 / 一页的主面板)
                            Light, // 内层 (策略 / 面板里的小块)
};
// wf = 窗口旗 (如横滚); pad = 内边距 [字号倍] (图为主体的面板压窄); 两者都配 end_panel
inline constexpr ImVec2 kPanelPad(0.4f, 0.25f), kPanelPadTight(0.15f, 0.15f);
// 定尺 / 撑满的面板: size 同 BeginChild (0 = 撑满余下, 负 = 留出该数)
void begin_panel(const char *id, Tone t, ImVec2 size, ImGuiWindowFlags wf = 0, ImVec2 pad = kPanelPad);
// 高随内容的块 (宽撑满); sel = 选中 (白细边)
void begin_box(const char *id, Tone t, bool sel = false);
inline void end_panel() { ImGui::EndChild(); }

void accent();
void sel_row();
void section(const char *title);
void section(const char *title, const char *note);
bool fold(const char *label, ImGuiTreeNodeFlags flags = 0);
bool primary(const char *label, ImVec2 size = ImVec2(0, 0));
// 色调按钮: 底 = c 的淡层 (悬停 / 按下渐深), 边 = c 半透, 字 = c 提亮; small = SmallButton 的高 (表格格内)
bool tone(const char *label, const ImVec4 &c, ImVec2 size = ImVec2(0, 0), bool small = false);
inline void outline() { ImGui::GetWindowDrawList()->AddRect(ImGui::GetItemRectMin(), ImGui::GetItemRectMax(), IM_COL32(255, 255, 255, 215), ImGui::GetFontSize() * 0.2f); }

// 开关小按钮: 开 = 亮底亮字, 关 = 控件底淡字 (faint = 字更淡: 关且此刻无内容; tint = 字色另定, 开关只差底); 悬停提亮; 返回是否点了
bool toggle_btn(const char *label, bool on, bool faint = false, const ImVec4 *tint = nullptr);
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

bool input_text(const char *id, std::string &s, const char *hint = nullptr);
bool input_multiline(const char *id, std::string &s, ImVec2 size);

} // namespace kit
