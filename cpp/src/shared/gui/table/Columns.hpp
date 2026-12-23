#pragma once

// 表格的列 (全部表同一套; 只依赖主题与 ImGui, -ffast-math 档的页面也可放心引):
//   表头一格 head_cell (Head = 名 · 悬停说明 · 格底色): TableHeader 只铺底、管点击 / 右键菜单与画排序箭头, 列名自画 (次要色, 与格里的读数分开);
//     排序箭头的位只给正在排的列 (ImGui 给每个可排列都留, 且按留了箭头截名); 列名宽量进列的表头宽 (横滚裁掉的列也交, 否则列宽随可见与否跳变);
//     格底色 = 同组 (同一等式的分项 / 同一指标族) 同色, 相邻组异色; 图形列的图例 = 列名后括号里的单字 (各着其色), 列窄时先截列名
//   表头一行: head_row(n, col) = 表列 c 的头 col(c) ⇄ head_row() = 各列名 (TableSetupColumn 的名), 无说明 / 无底色
//   自适应表 Fit: 放不下先收格内边距 (至多收到 1px), 仍放不下则表头在 '|' 处折行; 按上帧量度定, 表宽随之贴合 (begin_fit … end_fit, 列名 fit_name)
//   表格样式 kSheetFlags = 只留淡横线 (无行底色、无竖线)

#include "imgui.h"

#include <span>
#include <string>
#include <utility>
#include <vector>

namespace kit {

inline constexpr ImGuiTableFlags kSheetFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH;

// 表头的图例字 (图形列: 一字一色, 画在列名后的括号里)
struct HeadKey {
  const char *text;
  ImVec4 col;
};
// 表头一格: name 以 ## 起 = 不显 (## 之后 = 身份); tip 空 = 不悬停; bg 0 = 不铺; right = 列名右对齐 (数值列: 与格里右对齐的读数同一右缘, 排序箭头在其右);
//   keys = 图例字 (空 = 无括号)
struct Head {
  const char *name;
  const char *tip = "";
  ImU32 bg = 0;
  bool right = false;
  std::span<const HeadKey> keys = {};
};
void head_cell(const Head &h);
// 表头一行: n 个表列, 表列 c 的头 = col(c) (→ Head); 同表多行表头各调一次
template <class Col>
void head_row(int n, const Col &col) {
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  ImGui::PushID(ImGui::TableGetRowIndex());
  for (int c = 0; c < n; ++c) {
    ImGui::TableSetColumnIndex(c);
    head_cell(col(c));
  }
  ImGui::PopID();
}
void head_row();

// 自适应表的量度 (上帧各列的内容宽 / 表头超出列名的宽) + 本帧表头折不折行
struct Fit {
  std::vector<float> body, extra;
  bool wrap = false;
};
// 列名: '|' 处可折行, wrap 即折成两行, 否则去掉
std::string fit_name(const char *h, bool wrap);
// 开自适应表 (heads = 各列名, '|' = 可折处): 量的是各列内容宽, 不是表宽 (放不下时表已被挤窄, 格里出 ..., 量表宽收不动); 开了配 end_fit
bool begin_fit(const char *id, std::span<const char *const> heads, ImGuiTableFlags flags, Fit &f);
void end_fit(std::span<const char *const> heads, Fit &f);

} // namespace kit
