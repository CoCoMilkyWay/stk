#pragma once

// 表格的列 (全部表同一套; 只依赖主题与 ImGui, -ffast-math 档的页面也可放心引):
//   表头一格 head_cell (Head = 名 · 悬停说明 · 格底色): TableHeader 只铺底、管点击 / 右键菜单与画排序箭头, 列名自画 (次要色, 与格里的读数分开);
//     排序箭头的位只给正在排的列 (ImGui 给每个可排列都留, 且按留了箭头截名); 列名宽量进列的表头宽 (横滚裁掉的列也交, 否则列宽随可见与否跳变);
//     格底色 = 同组 (同一等式的分项 / 同一指标族) 同色, 相邻组异色; 图形列的图例 = 列名后括号里的单字 (各着其色), 列窄时先截列名
//   表头一行: head_row(n, col) = 表列 c 的头 col(c) ⇄ head_row() = 各列名 (TableSetupColumn 的名), 无说明 / 无底色
//   自适应表 Fit: 放不下先收格内边距 (至多收到 1px), 仍放不下则表头在 '|' 处折行; 按上帧量度定, 表宽随之贴合 (begin_fit … end_fit, 列名 fit_name)
//   表格样式 kSheetFlags = 只留淡横线 (无行底色、无竖线)

#include "imgui.h"
#include "imgui_internal.h" // ImGuiTable / ImGuiTableColumn (表头宽 / 量度)
#include "lib/kit/theme/Theme.hpp"
#include "lib/kit/widget/Tip.hpp"

#include <algorithm>
#include <cmath>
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
inline void head_cell(const Head &h) {
  ImGuiTable *t = ImGui::GetCurrentTable();
  ImGuiTableColumn &col = t->Columns[t->CurrentColumn];
  if (h.bg)
    ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, h.bg);
  const char *end = ImGui::FindRenderedTextEnd(h.name);
  const ImVec2 at = ImGui::GetCursorScreenPos();
  ImGui::PushID(t->CurrentColumn);
  ImGui::TableHeader("##head");
  ImGui::PopID();
  const bool hovered = *h.tip && ImGui::IsItemHovered();
  const float arrow = col.SortOrder == -1 ? 0 : col.ContentMaxXHeadersIdeal - at.x; // 箭头与序号
  // 图例段: " (" 字 " " 字 … ")", 各段 (文字, 色) 依次画
  std::vector<std::pair<std::string, ImVec4>> keys;
  for (size_t i = 0; i < h.keys.size(); ++i) {
    keys.emplace_back(i ? " " : " (", theme::kSub);
    keys.emplace_back(h.keys[i].text, h.keys[i].col);
  }
  if (!keys.empty())
    keys.emplace_back(")", theme::kSub);
  float kw = 0.0f;
  for (const auto &[s, c] : keys)
    kw += ImGui::CalcTextSize(s.c_str()).x;
  const ImVec2 size = ImGui::CalcTextSize(h.name, end);
  col.ContentMaxXHeadersIdeal = at.x + std::ceil(size.x + kw) + arrow;
  const float r = std::max(ImGui::TableGetCellBgRect(t, t->CurrentColumn).Max.x - arrow, at.x);
  const ImVec2 p(h.right ? std::max(at.x, col.WorkMaxX - arrow - size.x - kw) : at.x, at.y);
  const float nr = std::max(r - kw, p.x); // 列名的右界 (窄时先截列名, 图例留全)
  ImDrawList *dl = ImGui::GetWindowDrawList();
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kSub);
  ImGui::RenderTextEllipsis(dl, p, ImVec2(nr, at.y + size.y), nr, h.name, end, &size);
  ImGui::PopStyleColor();
  const ImVec4 clip(p.x, at.y, r, at.y + size.y);
  float x = std::min(p.x + size.x, nr);
  for (const auto &[s, c] : keys) {
    dl->AddText(ImGui::GetFont(), ImGui::GetFontSize(), ImVec2(x, at.y), ImGui::GetColorU32(c), s.c_str(), nullptr, 0.0f, &clip);
    x += ImGui::CalcTextSize(s.c_str()).x;
  }
  if (hovered)
    tip("%s", h.tip);
}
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
inline void head_row() {
  head_row(ImGui::TableGetColumnCount(), [](int c) { return Head{ImGui::TableGetColumnName(c)}; });
}

// 自适应表的量度 (上帧各列的内容宽 / 表头超出列名的宽) + 本帧表头折不折行
struct Fit {
  std::vector<float> body, extra;
  bool wrap = false;
};
// 列名: '|' 处可折行, wrap 即折成两行, 否则去掉
inline std::string fit_name(const char *h, bool wrap) {
  std::string s = h;
  if (const size_t i = s.find('|'); i != std::string::npos)
    s.replace(i, 1, wrap ? "\n" : "");
  return s;
}
namespace detail {
inline float name_w(const char *h, bool wrap) { return ImGui::CalcTextSize(fit_name(h, wrap).c_str(), nullptr, true).x; }
} // namespace detail
// 开自适应表 (heads = 各列名, '|' = 可折处): 量的是各列内容宽, 不是表宽 (放不下时表已被挤窄, 格里出 ..., 量表宽收不动); 开了配 end_fit
inline bool begin_fit(const char *id, std::span<const char *const> heads, ImGuiTableFlags flags, Fit &f) {
  const int n = static_cast<int>(heads.size());
  const ImVec2 pad0 = ImGui::GetStyle().CellPadding;
  float pad = pad0.x;
  if (f.body.size() == heads.size()) {
    const float avail = ImGui::GetContentRegionAvail().x;
    const auto need = [&](bool wrap) {
      float w = n + 1.0f; // 竖线与外沿
      for (int c = 0; c < n; ++c)
        w += std::max(f.body[c], f.extra[c] + detail::name_w(heads[c], wrap));
      return w;
    };
    // 单行放不下就折, 多出一字宽才展开, 避免读数位数变化时反复折行。
    const float slack = avail - need(false) - 2 * n;
    f.wrap = slack < (f.wrap ? ImGui::GetFontSize() : 0.0f);
    pad = std::clamp((avail - need(f.wrap)) / (2 * n), 1.0f, pad0.x);
  }
  // 相邻列之间是两份 pad。间距取整像素, 避免小数列坐标回流到下一帧的列宽量度。
  pad = std::floor(2 * pad) * 0.5f;
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(pad, pad0.y));
  const bool began = ImGui::BeginTable(id, n, flags);
  ImGui::PopStyleVar();
  return began;
}
inline void end_fit(std::span<const char *const> heads, Fit &f) {
  ImGuiTable *t = ImGui::GetCurrentTable();
  ImGui::EndTable();
  f.body.resize(heads.size());
  f.extra.resize(heads.size());
  for (size_t c = 0; c < heads.size(); ++c) {
    const ImGuiTableColumn &col = t->Columns[static_cast<int>(c)];
    f.body[c] = std::max(col.ContentMaxXFrozen, col.ContentMaxXUnfrozen) - col.WorkMinX;
    f.extra[c] = std::max(0.0f, col.ContentMaxXHeadersIdeal - col.WorkMinX - detail::name_w(heads[c], f.wrap));
  }
}

} // namespace kit
