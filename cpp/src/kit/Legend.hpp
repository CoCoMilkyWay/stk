#pragma once

// 图例矩阵 (自绘, 叠在当前图左上角; Market NAV / VAL / MARGIN 主图例与 CTA 参数轨迹同一件, 各处只填表):
//   行 = 行头 (名) + 各列一格; 列 = 文本列 | 开关列 (格 = ImPlot item(行, 开关号), nullptr = 该行无此格, 只写字);
//   开关格 = 色块 (实心 = 显示, 空框 = 隐; 格有字 → 色块贴左缘, 否则居中), 点格切该项; 点行头 / 开关列头切整行 / 整列 (有显示的 → 全隐, 否则全显);
//   列头右对齐 (只色块的列居中), 文本列头灰; 字右对齐, 字色 0 = 随显隐 (开关格 = 该项, 文本格 = 行有显示 → 字色, 否则灰). 返回悬停 + 框;
//   可折叠 (open 非空): 细节列 (LgCol::detail) 只在展开时画, 列头行左端一个箭头切换; 折起时细节列的开关照算 (点行头仍切整行)

#include "imgui.h"
#include "imgui_internal.h" // ImRect, ButtonBehavior
#include "implot.h"
#include "implot_internal.h" // ImPlotItem

#include <algorithm>
#include <cassert>
#include <cfloat>
#include <cmath>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace kit {

// 格按钮: 叠在图上 (AllowOverlap), 按下即触发; hover = 悬停
inline bool lg_btn(const ImRect &r, const char *id, bool &hover) {
  bool held = false;
  const ImGuiID gid = ImGui::GetID(id);
  ImGui::KeepAliveID(gid);
  return ImGui::ButtonBehavior(r, gid, &hover, &held, ImGuiButtonFlags_AllowOverlap | ImGuiButtonFlags_PressedOnClick);
}
// R 行 × C 列, item(r, c) = 该格的 item (nullptr = 该行无此格); 整行 / 整列 (r0 / c0 = −1 = 不限): 集合里有显示的 → 全隐, 否则全显
template <class Item>
bool lg_any(int R, int C, int r0, int c0, const Item &item) {
  for (int r = 0; r < R; ++r)
    for (int c = 0; c < C; ++c)
      if ((r0 < 0 || r == r0) && (c0 < 0 || c == c0) && item(r, c) && item(r, c)->Show)
        return true;
  return false;
}
template <class Item>
void lg_flip(int R, int C, int r0, int c0, const Item &item) {
  const bool any = lg_any(R, C, r0, c0, item);
  for (int r = 0; r < R; ++r)
    for (int c = 0; c < C; ++c)
      if (ImPlotItem *it = item(r, c); it && (r0 < 0 || r == r0) && (c0 < 0 || c == c0))
        it->Show = !any;
}

// 字: 字号 = 字体 × kLgScale, 行高 = 字号; 框内边距 kLgPad
inline constexpr float kLgScale = 0.8f;
inline constexpr ImVec2 kLgPad(4.f, 2.f);
struct LgFont {
  ImFont *font = ImGui::GetFont();
  float fs = ImGui::GetFontSize() * kLgScale;
  float w(const char *s) const { return font->CalcTextSizeA(fs, FLT_MAX, 0.f, s).x; }
  void text(ImDrawList &dl, const ImVec2 &at, ImU32 col, const char *s) const { dl.AddText(font, fs, at, col, s); }
};

struct LgCol {
  const char *head;
  int toggle = -1;     // 开关号 (−1 = 文本列)
  bool detail = false; // 细节列 (可折叠时只在展开时画)
};
struct LgRow {
  const char *name;
  ImU32 col; // 名色 (行有显示时)
};
struct LgCell {
  std::string text; // 空 = 无字
  ImU32 col = 0;    // 字色 (0 = 随显隐)
  ImVec4 sw[2]{};   // 开关格色块: 左 / 右 (同色 = 实心)
};
// 悬停: on = 在行头 / 开关列头 / 开关格上 (r / t = 其行 / 开关号, −1 = 整列 / 整行); row = 所在行 (框内任意处; −1 = 列头行 / 框外); fold = 在折叠箭头上
struct LgHover {
  bool on = false;
  int r = -1, t = -1;
  int row = -1;
  bool fold = false;
  ImRect box;
  bool at(int r0, int t0) const { return on && (r < 0 || r == r0) && (t < 0 || t == t0); }
};
// 左上角 o (绘图区内); 格 = cells [行][列]; open = 展开态 (nullptr = 不可折叠, 全画)
template <class Item>
LgHover legend(const char *id, const ImVec2 &o, std::span<const LgCol> cols, std::span<const LgRow> rows, std::span<const LgCell> cells, const Item &item, bool *open = nullptr) {
  LgHover h;
  const int R = static_cast<int>(rows.size()), C = static_cast<int>(cols.size());
  assert(cells.size() == rows.size() * cols.size());
  if (R == 0)
    return h;
  const int T = static_cast<int>(std::ranges::count_if(cols, [](const LgCol &k) { return k.toggle >= 0; }));
  std::vector<ImPlotItem *> its(static_cast<size_t>(R * T)); // 先于下面的 PushID 取齐: item 的 ID 随当前 ID 栈 (须同画线处)
  for (int r = 0; r < R; ++r)
    for (int t = 0; t < T; ++t)
      its[static_cast<size_t>(r * T + t)] = item(r, t);
  const auto item_at = [&](int r, int t) { return its[static_cast<size_t>(r * T + t)]; };
  const auto cell = [&](int r, int c) -> const LgCell & { return cells[static_cast<size_t>(r * C + c)]; };
  const LgFont lf;
  const float th = lf.fs, sw = th * 0.7f, gx = ImGui::GetStyle().ItemSpacing.x, sg = 0.3f * th;
  const bool foldable = open && std::ranges::any_of(cols, [](const LgCol &k) { return k.detail; });
  const auto shown = [&](int c) { return !foldable || *open || !cols[static_cast<size_t>(c)].detail; };
  float w_head = foldable ? th : 0.f; // 列头行左端的折叠箭头占一字高
  for (const LgRow &r : rows)
    w_head = std::max(w_head, lf.w(r.name));
  std::vector<float> w(static_cast<size_t>(C)), xc(static_cast<size_t>(C));
  std::vector<uint8_t> bare(static_cast<size_t>(C)); // 只色块的开关列
  float x = o.x + kLgPad.x + w_head;
  for (int c = 0; c < C; ++c) {
    const size_t k = static_cast<size_t>(c);
    if (!shown(c)) {
      xc[k] = x;
      continue;
    }
    bare[k] = cols[k].toggle >= 0;
    w[k] = lf.w(cols[k].head);
    for (int r = 0; r < R; ++r) {
      const LgCell &e = cell(r, c);
      bare[k] &= e.text.empty();
      w[k] = std::max(w[k], (cols[k].toggle < 0 ? 0.f : e.text.empty() ? sw
                                                                       : sw + sg) +
                                lf.w(e.text.c_str()));
    }
    xc[k] = x + gx;
    x = xc[k] + w[k];
  }
  h.box = ImRect(o, ImVec2(x + kLgPad.x, o.y + 2.f * kLgPad.y + static_cast<float>(R + 1) * th));
  const auto y_row = [&](int r) { return h.box.Min.y + kLgPad.y + static_cast<float>(r + 1) * th; }; // r = −1 → 列头行
  const auto any = [&](int r0, int t0) { return lg_any(R, T, r0, t0, item_at); };
  const auto on_hover = [&](int r, int t) { h.on = true, h.r = r, h.t = t; };
  ImGui::PushID(id);
  bool bg = false;
  lg_btn(h.box, "##bg", bg);
  ImDrawList &dl = *ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  dl.AddRectFilled(h.box.Min, h.box.Max, ImPlot::GetStyleColorU32(ImPlotCol_LegendBg));
  dl.AddRect(h.box.Min, h.box.Max, ImPlot::GetStyleColorU32(ImPlotCol_LegendBorder));
  const ImU32 c_text = ImGui::GetColorU32(ImGuiCol_Text), c_dis = ImGui::GetColorU32(ImGuiCol_TextDisabled),
              c_hover = ImGui::GetColorU32(ImGuiCol_PlotLinesHovered);
  if (foldable) { // 折叠箭头: 列头行左端
    const ImRect rf(ImVec2(h.box.Min.x + kLgPad.x, y_row(-1)), ImVec2(h.box.Min.x + kLgPad.x + th, y_row(-1) + th));
    if (lg_btn(rf, "##fold", h.fold))
      *open = !*open;
    ImGui::RenderArrow(&dl, rf.Min, h.fold ? c_hover : c_dis, *open ? ImGuiDir_Down : ImGuiDir_Right, kLgScale);
  }
  for (int c = 0; c < C; ++c) {
    const size_t k = static_cast<size_t>(c);
    const LgCol &col = cols[k];
    if (!shown(c))
      continue;
    const float tw = lf.w(col.head);
    const ImRect rc(ImVec2(xc[k], y_row(-1)), ImVec2(xc[k] + w[k], y_row(-1) + th));
    const ImVec2 at(bare[k] ? rc.Min.x + (w[k] - tw) * 0.5f : rc.Max.x - tw, rc.Min.y);
    if (col.toggle < 0) {
      lf.text(dl, at, c_dis, col.head);
      continue;
    }
    ImGui::PushID(c);
    bool hover = false;
    if (lg_btn(rc, "##c", hover))
      lg_flip(R, T, -1, col.toggle, item_at);
    ImGui::PopID();
    if (hover)
      on_hover(-1, col.toggle);
    lf.text(dl, at, hover ? c_hover : any(-1, col.toggle) ? c_text
                                                          : c_dis,
            col.head);
  }
  for (int r = 0; r < R; ++r) {
    const float y = y_row(r);
    ImGui::PushID(r);
    { // 行头
      const ImRect rr(ImVec2(h.box.Min.x + kLgPad.x, y), ImVec2(h.box.Min.x + kLgPad.x + w_head, y + th));
      bool hover = false;
      if (lg_btn(rr, "##r", hover))
        lg_flip(R, T, r, -1, item_at);
      if (hover)
        on_hover(r, -1);
      lf.text(dl, rr.Min, hover ? c_hover : any(r, -1) ? rows[static_cast<size_t>(r)].col
                                                       : c_dis,
              rows[static_cast<size_t>(r)].name);
    }
    for (int c = 0; c < C; ++c) {
      const size_t k = static_cast<size_t>(c);
      if (!shown(c))
        continue;
      const LgCell &e = cell(r, c);
      bool on = cols[k].toggle < 0 && any(r, -1);
      if (const int t = cols[k].toggle; t >= 0 && item_at(r, t)) { // 整格可点
        ImPlotItem *it = item_at(r, t);
        ImGui::PushID(c);
        bool hover = false;
        if (lg_btn(ImRect(ImVec2(xc[k], y), ImVec2(xc[k] + w[k], y + th)), "##t", hover))
          it->Show = !it->Show;
        ImGui::PopID();
        if (hover)
          on_hover(r, t);
        const ImVec2 s0(bare[k] ? xc[k] + (w[k] - sw) * 0.5f : xc[k], y + (th - sw) * 0.5f), s1(s0.x + sw, s0.y + sw);
        if (!it->Show) {
          dl.AddRect(s0, s1, hover ? c_text : c_dis);
        } else {
          ImVec4 a = e.sw[0], b = e.sw[1];
          a.w *= hover ? 0.75f : 1.f, b.w *= hover ? 0.75f : 1.f;
          const ImU32 ua = ImGui::ColorConvertFloat4ToU32(a), ub = ImGui::ColorConvertFloat4ToU32(b);
          dl.AddRectFilledMultiColor(s0, s1, ua, ub, ub, ua);
        }
        on = it->Show;
      }
      if (!e.text.empty())
        lf.text(dl, ImVec2(xc[k] + w[k] - lf.w(e.text.c_str()), y), e.col ? e.col : on ? c_text
                                                                                       : c_dis,
                e.text.c_str());
    }
    ImGui::PopID();
  }
  ImPlot::PopPlotClipRect();
  ImGui::PopID();
  if (h.on)
    h.row = h.r;
  else if (const int i = static_cast<int>(std::floor((ImGui::GetMousePos().y - y_row(0)) / th)); bg && i >= 0 && i < R)
    h.row = i;
  return h;
}
} // namespace kit
