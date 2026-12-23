#include "shared/gui/table/Columns.hpp"
#include "imgui_internal.h"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Tip.hpp"

#include <algorithm>
#include <cmath>

namespace kit {

void head_cell(const Head &h) {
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

void head_row() {
  head_row(ImGui::TableGetColumnCount(), [](int c) { return Head{ImGui::TableGetColumnName(c)}; });
}

std::string fit_name(const char *h, bool wrap) {
  std::string s = h;
  if (const size_t i = s.find('|'); i != std::string::npos)
    s.replace(i, 1, wrap ? "\n" : "");
  return s;
}

static float name_w(const char *h, bool wrap) { return ImGui::CalcTextSize(fit_name(h, wrap).c_str(), nullptr, true).x; }

bool begin_fit(const char *id, std::span<const char *const> heads, ImGuiTableFlags flags, Fit &f) {
  const int n = static_cast<int>(heads.size());
  const ImVec2 pad0 = ImGui::GetStyle().CellPadding;
  float pad = pad0.x;
  if (f.body.size() == heads.size()) {
    const float avail = ImGui::GetContentRegionAvail().x;
    const auto need = [&](bool wrap) {
      float w = n + 1.0f; // 竖线与外沿
      for (int c = 0; c < n; ++c)
        w += std::max(f.body[c], f.extra[c] + name_w(heads[c], wrap));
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

void end_fit(std::span<const char *const> heads, Fit &f) {
  ImGuiTable *t = ImGui::GetCurrentTable();
  ImGui::EndTable();
  f.body.resize(heads.size());
  f.extra.resize(heads.size());
  for (size_t c = 0; c < heads.size(); ++c) {
    const ImGuiTableColumn &col = t->Columns[static_cast<int>(c)];
    f.body[c] = std::max(col.ContentMaxXFrozen, col.ContentMaxXUnfrozen) - col.WorkMinX;
    f.extra[c] = std::max(0.0f, col.ContentMaxXHeadersIdeal - col.WorkMinX - name_w(heads[c], f.wrap));
  }
}

} // namespace kit
