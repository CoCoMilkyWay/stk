#include "shared/gui/table/Sheet.hpp"
#include "shared/gui/chart/Palette.hpp"

#include <cstdarg>
#include <cstdio>

namespace kit {

float sheet_width(float avail) {
  constexpr float kCells = 100.0f, kMaxFrac = 0.5f;
  const ImGuiStyle &st = ImGui::GetStyle();
  return std::min(kCells * ImGui::CalcTextSize("0").x + 2.0f * (st.WindowPadding.x + st.ChildBorderSize), avail * kMaxFrac);
}

NumCell num_cell(const ImVec4 &col, const char *fmt, ...) {
  NumCell c;
  va_list ap;
  va_start(ap, fmt);
  std::vsnprintf(c.s, sizeof(c.s), fmt, ap);
  va_end(ap);
  c.col = col, c.w = ImGui::CalcTextSize(c.s).x;
  return c;
}

void draw_cell(const SheetCell &c, float w) {
  if (std::isfinite(c.rank) && rank_tail(c.rank))
    ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::ColorConvertFloat4ToU32(band_col(c.rank, kRankA)));
  ImGui::SetCursorPosX(ImGui::GetCursorPosX() + w - c.text.w);
  ImGui::TextColored(c.text.col, "%s", c.text.s);
}

void SheetGrid::settle(std::span<const size_t> blocks, bool only_part) {
  const size_t n = nc(), R = rows();
  cw.resize(n);
  for (size_t c = 0; c < n; ++c) {
    if (only_part && !part[c])
      continue;
    if (good[c])
      for (size_t b = 0; b + 1 < blocks.size(); ++b) {
        SheetCell *x = cells.data() + blocks[b] * n + c;
        rank_by(blocks[b + 1] - blocks[b], good[c], [&](size_t i) { return x[i * n].key; }, [&](size_t i, double u) { x[i * n].rank = u; });
      }
    cw[c] = ImGui::CalcTextSize(cols[c].name.c_str()).x;
    for (size_t t = 0; t < R; ++t)
      cw[c] = std::max(cw[c], cells[t * n + c].text.w);
  }
}

} // namespace kit
