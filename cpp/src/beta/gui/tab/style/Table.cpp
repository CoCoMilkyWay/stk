#include "beta/gui/tab/style/Common.hpp"
#include "features/engine/store/file/Lib.hpp" // pool_def / kAllAPool (全A 基准)
#include "lib/base/text/Format.hpp"
#include "shared/gui/chart/HoverSync.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/widget/Tip.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <optional>

namespace beta::gui::detail {

namespace {

constexpr float kHeadScale = 0.8f; // 右表表头字号 (表头常比数值宽, 定列宽)

// 风格 st 下的池数
int count_of(const std::vector<Spec> &v, int st) {
  return static_cast<int>(std::ranges::count_if(v, [&](const Spec &p) { return p.style() == st; }));
}

// 线名: 各段占 slots 宽 (字号倍数) 后 "." 连, 上下行对齐; 不起作用的段灰, 其余 = col
void name_text(const app::StyleLine &l, const ImVec4 &col, const std::array<float, features::pool::kParts> &slots) {
  const ImVec4 gray = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
  ImGui::BeginGroup();
  const std::array<features::pool::Part, features::pool::kParts> ps = features::pool::parts(l.spec);
  for (int i = 0; i < features::pool::kParts; ++i) {
    const features::pool::Part &p = ps[i];
    ImGui::TextColored(p.on ? col : gray, "%s", p.cn.c_str());
    if (i + 1 == features::pool::kParts)
      break;
    ImGui::SameLine(0, 0);
    if (const float pad = slots[i] * ImGui::GetFontSize() - ImGui::CalcTextSize(p.cn.c_str()).x; pad > 0.0f) {
      ImGui::Dummy(ImVec2(pad, 0.0f));
      ImGui::SameLine(0, 0);
    }
    ImGui::TextColored(gray, ".");
    ImGui::SameLine(0, 0);
  }
  ImGui::EndGroup();
}

} // namespace

// 右表: 风格行 (点 = 打开 / 收起) + 打开的风格之下 全A 两行 + 各线 (点行 = 选中 ↔ 去掉, 选中的行底色亮; 有选池态的在前; 底色 = 组内名次; 缺省夏普分位降序);
// 各列逐帧按可见行的内容定宽 (不拉满, 超宽横滚), 行高 = 字高; 只画可见行. 悬停的线 → ui.sync.row
void sheet(TabStyleState &ui, const app::StyleResult *r) {
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings;
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(ImGui::GetStyle().CellPadding.x, 1.0f));
  const bool began = ImGui::BeginTable("##pf_style_tbl", kColBase + kStyleCols, kFlags);
  ImGui::PopStyleVar();
  if (!began)
    return;
  ImGui::TableSetupScrollFreeze(kColBase, 1);
  ImGui::TableSetupColumn("风格 / 参数");
  for (int c = 0; c < kStyleCols; ++c)
    ImGui::TableSetupColumn(kCols[c].name, c == kColSharpePct ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending : 0);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kHeadScale);
  kit::head_row(kColBase + kStyleCols, [](int c) {
    return c == 0 ? kit::Head{"风格 / 参数", "点风格行 = 打开 (跑参数网格) / 收起\n"
                                             "点参数行 = 选为子池 ↔ 去掉 (图上点线同一份); 选中的行底色亮, 有选池态的线恒在前\n"
                                             "名色: 蓝 = 落地, 橙 = 新选, 红 = 落地被去掉"}
                  : kit::Head{kCols[c - kColBase].name, kCols[c - kColBase].tip};
  });
  ImGui::PopFont();
  const bool open_ok = r && r->lack.empty();
  if (open_ok)
    sort_lines(ui, *r, kit::sheet_sort());

  // 平铺的表行: 风格行 / 打开风格之下 (提示 | 全A 两行 + 各线)
  enum RowKind : uint8_t { kRowStyle,
                           kRowNote,
                           kRowBench,
                           kRowLine };
  struct Row {
    RowKind kind;
    uint32_t i;
  };
  std::vector<Row> rows;
  for (int st = 0; st < features::pool::kStyles; ++st) {
    rows.push_back({kRowStyle, static_cast<uint32_t>(st)});
    if (ui.open != st)
      continue;
    if (!open_ok) {
      rows.push_back({kRowNote, 0});
      continue;
    }
    for (int w = 0; w < features::pool::kWeights; ++w)
      if (r->req.grid.bits[features::pool::kDimWeight] >> w & 1)
        rows.push_back({kRowBench, static_cast<uint32_t>(w)});
    for (const uint32_t i : ui.order.val)
      rows.push_back({kRowLine, i});
  }

  // 图上悬停的线: 表滚到其行居中 (悬停起记下原位, 悬停止回原位)
  const std::optional<uint32_t> &plot_hot = ui.sync.plot;
  const auto it = std::ranges::find_if(rows, [&](const Row &w) { return w.kind == kRowLine && w.i == plot_hot; });
  const int jump = ui.sync.follow(it != rows.end() ? static_cast<int>(it - rows.begin()) : -1);

  std::optional<uint32_t> hot;
  const auto cells = [&](const app::StyleLine &l, const float *rk) {
    for (int c = 0; c < kStyleCols; ++c) {
      ImGui::TableSetColumnIndex(kColBase + c);
      const double x = col_val(l, c);
      if (rk && !std::isnan(rk[c]) && kit::rank_tail(rk[c]))
        ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::ColorConvertFloat4ToU32(kit::band_col(rk[c], kit::kRankA)));
      if (std::isfinite(x))
        ImGui::Text(kCols[c].fmt, kCols[c].scale * x);
      else
        ImGui::TextDisabled("%s", base::kNa);
    }
  };
  const float rh = ImGui::GetTextLineHeight();
  constexpr ImGuiTreeNodeFlags kNode = ImGuiTreeNodeFlags_SpanAllColumns | ImGuiTreeNodeFlags_NoTreePushOnOpen;
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(rows.size()));
  if (jump >= 0)
    clip.IncludeItemByIndex(jump);
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const Row &w = rows[static_cast<size_t>(k)];
      ImGui::TableNextRow(ImGuiTableRowFlags_None, rh);
      ImGui::PushID(k);
      ImGui::TableSetColumnIndex(0);
      if (k == jump)
        ImGui::SetScrollHereY(0.5f);
      switch (w.kind) {
      case kRowStyle: {
        const int st = static_cast<int>(w.i);
        const features::pool::StyleDef &sd = features::pool::kStyleDefs[st];
        char label[96];
        std::snprintf(label, sizeof(label), "%s  %s  (落地 %d · 选 %d)", sd.name_cn, sd.code, count_of(ui.landed, st), count_of(ui.chosen, st));
        ImGui::SetNextItemOpen(ui.open == st, ImGuiCond_Always);
        ImGui::TreeNodeEx(label, kNode);
        if (ImGui::IsItemClicked())
          ui.open = ui.open == st ? -1 : st;
        if (ImGui::IsItemHovered())
          kit::tip("%s: 键 = %s\n端: 低 = %s / 高 = %s", sd.name_cn, sd.key, sd.end_cn[0], sd.end_cn[1]);
        break;
      }
      case kRowNote:
        ImGui::Indent();
        ImGui::TextDisabled("%s", r ? r->lack.c_str() : "计算中…");
        ImGui::Unindent();
        break;
      case kRowBench:
        ImGui::Indent();
        ImGui::TextColored(kBenchCol, "%s", features::store::pool_def(features::store::kAllAPool[w.i]).name_cn.c_str());
        ImGui::Unindent();
        cells(r->bench[w.i], nullptr);
        break;
      case kRowLine: {
        const app::StyleLine &l = r->lines[w.i];
        if (w.i == plot_hot)
          kit::hot_row();
        // 整行可点 (先交, AllowOverlap 让名盖在上面); 名格悬停看逐维拆解
        const ImVec2 at = ImGui::GetCursorPos();
        if (ImGui::Selectable("##pick", has(ui.chosen, l.spec), ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap, ImVec2(0, rh)))
          flip(ui, l.spec);
        if (ImGui::IsItemHovered()) {
          hot = w.i;
          if (ImGui::TableGetHoveredColumn() == 0)
            line_tip(ui, *r, w.i);
        }
        ImGui::SetCursorPos(at);
        ImGui::Indent();
        name_text(l, mark_col(ui.marks.val[w.i]), ui.view.val.slots);
        ImGui::Unindent();
        cells(l, ui.view.val.ranks.data() + static_cast<size_t>(w.i) * kStyleCols);
        break;
      }
      }
      ImGui::PopID();
    }
  ImGui::EndTable();
  ui.sync.row = hot;
}

} // namespace beta::gui::detail
