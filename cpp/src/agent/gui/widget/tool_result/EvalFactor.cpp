// eval_factor 的展示: 与原文同一份版式 (TrialRes::page), 累计分层一节另画
//   左栏三图 (各参数点的窗目标线 / 写进的权重的累计 rIC / 分层图, Inspect 同一份) | 右栏参数点表 (缺省 score 降序; 窗目标线图 ↔ 表悬停联动)
#include "agent/gui/widget/Controls.hpp"
#include "agent/gui/widget/tool_result/Common.hpp"
#include "alpha/gui/widget/Layers.hpp"
#include "lib/factor/stat/model/Roll.hpp"
#include "shared/gui/chart/DayAxis.hpp"   // DayAxis; 经 Palette.hpp: band_col
#include "shared/gui/chart/HoverSync.hpp" // near_line / hot_row / kHotCol
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/table/Sort.hpp" // sheet_sort / sheet_order: 参数点表的表头排序

#include "implot.h"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <limits>
#include <numeric>
#include <vector>

namespace agent::gui {

namespace {

constexpr float kSweepH = 200.0f;            // 窗目标线图的高
constexpr float kCumH = 150.0f;              // 累计 rIC 图的高
constexpr float kLayersH = 300.0f;           // 分层图的高
constexpr float kLineA = 0.55f;              // 非悬停线的不透明度
constexpr float kBestW = 2.0f;               // score 最高的点 (= 写进的权重) 线宽
constexpr const char *kLineName = "窗 mono"; // 窗 mono 线 (stat/model/Roll.hpp summarize 的 wins)

// 线的首个有值日 (首个计入的窗之前 NaN)
size_t first_of(const std::vector<float> &line) {
  size_t d = 0;
  while (d < line.size() && std::isnan(line[d]))
    ++d;
  return d;
}

// 名次色 (pts 已按 score 降序: 下标即名次, 0 = 最好 绿 → 末 = 红)
ImVec4 rank_col(size_t i, size_t n, float a) { return kit::band_col(n > 1 ? static_cast<double>(i) / static_cast<double>(n - 1) : 0.0, a); }

// 左: 各点的窗目标线 (图例只列写进的权重; 纵轴含 0, 画 0 线); 悬停 (本表或上帧图) 的点白粗线画在最上; 返回图上悬停的点 (−1 = 无)
int sweep_plot(const Sweep &sw, int hot, const ImVec2 &size) {
  const size_t n = sw.pts.size(), D = sw.dates.size();
  float lo = 0.f, hi = 0.f;
  for (const Point &p : sw.pts)
    for (const float x : p.line)
      if (!std::isnan(x))
        lo = std::min(lo, x), hi = std::max(hi, x);
  if (!ImPlot::BeginPlot("##sweep_ric", size, ImPlotFlags_NoTitle | ImPlotFlags_NoMenus))
    return -1;
  ImPlot::SetupAxes(nullptr, kLineName, ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_None);
  const float m = (hi > lo ? hi - lo : 1.f) * 0.05f;
  ImPlot::SetupAxisLimits(ImAxis_Y1, lo - m, hi + m, ImPlotCond_Always);
  ImPlot::SetupLegend(ImPlotLocation_NorthWest);
  kit::DayAxis ax = kit::point_days(sw.dates);
  setup_day_axis(ax);
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##zero", &zero, 1, ImPlotInfLinesFlags_Horizontal);
  std::vector<size_t> from(n);
  for (size_t i = 0; i < n; ++i)
    from[i] = first_of(sw.pts[i].line);
  const auto draw = [&](size_t i, const ImVec4 &col, float w, const char *label) {
    if (from[i] >= D)
      return;
    char id[32];
    std::snprintf(id, sizeof(id), "%s##p%zu", label, i);
    ImPlot::SetNextLineStyle(col, w);
    ImPlot::PlotLine(id, sw.pts[i].line.data() + from[i], static_cast<int>(D - from[i]), 1.0, static_cast<double>(from[i]));
  };
  for (size_t i = n; i-- > 0;) // 好的画在上
    if (static_cast<int>(i) != hot)
      draw(i, rank_col(i, n, i == 0 ? 1.0f : kLineA), i == 0 ? kBestW : 1.0f, i == 0 ? "权重" : "");
  if (hot >= 0 && static_cast<size_t>(hot) < n)
    draw(static_cast<size_t>(hot), kit::kHotCol, kit::kHotW, "");
  const int near = kit::near_line(n, [&](size_t i, double x) {
    const long d = std::lround(x);
    return d >= static_cast<long>(from[i]) && d < static_cast<long>(D) ? static_cast<double>(sw.pts[i].line[static_cast<size_t>(d)])
                                                                       : std::numeric_limits<double>::quiet_NaN();
  });
  ImPlot::EndPlot();
  return near;
}

// 写进的权重的累计 rIC (逐日 rIC 逐日累加; 图例带年化 IR; 色同窗目标线图里的权重线)
void cum_plot(const DayTrace &d, size_t n_pts) {
  if (!ImPlot::BeginPlot("##cum_ric", ImVec2(-1, kCumH), ImPlotFlags_NoTitle | ImPlotFlags_NoMenus))
    return;
  ImPlot::SetupAxes(nullptr, "累计 rIC", ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
  ImPlot::SetupLegend(ImPlotLocation_NorthWest);
  kit::DayAxis ax = kit::point_days(d.dates);
  setup_day_axis(ax);
  char label[48];
  std::snprintf(label, sizeof(label), "权重  IR=%+.2f", d.ir);
  ImPlot::SetNextLineStyle(rank_col(0, n_pts, 1.0f), kBestW);
  ImPlot::PlotLine(label, d.cum.data(), static_cast<int>(d.cum.size()));
  ImPlot::EndPlot();
}

// 写进的权重的分层图 (与 Inspect 左上同一份, 恒全段): 分层对数累计 / 光标日截面 / 日收益分布
void layers_view(const TrialRes &k) {
  const DayTrace &d = *k.st.res.daily;
  assert(d.lay.size() == size_t{alpha::gui::layers::kLayerLines} && d.ls.size() == size_t{alpha::gui::layers::kLsLines} && d.turn.size() == size_t{alpha::gui::layers::kLsLines});
  if (!k.lay) {
    const float *lay[alpha::gui::layers::kLayerLines], *ls[alpha::gui::layers::kLsLines];
    for (int i = 0; i < alpha::gui::layers::kLayerLines; ++i)
      lay[i] = d.lay[static_cast<size_t>(i)].data();
    for (int i = 0; i < alpha::gui::layers::kLsLines; ++i)
      ls[i] = d.ls[static_cast<size_t>(i)].data();
    k.lay = std::make_shared<alpha::gui::layers::LayerDerived>();
    alpha::gui::layers::derive_layers(*k.lay, d.dates, lay, ls, d.turn.data());
  }
  roll_layers(*k.lay, k.lay->days);
  alpha::gui::layers::plot_layers(*k.lay, false, k.cursor, ImVec2(-1, kLayersH));
}

// 右: 参数点表 (列头点了排序, 缺省 score 降序); plot_hot = 图上悬停的点 (该行底色亮); 返回表上悬停的点 (−1 = 无)
int sweep_table(const Sweep &sw, int plot_hot, float h) {
  const size_t P = sw.slots.size(), n = sw.pts.size();
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_ScrollX |
                                     ImGuiTableFlags_ScrollY | ImGuiTableFlags_Sortable | ImGuiTableFlags_NoSavedSettings;
  if (!ImGui::BeginTable("##sweep_tbl", static_cast<int>(P) + 1, kFlags, ImVec2(-1, h)))
    return -1;
  ImGui::TableSetupScrollFreeze(static_cast<int>(P), 1);
  for (const std::string &s : sw.slots)
    ImGui::TableSetupColumn(s.c_str());
  ImGui::TableSetupColumn(factor::stat::kScoreName, ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending);
  kit::head_row();
  std::vector<size_t> order(n);
  std::iota(order.begin(), order.end(), size_t{0});
  const kit::SheetSort so = kit::sheet_sort();
  sheet_order(order, so, [&](size_t i) { return so.col < static_cast<int>(P) ? sw.pts[i].v[static_cast<size_t>(so.col)] : sw.pts[i].score; });
  int hot = -1;
  for (const size_t i : order) {
    const Point &p = sw.pts[i];
    ImGui::TableNextRow();
    if (static_cast<int>(i) == plot_hot)
      kit::hot_row();
    ImGui::PushID(static_cast<int>(i));
    for (size_t j = 0; j < P; ++j) {
      ImGui::TableNextColumn();
      const double v = p.v[j];
      if (j == 0) {
        const ImVec2 at = ImGui::GetCursorPos();
        ImGui::Selectable("##row", false, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap);
        if (ImGui::IsItemHovered())
          hot = static_cast<int>(i);
        ImGui::SetCursorPos(at);
      }
      ImGui::TextColored(rank_col(i, n, 1.0f), v == std::round(v) ? "%.0f" : "%.4g", v);
    }
    cell_num(p.score, "%.4f", true);
    ImGui::PopID();
  }
  ImGui::EndTable();
  return hot;
}

// 左 = 窗目标线 / 累计 rIC / 分层 三图上下叠, 右 = 参数点表 (与左栏等高); 无自由参数只画左栏两图
void charts_view(const TrialRes &k) {
  const Result &r = k.st.res;
  const auto days = [&] {
    if (r.daily)
      cum_plot(*r.daily, r.sweep ? r.sweep->pts.size() : 0), layers_view(k);
  };
  if (!r.sweep || r.sweep->slots.empty() || r.sweep->pts.size() < 2 || r.sweep->dates.empty())
    return days();
  const Sweep &sw = *r.sweep;
  heading("参数扫描 (Search 评过 " + std::to_string(sw.pts.size()) + " 个点)");
  if (!ImGui::BeginTable("##charts", 2, ImGuiTableFlags_SizingStretchProp))
    return;
  ImGui::TableSetupColumn("图", ImGuiTableColumnFlags_WidthStretch, 3.0f);
  ImGui::TableSetupColumn("表", ImGuiTableColumnFlags_WidthStretch, 1.0f);
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  const float y0 = ImGui::GetCursorPosY();
  const int near = sweep_plot(sw, k.hot, ImVec2(-1, kSweepH));
  days();
  const float h = ImGui::GetCursorPosY() - y0 - ImGui::GetStyle().ItemSpacing.y;
  ImGui::TableNextColumn();
  const int row = sweep_table(sw, near, h);
  ImGui::EndTable();
  k.hot = near >= 0 ? near : row;
}

} // namespace

void draw_trial(const TrialRes &k) {
  ImGui::PushID(&k);
  draw_page(k.pg, [&](int) {
    if (k.st.res.visible)
      charts_view(k);
  });
  ImGui::PopID();
}

} // namespace agent::gui
