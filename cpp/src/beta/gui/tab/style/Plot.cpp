#include "beta/gui/tab/style/Common.hpp"
#include "features/engine/store/file/Lib.hpp" // pool_def / kAllAPool (全A 基准)
#include "implot.h"
#include "lib/base/time/Date.hpp"
#include "shared/gui/chart/Chart.hpp"
#include "shared/gui/chart/DayAxis.hpp"
#include "shared/gui/chart/HoverSync.hpp"
#include "shared/gui/chart/Palette.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <limits>

namespace beta::gui::detail {

constexpr float kIdleA = 0.4f;      // 未选线的不透明度
constexpr float kFadeA = 0.12f;     // 悬停网格取值时, 其余线的不透明度
constexpr float kTagScale = 0.85f;  // 线尾小字字号
constexpr size_t kIdlePts = 200000; // 未选线合计画点上限 (超了按等步长抽点; 有选池态 / 悬停的线画全点)

// 累计中位夏普图 (回测区间内, 各线自首个满一年的窗起): 全A 灰; 线色 = 中位夏普名次 (悬停网格维 = 该维取值色, 悬停到取值 = 只亮该取值的线),
// 未选细线 (合计点数超上限按步长抽点), 有选池态的粗线, 悬停白粗线; 点悬停的线 = 选中 ↔ 去掉; 图上悬停的线 → ui.sync.plot
void plot(TabStyleState &ui, const app::StyleResult &r, const ImVec2 &size) {
  const size_t E = r.d1, n = r.lines.size(); // E = 区间末日 + 1
  if (ui.fit_gen != r.req.gen)
    ImPlot::SetNextAxesToFit();
  ui.fit_gen = r.req.gen;
  if (!ImPlot::BeginPlot("##style_med", size, ImPlotFlags_NoTitle | ImPlotFlags_NoLegend | ImPlotFlags_NoMenus))
    return;
  ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_None, ImPlotAxisFlags_None);
  kit::DayAxis ax = kit::point_days(r.dates); // 日界 = 该日点位 (同区间条的把手)
  setup_day_axis(ax);
  std::vector<kit::EndTag> tags;
  char id[24];
  // 线 l 自首个满一年的窗 (from) 起到区间末日每 step 日一点; tag = 线尾小字 (nullptr = 不标)
  const auto draw = [&](const app::StyleLine &l, const ImVec4 &col, float w, size_t step, const std::string *tag) {
    if (l.from >= E)
      return;
    ImPlot::SetNextLineStyle(col, w);
    ImPlot::PlotLine(id, l.med.data() + l.from, static_cast<int>((E - 1 - l.from) / step + 1), static_cast<double>(step), static_cast<double>(l.from), 0, 0,
                     static_cast<int>(step * sizeof(float)));
    if (tag)
      tags.push_back({ImPlot::PlotToPixels(static_cast<double>(E - 1), l.med[E - 1]), ImGui::ColorConvertFloat4ToU32(col), *tag});
  };
  for (int w = 0; w < features::pool::kWeights; ++w)
    if (r.req.grid.bits[features::pool::kDimWeight] >> w & 1) {
      const std::string name = features::store::pool_def(features::store::kAllAPool[w]).name_cn;
      std::snprintf(id, sizeof(id), "##bench%d", w);
      draw(r.bench[w], kBenchCol, 1.5f, 1, &name);
    }
  const auto &view = ui.view.val;
  const int k = kit::near_line(view.paint.size(), [&](size_t j, double x) {
    const app::StyleLine &l = r.lines[view.paint[j]];
    const long d = std::lround(x);
    return d >= static_cast<long>(l.from) && d < static_cast<long>(E) ? static_cast<double>(l.med[static_cast<size_t>(d)])
                                                                      : std::numeric_limits<double>::quiet_NaN();
  });
  const int near = k >= 0 ? static_cast<int>(view.paint[static_cast<size_t>(k)]) : -1;
  const ImGuiIO &io = ImGui::GetIO(); // 松手且没拖过 = 点 (拖动归平移)
  if (near >= 0 && ImGui::IsMouseReleased(ImGuiMouseButton_Left) &&
      io.MouseDragMaxDistanceSqr[ImGuiMouseButton_Left] < io.MouseDragThreshold * io.MouseDragThreshold)
    flip(ui, r.lines[static_cast<size_t>(near)].spec);
  if (near >= 0)
    ui.sync.plot = static_cast<uint32_t>(near);
  const int hot = ui.sync.hot() ? static_cast<int>(*ui.sync.hot()) : -1;
  const uint16_t bits = ui.dim >= 0 ? r.req.grid.slots(ui.dim) : 0;
  const auto color = [&](size_t i, Mark m) {
    if (ui.dim >= 0)
      return dim_col(bits, features::pool::slot(r.lines[i].spec, ui.dim));
    if (m != kMarkNone)
      return mark_col(m);
    const float u = view.ranks[i * kStyleCols + kColSharpeMed];
    return std::isnan(u) ? kNoneCol : kit::band_col(u, 1.0f);
  };
  size_t idle = 0;
  for (const uint32_t i : view.paint)
    if (ui.marks.val[i] == kMarkNone)
      idle += E - r.lines[i].from;
  const size_t step = std::max<size_t>(1, (idle + kIdlePts - 1) / kIdlePts);
  const int focus = ui.dim >= 0 ? ui.val : -1;
  const auto lit = [&](uint32_t i) { return focus >= 0 && features::pool::slot(r.lines[i].spec, ui.dim) == focus; };
  // 层 = 悬停取值的线 · 2 + 有选池态 (自下而上): 悬停到取值时其余线淡出, 该取值的线不透明加粗
  for (const int layer : {0, 1, 2, 3})
    for (const uint32_t i : view.paint) {
      const Mark m = ui.marks.val[i];
      const bool marked = m != kMarkNone, up = lit(i);
      if ((up ? 2 : 0) + (marked ? 1 : 0) != layer || static_cast<int>(i) == hot)
        continue;
      ImVec4 c = color(i, m);
      if (focus >= 0 && !up)
        c.w = kFadeA;
      else if (!marked && !up)
        c.w = kIdleA;
      std::snprintf(id, sizeof(id), "##l%u", i);
      draw(r.lines[i], c, marked ? 2.5f : up ? 1.5f
                                             : 1.0f,
           marked ? 1 : step, marked ? &ui.names.val[i] : nullptr);
    }
  if (hot >= 0 && hot < static_cast<int>(n)) {
    std::snprintf(id, sizeof(id), "##hot");
    draw(r.lines[static_cast<size_t>(hot)], kit::kHotCol, kit::kHotW, 1, &ui.names.val[static_cast<size_t>(hot)]);
  }
  draw_end_tags(tags, kTagScale, ImPlot::GetPlotPos().x + ImPlot::GetPlotSize().x);
  if (near >= 0)
    line_tip(ui, r, static_cast<size_t>(near));
  ImPlot::EndPlot();
}

// 区间条 (range_bar): 底线 = 全A 等权全程净值 (log); 选段 = 回测区间 → ui.lo / ui.hi (全段 = 0 不限)
void range(TabStyleState &ui, const app::StyleResult &r, const ImVec2 &size) {
  const int D = static_cast<int>(r.dates.size());
  kit::DayRange &rg = ui.range;
  rg.d0 = static_cast<int>(base::lower(r.dates, ui.lo));
  rg.d1 = ui.hi ? static_cast<int>(base::upper(r.dates, ui.hi)) : D;
  if (!ImPlot::BeginPlot("##style_range", size,
                         ImPlotFlags_NoTitle | ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoBoxSelect | ImPlotFlags_NoMouseText))
    return;
  ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_None, ImPlotAxisFlags_NoDecorations | ImPlotAxisFlags_AutoFit);
  ImPlot::SetupAxisLimits(ImAxis_X1, 0.0, static_cast<double>(D), ImPlotCond_Always);
  kit::DayAxis ax = kit::point_days(r.dates);
  setup_day_axis(ax);
  ImPlot::SetupAxisScale(ImAxis_Y1, ImPlotScale_Log10);
  ImPlot::SetNextLineStyle(kBenchCol, 1.0f);
  ImPlot::PlotLine("##style_range_nav", r.nav.data(), D);
  range_bar(rg, r.dates, 1.0);
  ImPlot::EndPlot();
  ui.lo = rg.d0 == 0 ? 0 : r.dates[static_cast<size_t>(rg.d0)];
  ui.hi = rg.d1 == D ? 0 : r.dates[static_cast<size_t>(rg.d1 - 1)];
}

} // namespace beta::gui::detail
