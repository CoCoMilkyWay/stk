// 行情图的走势列 (Lines 右表 / ASSET 表同一件): 一行一格迷你图 = 该行在叠加图里的线 (同一核 overlay_path) — 见 Chart.hpp
#include "market/app/hub/MarketHub.hpp"
#include "market/gui/widget/chart/Common.hpp"
#include "shared/gui/chart/Palette.hpp"   // tint
#include "shared/gui/chart/Sparkline.hpp" // 走势格 (sparkzero)

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <cmath>
#include <string>
#include <vector>

namespace market::gui {

using namespace detail;

void spark_begin(SparkCol &c, const app::MarketHub &mk, const OverlayAxis &ax) {
  c.ready = mk.now().view != nullptr;
  if (!c.begin(ax))
    return;
  c.x0 = c.x1 = 0, c.seps.clear();
  if (ax.days.empty())
    return;
  const Clock24 *ck = c.ck();
  const auto at = [&](double x) { return ck ? ck->disp(ck->wall(x)) : x; }; // A 股钟 → 走势格横轴 (墙钟 = 显示轴: 各 24h 天等宽, 同叠加图)
  c.x0 = at(day_edge(0)), c.x1 = at(day_edge(ax.days.size()));
  for (size_t k = 1; k < ax.days.size(); ++k)
    c.seps.push_back(at(day_edge(k)));
}

namespace {

// 行的线 (src = 该行本帧的源): 键变 → 算; 价格库未发布 / 日轴空 / 无行情键 → 空线 (不留)
const Spark &spark_of(SparkCol &c, const Source &src) {
  static const Spark kNone{};
  if (!c.ready || !src.ref.ok() || c.key.days.empty())
    return kNone;
  const Clock24 *ck = c.ck();
  return c.row(src.ref, {src, c.minute}, [&](Spark &s) {
    s = {};
    Overlay l;
    if (!overlay_path({c.key, false}, {.ref = src.ref}, src, ck, l))
      return;
    s.y = std::move(l.y);
    s.x = std::move(l.x);
    if (ck) {
      s.t.reserve(s.x.size());
      for (double &x : s.x) {
        const double t = ck->wall(x);
        s.t.push_back(t);
        x = ck->disp(t);
      }
    }
    s.gray = std::move(l.gray);
    s.open = std::move(l.open);
    s.bins.build(s.x, s.y, s.gray, c.x0, c.x1, kSparkCellW);
  });
}

} // namespace

double spark_last(SparkCol &c, const Source &src, SparkLast &last) {
  last.update(c.gen, [&](double &v) { v = c.ready && src.ref.ok() && !c.key.days.empty() ? overlay_last(c.key, src, c.ck()) : kNaN; });
  return last.val;
}

void spark_draw(SparkCol &c, const Source &src) {
  const Spark &s = spark_of(c, src);
  const Clock24 *ck = c.ck();
  const OverlayAxis &ax = c.key;
  const std::vector<base::Ymd> &days = ax.days;
  const ImVec2 size(kSparkCellW, ImGui::GetTextLineHeight());
  if (s.x.empty()) {
    ImGui::Dummy(size);
    return;
  }
  const int i = kit::sparkzero(s.x, s.y, c.x0, c.x1, c.seps, size, s.bins, s.open);
  if (i < 0)
    return;
  // 悬停 (同 Alpha 因子表的迷你图): 提示里放大画整条线 (日界 / 0 轴 / 未开市段灰 / 光标所在点), 标题 = 该点的时刻 + 读数 (同叠加图口径)
  const size_t j = static_cast<size_t>(i);
  const auto [day, mn] = ck ? wall_when(s.t[j]) : slot_when(s.x[j], days); // 该点的时刻 (墙钟 = 墙钟, A 股钟 = 日轴第 k 日的槽标号)
  const char *unit = ax.suffix();
  ImGui::BeginTooltip();
  ImGui::TextDisabled("%s", md_hm(day, mn).c_str());
  ImGui::SameLine();
  ImGui::TextColored(kit::tint(s.y[j], 0), "%+.2f%s", s.y[j], unit);
  std::vector<double> tx; // 横轴刻度 = 各日起点 (首日 = 域首, 其后 = 日界), 标日轴上该日
  std::vector<std::string> ts;
  tx.push_back(c.x0);
  tx.insert(tx.end(), c.seps.begin(), c.seps.end());
  for (size_t k = 0; k < tx.size() && k < days.size(); ++k)
    ts.push_back(md(days[k]));
  tx.resize(ts.size());
  std::vector<const char *> tp;
  for (const std::string &t : ts)
    tp.push_back(t.c_str());
  if (ImPlot::BeginPlot("##spark_tip", kit::spark_tip_size(), ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoInputs)) {
    ImPlot::SetupAxes(nullptr, nullptr, 0, ImPlotAxisFlags_AutoFit);
    ImPlot::SetupAxisLimits(ImAxis_X1, c.x0, c.x1, ImPlotCond_Always);
    ImPlot::SetupAxisTicks(ImAxis_X1, tx.data(), static_cast<int>(tx.size()), tp.data());
    ImPlot::SetupAxisFormat(ImAxis_Y1, std::string("%.2f").append(unit[0] == '%' ? "%%" : unit).c_str());
    if (!c.seps.empty()) {
      ImPlot::SetNextLineStyle(kRule, 1.f);
      ImPlot::PlotInfLines("##sep", c.seps.data(), static_cast<int>(c.seps.size()));
    }
    const double zero = 0;
    ImPlot::SetNextLineStyle(kRule, 1.f);
    ImPlot::PlotInfLines("##zero", &zero, 1, ImPlotInfLinesFlags_Horizontal);
    plot_path24("##l", split24(s.x, s.y, s.gray), kCross, 1.5f); // 未开市段灰画, 彩线让开 (同日内栏)
    ImPlot::SetNextLineStyle(kCrossLine, 1.f);
    ImPlot::PlotInfLines("##cur", &s.x[j], 1);
    ImPlot::SetNextMarkerStyle(ImPlotMarker_Circle, 3.5f, kit::tint(s.y[j], 0), IMPLOT_AUTO, kit::tint(s.y[j], 0));
    ImPlot::PlotScatter("##pt", &s.x[j], &s.y[j], 1);
    const ImVec2 pp = ImPlot::GetPlotPos(), ps = ImPlot::GetPlotSize();
    ImPlot::EndPlot();
    if (ck) { // 图下方本行所属时段的横条 (同日内栏; 横轴同上: 墙钟显示轴)
      SessionSet lane{};
      lane[static_cast<size_t>(session_of(src.ref))] = true;
      session_lanes(*ck, day_edge(0), day_edge(days.size()), ImVec2(pp.x, ImGui::GetCursorScreenPos().y), ps.x, lane);
      ImGui::Dummy(ImVec2(ps.x, static_cast<float>(std::ranges::count(lane, true)) * lane_h()));
    }
  }
  ImGui::EndTooltip();
}

} // namespace market::gui
