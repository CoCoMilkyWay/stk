// 行情图的走势列 (Lines 右表 / ASSET 表同一件): 一行一格迷你图 = 该行在叠加图里的线 (同一核 overlay_path) — 见 QuotesPanel.hpp
#include "gui/task_market/ui/QuotesCommon.hpp"
#include "gui/util/Chart.hpp"     // tint
#include "gui/util/Sparkline.hpp" // 走势格 (sparkzero)

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <string>
#include <vector>

namespace GUI::Market {

void SparkBegin(SparkCol &c, const QuoteHub *mk, const OverlayAxis &ax) {
  c.mk = mk;
  c.update(ax, [&](SparkData &d) {
    d = {};
    if (ax.days.empty())
      return;
    if (ax.wall())
      d.ck.emplace(ax.days, ax.fold());
    const auto at = [&](double x) { return d.ck ? d.ck->disp(d.ck->wall(x)) : x; }; // A 股钟 → 走势格横轴 (墙钟 = 显示轴: 各 24h 天等宽, 同叠加图)
    d.x0 = at(-0.5), d.x1 = at(static_cast<double>(ax.days.size() * kSlots) - 0.5);
    for (size_t k = 1; k < ax.days.size(); ++k)
      d.seps.push_back(at(static_cast<double>(k * kSlots) - 0.5));
  });
  if (const PriceView *v = mk ? mk->now().view.get() : nullptr; v && !(c.val.stamp == v->stamp))
    c.val.stamp = v->stamp, c.val.rows.clear();
}

namespace {

// 行 ref 的线: 源换了 / 未算 → 算; 行情未起 / 价格库未发布 / 日轴空 / 无行情键 → 空线 (不留)
const Spark &spark_of(SparkCol &c, Ref ref) {
  static const Spark kNone{};
  if (!c.mk || !c.mk->now().view || !ref.ok() || c.key.days.empty())
    return kNone;
  const Frame &f = c.mk->now();
  const OverlayAxis &ax = c.key;
  SparkData &d = c.val;
  Source src = f.of(ref);
  Spark &s = d.rows[ref];
  if (s.src == src)
    return s;
  s = {.src = std::move(src)};
  Overlay l;
  if (!overlay_path({f, ax, false}, {.ref = ref}, s.src, d.ck ? &*d.ck : nullptr, l))
    return s;
  for (const double x : l.x) {
    s.x.push_back(d.ck ? d.ck->disp(d.ck->wall(x)) : x);
    if (d.ck)
      s.t.push_back(d.ck->wall(x));
  }
  s.y = std::move(l.y);
  s.gray = std::move(l.gray);
  s.open = std::move(l.open);
  return s;
}

} // namespace

double SparkLast(SparkCol &c, Ref ref) {
  const Spark &s = spark_of(c, ref);
  for (size_t j = s.y.size(); j-- > 0;)
    if (std::isfinite(s.y[j]))
      return s.y[j];
  return kNaN;
}

void SparkCell(SparkCol &c, Ref ref) {
  const Spark &s = spark_of(c, ref);
  const SparkData &d = c.val;
  const OverlayAxis &ax = c.key;
  const std::vector<misc::Ymd> &days = ax.days;
  const ImVec2 size(kSparkCellW, ImGui::GetTextLineHeight());
  if (s.x.empty()) {
    ImGui::Dummy(size);
    return;
  }
  const int i = sparkzero(s.x, s.y, d.x0, d.x1, d.seps, size, s.gray, s.open);
  if (i < 0)
    return;
  // 悬停 (同 Alpha 因子表的迷你图): 提示里放大画整条线 (日界 / 0 轴 / 未开市段灰 / 光标所在点), 标题 = 该点的时刻 + 读数 (同叠加图口径)
  const size_t j = static_cast<size_t>(i);
  const auto [day, mn] = d.ck ? wall_when(s.t[j]) : slot_when(s.x[j], days); // 该点的时刻 (墙钟 = 墙钟, A 股钟 = 日轴第 k 日的槽标号)
  const char *unit = ax.suffix();
  ImGui::BeginTooltip();
  ImGui::TextDisabled("%s", md_hm(day, mn).c_str());
  ImGui::SameLine();
  ImGui::TextColored(tint(s.y[j], 0), "%+.2f%s", s.y[j], unit);
  std::vector<double> tx; // 横轴刻度 = 各日起点 (首日 = 域首, 其后 = 日界), 标日轴上该日
  std::vector<std::string> ts;
  tx.push_back(d.x0);
  tx.insert(tx.end(), d.seps.begin(), d.seps.end());
  for (size_t k = 0; k < tx.size() && k < days.size(); ++k) {
    char b[8];
    std::snprintf(b, sizeof(b), "%02d-%02d", days[k] / 100 % 100, days[k] % 100);
    ts.emplace_back(b);
  }
  tx.resize(ts.size());
  std::vector<const char *> tp;
  for (const std::string &t : ts)
    tp.push_back(t.c_str());
  if (ImPlot::BeginPlot("##spark_tip", ImVec2(420, 200), ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoInputs)) {
    ImPlot::SetupAxes(nullptr, nullptr, 0, ImPlotAxisFlags_AutoFit);
    ImPlot::SetupAxisLimits(ImAxis_X1, d.x0, d.x1, ImPlotCond_Always);
    ImPlot::SetupAxisTicks(ImAxis_X1, tx.data(), static_cast<int>(tx.size()), tp.data());
    ImPlot::SetupAxisFormat(ImAxis_Y1, std::string("%.2f").append(unit[0] == '%' ? "%%" : unit).c_str());
    if (!d.seps.empty()) {
      ImPlot::SetNextLineStyle(kRule, 1.f);
      ImPlot::PlotInfLines("##sep", d.seps.data(), static_cast<int>(d.seps.size()));
    }
    const double zero = 0;
    ImPlot::SetNextLineStyle(kRule, 1.f);
    ImPlot::PlotInfLines("##zero", &zero, 1, ImPlotInfLinesFlags_Horizontal);
    std::vector<double> gx, gy, cx, cy; // 未开市段: 灰色画, 实线让开 (同日内栏: gray24 / live24)
    gray24(s.x, s.y, s.gray, -HUGE_VAL, HUGE_VAL, gx, gy);
    live24(s.x, s.y, s.gray, cx, cy);
    if (!gx.empty()) {
      ImPlot::SetNextLineStyle(kShut, 1.5f);
      ImPlot::PlotLine("##g", gx.data(), gy.data(), static_cast<int>(gx.size()));
    }
    ImPlot::SetNextLineStyle(ImVec4(0.85f, 0.85f, 0.85f, 1.f), 1.5f);
    ImPlot::PlotLine("##l", cx.data(), cy.data(), static_cast<int>(cx.size()));
    ImPlot::SetNextLineStyle(kCrossLine, 1.f);
    ImPlot::PlotInfLines("##cur", &s.x[j], 1);
    ImPlot::SetNextMarkerStyle(ImPlotMarker_Circle, 3.5f, tint(s.y[j], 0), IMPLOT_AUTO, tint(s.y[j], 0));
    ImPlot::PlotScatter("##pt", &s.x[j], &s.y[j], 1);
    const ImVec2 pp = ImPlot::GetPlotPos(), ps = ImPlot::GetPlotSize();
    ImPlot::EndPlot();
    if (d.ck) { // 图下方同日内栏的时段横条 (横轴同上: 墙钟显示轴)
      const MktSet lane = ClockLanes(ax.clock);
      session_lanes(*d.ck, -0.5, static_cast<double>(days.size() * kSlots) - 0.5, ImVec2(pp.x, ImGui::GetCursorScreenPos().y), ps.x, lane);
      ImGui::Dummy(ImVec2(ps.x, static_cast<float>(std::ranges::count(lane, true)) * lane_h()));
    }
  }
  ImGui::EndTooltip();
}

} // namespace GUI::Market
