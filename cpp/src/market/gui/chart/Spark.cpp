// 行情图的走势列 (Lines 右表 / ASSET 表同一件): 一行一格迷你图 = 该行在叠加图里的线 (同一核 overlay_path) — 见 Chart.hpp
#include "lib/kit/chart/Palette.hpp"   // tint
#include "lib/kit/chart/Sparkline.hpp" // 走势格 (sparkzero)
#include "market/gui/chart/Common.hpp"

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <string>
#include <vector>

namespace market::gui {

using namespace detail;

void spark_begin(SparkCol &c, const app::MarketHub &mk, const OverlayAxis &ax) {
  c.mk = &mk;
  const Clock24 *ck = ax.wall() ? c.clock.of(ax.days, ax.fold()) : nullptr;
  c.update(ax, [&](SparkData &d) {
    d = {};
    if (ax.days.empty())
      return;
    const auto at = [&](double x) { return ck ? ck->disp(ck->wall(x)) : x; }; // A 股钟 → 走势格横轴 (墙钟 = 显示轴: 各 24h 天等宽, 同叠加图)
    d.x0 = at(day_edge(0)), d.x1 = at(day_edge(ax.days.size()));
    for (size_t k = 1; k < ax.days.size(); ++k)
      d.seps.push_back(at(day_edge(k)));
  });
  if (const PriceView *v = mk.now().view.get(); v && !(c.val.stamp == v->stamp))
    c.val.stamp = v->stamp, c.val.rows.clear();
  std::erase_if(c.val.rows, [](const auto &x) { return !x.second.visible; });
  for (auto &[ref, row] : c.val.rows)
    row.visible = false;
}

namespace {

// 行的线 (src = 该行本帧的源): 源换了 / 未算 → 算; 价格库未发布 / 日轴空 / 无行情键 → 空线 (不留)
const Spark &spark_of(SparkCol &c, const Source &src, Spark *scratch = nullptr) {
  static const Spark kNone{};
  assert(c.mk && "spark_begin 未调");
  if (!c.mk->now().view || !src.ref.ok() || c.key.days.empty())
    return kNone;
  const Frame &f = c.mk->now();
  const Clock24 *ck = c.ck();
  // 排序扫全表只取末值, 不让屏外行的分钟序列进入绘图缓存。
  Spark &s = scratch && !c.val.rows.contains(src.ref) ? *scratch : c.val.rows[src.ref];
  if (!scratch)
    s.visible = true;
  if (s.src == src)
    return s;
  s = {.src = src, .visible = s.visible};
  Overlay l;
  if (!overlay_path({f, c.key, false}, {.ref = src.ref}, s.src, ck, l))
    return s;
  s.y = std::move(l.y);
  if (&s == scratch)
    return s;
  for (const double x : l.x) {
    s.x.push_back(ck ? ck->disp(ck->wall(x)) : x);
    if (ck)
      s.t.push_back(ck->wall(x));
  }
  s.gray = std::move(l.gray);
  s.open = std::move(l.open);
  s.bins.build(s.x, s.y, s.gray, c.val.x0, c.val.x1, kSparkCellW);
  return s;
}

} // namespace

double spark_last(SparkCol &c, const Source &src, SparkLast &last) {
  last.update(c.gen, [&](double &v) {
    Spark tmp;
    const Spark &s = spark_of(c, src, &tmp);
    v = kNaN;
    for (size_t j = s.y.size(); j-- > 0;)
      if (std::isfinite(s.y[j])) {
        v = s.y[j];
        break;
      }
  });
  return last.val;
}

void spark_draw(SparkCol &c, const Source &src) {
  const Spark &s = spark_of(c, src);
  const SparkData &d = c.val;
  const Clock24 *ck = c.ck();
  const OverlayAxis &ax = c.key;
  const std::vector<base::Ymd> &days = ax.days;
  const ImVec2 size(kSparkCellW, ImGui::GetTextLineHeight());
  if (s.x.empty()) {
    ImGui::Dummy(size);
    return;
  }
  const int i = kit::sparkzero(s.x, s.y, d.x0, d.x1, d.seps, size, s.bins, s.open);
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
  tx.push_back(d.x0);
  tx.insert(tx.end(), d.seps.begin(), d.seps.end());
  for (size_t k = 0; k < tx.size() && k < days.size(); ++k)
    ts.push_back(md(days[k]));
  tx.resize(ts.size());
  std::vector<const char *> tp;
  for (const std::string &t : ts)
    tp.push_back(t.c_str());
  if (ImPlot::BeginPlot("##spark_tip", kit::spark_tip_size(), ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoInputs)) {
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
