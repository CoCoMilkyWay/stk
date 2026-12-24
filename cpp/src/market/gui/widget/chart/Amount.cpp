// NAV 量能格: 当日逐分钟累计成交额与历史同期均值共用一把尺。
#include "market/app/hub/MarketHub.hpp"
#include "market/gui/widget/chart/Common.hpp"

#include "imgui.h"
#include "implot.h"
#include "lib/base/text/Format.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <span>

namespace market::gui {

using namespace detail;

namespace {

// 日脊已含行情日就取库中该日, 否则取接上的当日。末点直接用日根累计额, 排序不碰分钟根。
struct AmountView {
  const AmountMeans *means = nullptr;
  double now = 0;
};
AmountView amount_of(const AmountCol &c, const Source &src) {
  if (!c.day || !src.ref.ok() || src.ref.kind >= kMarkets)
    return {};
  const Series *h = src.history.get();
  const AmountMeans *means = h && h->amount ? (c.day == h->through ? &h->amount->last : &h->amount->next) : nullptr;
  const Candle *last = src.last();
  return {means, last && last->date == c.day ? last->amount : 0};
}

// 无成交的分钟延用上值; 缺口到末点之间的累计不可知, 留空等补根。
void amount_path(const AmountCol &c, const Source &src, double now, AmountSpark &line) {
  const MinuteView b = src.minutes(src.size() - 1);
  line.count = 0;
  double sum = 0;
  for (size_t s = 0; b && s + 1 < c.slots && !b.hole(s); ++s) {
    if (b.has(s))
      sum += b.cell(s).amount;
    line.today[line.count++] = static_cast<float>(sum);
  }
  line.today[c.slots - 1] = static_cast<float>(now);
  if (line.count + 1 == c.slots)
    ++line.count;
}

struct Curve {
  const char *name;
  ImVec4 color;
  std::span<const float> y;
  size_t count = 0;
  bool has(size_t s) const { return s < count || s + 1 == y.size(); }
};
using Curves = std::array<Curve, 1 + kAmountDays.size()>;

// 累计线单调, 每像素取一个分钟点并保留首末点; 悬停仍按原槽读数。
void mini(const Curve &l, ImVec2 p, ImVec2 size, float peak, bool live) {
  if (l.y.empty())
    return;
  const auto point = [&](size_t s) {
    return ImVec2(p.x + (static_cast<float>(s) + 0.5f) * size.x / kSlots, p.y + size.y - 1.f - (size.y - 2.f) * l.y[s] / peak);
  };
  constexpr size_t width = static_cast<size_t>(kSparkCellW);
  std::array<ImVec2, width + 1> points;
  size_t n = 0;
  for (size_t x = 0; x * kSlots / width + 1 < l.count; ++x)
    points[n++] = point(x * kSlots / width);
  if (l.count)
    points[n++] = point(l.count - 1);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const ImU32 col = ImGui::GetColorU32(l.color);
  if (n > 1)
    dl->AddPolyline(points.data(), static_cast<int>(n), col, 0, live ? 1.5f : 1.f);
  if (live)
    dl->AddCircleFilled(point(l.y.size() - 1), 1.5f, col);
}

void tip(const Curves &lines, float peak, base::Ymd day, size_t s) {
  ImGui::BeginTooltip();
  ImGui::TextDisabled("%s", md_hm(day, slot_label(static_cast<int>(s))).c_str());
  const Curve &today = lines.front();
  for (size_t k = 0; k < lines.size(); ++k) {
    const Curve &l = lines[k];
    ImVec4 col = l.color;
    col.w = std::max(0.7f, col.w);
    ImGui::TextColored(col, "%s", l.name);
    ImGui::SameLine(4.f * ImGui::GetFontSize());
    ImGui::TextUnformatted(l.has(s) ? base::money(l.y[s]).c_str() : "-");
    if (k && today.has(s) && l.has(s) && l.y[s] > 0) {
      ImGui::SameLine(11.f * ImGui::GetFontSize());
      ImGui::Text("%+.1f%%", 100.0 * (static_cast<double>(today.y[s]) / l.y[s] - 1.0));
    }
  }
  if (ImPlot::BeginPlot("##amount_tip", kit::spark_tip_size(), ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoInputs)) {
    ImPlot::SetupAxes(nullptr, nullptr);
    ImPlot::SetupAxisLimits(ImAxis_X1, day_edge(0), day_edge(1), ImPlotCond_Always);
    ImPlot::SetupAxisTicks(ImAxis_X1, day_edge(0), day_edge(1), static_cast<int>(std::size(kHours)), kHours);
    ImPlot::SetupAxisLimits(ImAxis_Y1, 0, peak * 1.05, ImPlotCond_Always);
    ImPlot::SetupAxisFormat(ImAxis_Y1, amount_tick, nullptr);
    const double x = static_cast<double>(s);
    ImPlot::SetNextLineStyle(kCrossLine, 1.f);
    ImPlot::PlotInfLines("##cur", &x, 1);
    for (size_t k = lines.size(); k-- > 0;) {
      const Curve &l = lines[k];
      if (l.y.empty())
        continue;
      if (l.count > 1) {
        ImPlot::SetNextLineStyle(l.color, k ? 1.5f : 2.f);
        ImPlot::PlotLine(l.name, l.y.data(), static_cast<int>(l.count));
      }
      const auto mark = [&](size_t i, float r) {
        ImPlot::GetPlotDrawList()->AddCircleFilled(ImPlot::PlotToPixels(static_cast<double>(i), l.y[i]), r, ImGui::GetColorU32(l.color));
      };
      if (!k)
        mark(l.y.size() - 1, 2.5f);
      if (l.has(s))
        mark(s, 3.5f);
    }
    ImPlot::EndPlot();
  }
  ImGui::EndTooltip();
}

} // namespace

void amount_begin(AmountCol &c, const app::MarketHub &mk) {
  const Frame &f = mk.now();
  base::Ymd day = f.view ? f.view->last() : 0;
  size_t slots = kSlots;
  if (f.stock && f.stock->date && f.stock->date != day) {
    day = f.view ? f.today() : f.stock->date;
    slots = static_cast<size_t>(sec_slot(f.stock->sec) + 1);
  }
  const bool fresh = day != c.day || slots != c.slots;
  if (fresh)
    c.day = day, c.slots = slots, ++c.gen;
  c.begin_rows(fresh);
}

double amount_last(const AmountCol &c, const Source &src) {
  const AmountView v = amount_of(c, src);
  const double ref = v.means ? v.means->front()[c.slots - 1] : 0;
  return v.now > 0 && ref > 0 ? v.now / ref : kNaN;
}

void amount_draw(AmountCol &c, const Source &src) {
  const ImVec2 size = spark_size();
  const AmountView v = amount_of(c, src);
  Curves lines{{
      {"当日", {0.25f, 0.82f, 1.f, 1.f}, {}},
      {"5日均", {0.25f, 0.82f, 1.f, 0.65f}, {}},
      {"20日均", {0.25f, 0.82f, 1.f, 0.4f}, {}},
  }};
  if (v.now > 0) {
    const AmountSpark &a = c.row(src.ref, src, [&](AmountSpark &l) { amount_path(c, src, v.now, l); });
    lines[0].y = std::span(a.today).first(c.slots), lines[0].count = a.count;
  }
  if (v.means)
    for (size_t k = 0; k < v.means->size(); ++k)
      if ((*v.means)[k].back() > 0)
        lines[k + 1].y = (*v.means)[k], lines[k + 1].count = kSlots;
  float peak = 0;
  for (const Curve &l : lines)
    if (!l.y.empty())
      peak = std::max(peak, l.y.back());
  if (!(peak > 0)) {
    ImGui::Dummy(size);
    return;
  }
  const ImVec2 p = ImGui::GetCursorScreenPos();
  const bool hover = kit::spark_hover(size);
  for (size_t k = lines.size(); k-- > 0;)
    mini(lines[k], p, size, peak, k == 0);
  if (hover) {
    const float u = std::clamp((ImGui::GetMousePos().x - p.x) / (size.x - 1.f), 0.f, 1.f);
    size_t s = static_cast<size_t>(std::lround(u * kLastSlot));
    // 末点所在像素优先读末点。
    if (v.now > 0 && std::abs(static_cast<int>(s) - static_cast<int>(c.slots - 1)) <= std::ceil(0.5f * kSlots / size.x))
      s = c.slots - 1;
    const float x = p.x + (static_cast<float>(s) + 0.5f) * size.x / kSlots;
    ImGui::GetWindowDrawList()->AddLine({x, p.y}, {x, p.y + size.y}, ImGui::GetColorU32(kCrossLine));
    tip(lines, peak, c.day, s);
  }
}

} // namespace market::gui
