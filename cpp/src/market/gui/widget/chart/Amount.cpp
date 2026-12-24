// NAV 量能格: 当日逐分钟累计成交额黄线 + 历史同期均值渐变带。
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

// 颜色跟周期走, 不按上下排序。相邻两槽之间若交叉, 两个三角形在交点收尖。
template <class Point>
void band(ImDrawList &dl, const Curves &lines, size_t steps, const Point &point) {
  const auto &fast = lines[1], &slow = lines[2];
  if (fast.y.empty() || slow.y.empty())
    return;
  const auto color = [&](float alpha) { return ImGui::GetColorU32(ImVec4(fast.color.x, fast.color.y, fast.color.z, alpha)); };
  constexpr float opacity = 0.55f;
  const ImU32 ink = color(opacity), clear = color(0.f), mid = color(0.5f * opacity);
  const ImVec2 uv = ImGui::GetFontTexUvWhitePixel();
  const int vertices = static_cast<int>(6 * steps);
  dl.PrimReserve(vertices, vertices);
  ImVec2 a = point(0, fast.y[0]), b = point(0, slow.y[0]);
  for (size_t i = 1; i <= steps; ++i) {
    const size_t s = i * kLastSlot / steps;
    const ImVec2 c = point(s, fast.y[s]), d = point(s, slow.y[s]);
    const float left = a.y - b.y, right = c.y - d.y;
    ImVec2 u = c, v = b;
    ImU32 cu = ink, cv = clear;
    if (left * right < 0.f) {
      const float t = left / (left - right);
      u = v = ImVec2(std::lerp(a.x, c.x, t), std::lerp(a.y, c.y, t));
      cu = cv = mid;
    }
    dl.PrimVtx(a, uv, ink);
    dl.PrimVtx(b, uv, clear);
    dl.PrimVtx(u, uv, cu);
    dl.PrimVtx(c, uv, ink);
    dl.PrimVtx(v, uv, cv);
    dl.PrimVtx(d, uv, clear);
    a = c, b = d;
  }
}

// 迷你图每像素取一个分钟点并保留首末点; 悬停仍按原槽读数。
void mini(const Curves &lines, ImVec2 p, ImVec2 size, float peak) {
  const auto point = [&](size_t s, float y) {
    return ImVec2(p.x + (static_cast<float>(s) + 0.5f) * size.x / kSlots, p.y + size.y - 1.f - (size.y - 2.f) * y / peak);
  };
  constexpr size_t width = static_cast<size_t>(kAmountCellW);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  band(*dl, lines, width, point);
  const Curve &l = lines.front();
  if (l.y.empty())
    return;
  std::array<ImVec2, width + 1> points;
  size_t n = 0;
  for (size_t x = 0; x * kLastSlot / width + 1 < l.count; ++x) {
    const size_t s = x * kLastSlot / width;
    points[n++] = point(s, l.y[s]);
  }
  if (l.count)
    points[n++] = point(l.count - 1, l.y[l.count - 1]);
  const ImU32 col = ImGui::GetColorU32(l.color);
  if (n > 1)
    dl->AddPolyline(points.data(), static_cast<int>(n), col, 0, 1.5f);
  dl->AddCircleFilled(point(l.y.size() - 1, l.y.back()), 1.5f, col);
}

void tip(const Curves &lines, float peak, base::Ymd day, size_t s) {
  ImGui::BeginTooltip();
  ImGui::TextDisabled("%s", md_hm(day, slot_label(static_cast<int>(s))).c_str());
  const Curve &today = lines.front();
  for (size_t k = 0; k < lines.size(); ++k) {
    const Curve &l = lines[k];
    ImGui::TextColored(l.color, "%s", l.name);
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
    ImPlot::SetupFinish();
    ImPlot::PushPlotClipRect();
    band(*ImPlot::GetPlotDrawList(), lines, kLastSlot, [](size_t i, float y) { return ImPlot::PlotToPixels(static_cast<double>(i), y); });
    ImPlot::PopPlotClipRect();
    const double x = static_cast<double>(s);
    ImPlot::SetNextLineStyle(kCrossLine, 1.f);
    ImPlot::PlotInfLines("##cur", &x, 1);
    if (today.count > 1) {
      ImPlot::SetNextLineStyle(today.color, 2.f);
      ImPlot::PlotLine(today.name, today.y.data(), static_cast<int>(today.count));
    }
    for (size_t k = lines.size(); k-- > 0;) {
      const Curve &l = lines[k];
      if (l.y.empty())
        continue;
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
  const ImVec2 size = spark_size(kAmountCellW);
  const AmountView v = amount_of(c, src);
  Curves lines{{
      {"当日", {1.f, 213.f / 255.f, 79.f / 255.f, 1.f}, {}},
      {"5日均", {0.25f, 0.82f, 1.f, 1.f}, {}},
      {"20日均", {0.25f, 0.82f, 1.f, 0.7f}, {}},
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
  mini(lines, p, size, peak);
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
