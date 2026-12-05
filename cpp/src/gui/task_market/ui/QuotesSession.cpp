// 行情图的时段与时刻 (日内栏 / NAV 主图 / 走势格同一份): 各市场时段表 → 竖条底色 / 时段横条 / 此刻所在时段; 横轴读数 — 见 QuotesPanel.hpp
#include "gui/task_market/ui/QuotesCommon.hpp"

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <cfloat>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Market {

namespace {

// ---- 24h 轴的时段 (见 PlotSessions24): 各市场一张表, 时刻按市场本地钟 (MktDef::tz); 表外 = 休市 ----
struct WallSpan {
  SessionMkt m;
  int a, b; // [a, b) 本地钟分钟
  const char *name;
  ImU32 lane; // 时段横条的色 (竖条底色同色淡画)
  bool shade; // 涂竖条底色 (竞价 / 午休 / 休市 / 美股常规)
};
constexpr ImU32 kAuction = IM_COL32(255, 170, 60, 210), kBreak = IM_COL32(120, 120, 120, 150), kRegular = IM_COL32(90, 160, 255, 180),
                kExtended = IM_COL32(90, 160, 255, 80);
constexpr WallSpan kWallSpans[] = {
    {kMktA, 9 * 60 + 15, 9 * 60 + 30, "开盘竞价", kAuction, true},
    {kMktA, 9 * 60 + 30, 11 * 60 + 30, "连续竞价", IM_COL32(70, 170, 150, 170), false},
    {kMktA, 11 * 60 + 30, 13 * 60, "午休", kBreak, true},
    {kMktA, 13 * 60, 14 * 60 + 57, "连续竞价", IM_COL32(70, 170, 150, 170), false},
    {kMktA, 14 * 60 + 57, 15 * 60, "收盘竞价", kAuction, true},
    {kMktUS, 4 * 60, 9 * 60 + 28, "盘前", kExtended, false},
    {kMktUS, 9 * 60 + 28, 9 * 60 + 30, "开盘竞价", kAuction, true},
    {kMktUS, 9 * 60 + 30, 15 * 60 + 50, "常规", kRegular, true},
    {kMktUS, 15 * 60 + 50, 16 * 60, "收盘竞价", kAuction, true},
    {kMktUS, 16 * 60, 20 * 60, "盘后", kExtended, false},
    {kMktInner, 21 * 60, 26 * 60 + 30, "夜盘", kExtended, false}, // 品种止于 23:00 / 01:00 / 02:30, 取最长
    {kMktInner, 9 * 60, 10 * 60 + 15, "日盘", IM_COL32(70, 170, 150, 170), false},
    {kMktInner, 10 * 60 + 15, 10 * 60 + 30, "小休", kBreak, true},
    {kMktInner, 10 * 60 + 30, 11 * 60 + 30, "日盘", IM_COL32(70, 170, 150, 170), false},
    {kMktInner, 11 * 60 + 30, 13 * 60 + 30, "午休", kBreak, true},
    {kMktInner, 13 * 60 + 30, 15 * 60, "日盘", IM_COL32(70, 170, 150, 170), false},
    {kMktAsia, 9 * 60, 9 * 60 + 30, "开盘竞价", kAuction, true}, // 港股为代表
    {kMktAsia, 9 * 60 + 30, 12 * 60, "连续交易", IM_COL32(70, 170, 150, 170), false},
    {kMktAsia, 12 * 60, 13 * 60, "午休", kBreak, true},
    {kMktAsia, 13 * 60, 16 * 60, "连续交易", IM_COL32(70, 170, 150, 170), false},
    {kMktAsia, 16 * 60, 16 * 60 + 10, "收盘竞价", kAuction, true},
    {kMktEu, 9 * 60, 17 * 60 + 30, "连续交易", kRegular, true}, // 德 / 法 / 英同一段 (法兰克福钟)
    {kMktEu, 17 * 60 + 30, 17 * 60 + 35, "收盘竞价", kAuction, true},
    {kMktFut, 17 * 60, 18 * 60, "期货日休", kBreak, true}, // CME Globex 每日 17:00–18:00 (美东) 停盘: 美期无根
    {kMktFut, 18 * 60, 41 * 60, "Globex", kExtended, false},
};
constexpr uint32_t kShadeA = 40; // 竖条底色的 alpha (色同横条)
// 墙钟 [w0, w1] 碰到的各段: f(段, 墙钟绝对分 a, b, 本地钟 → 北京时间的偏移 sh [分])
template <class F>
void each_span24(double w0, double w1, F &&f) { // 24h: 一周 7 天各市场都当开市
  for (misc::Ymd d = misc::add_days(wall_when(w0).first, -1); d <= wall_when(w1).first; d = misc::add_days(d, 1))
    for (const WallSpan &s : kWallSpans) {
      const int sh = tz_shift(kMktDefs[s.m].tz, d);
      const double a = wall_abs(d, s.a + sh), b = wall_abs(d, s.b + sh);
      if (b > w0 && a < w1)
        f(s, a, b, sh);
    }
}

} // namespace

std::string hm(int mn) {
  mn = (mn % kMinutes + kMinutes) % kMinutes;
  char s[8];
  std::snprintf(s, sizeof(s), "%02d:%02d", mn / 60, mn % 60);
  return s;
}
std::string md_hm(misc::Ymd d, int mn) {
  char s[8];
  std::snprintf(s, sizeof(s), "%02d-%02d", d / 100 % 100, d % 100);
  return s + (" " + hm(mn));
}
std::string ymd_hm(misc::Ymd d, int mn) { return misc::dash(d) + " " + hm(mn); }

std::pair<misc::Ymd, int> wall_when(double w) {
  const double r = std::round(w), d = std::floor(r / kMinutes);
  return {misc::from_days(std::chrono::sys_days(std::chrono::days(static_cast<long>(d)))), static_cast<int>(r - d * kMinutes)};
}
std::pair<misc::Ymd, int> slot_when(double x, const std::vector<misc::Ymd> &days) {
  const int s = std::max(0, static_cast<int>(std::lround(x))), k = s / kSlots;
  return {static_cast<size_t>(k) < days.size() ? days[static_cast<size_t>(k)] : 0, slot_label(s % kSlots)};
}
std::pair<misc::Ymd, int> when_of(double x, const std::vector<misc::Ymd> &days, const Clock24 *ck) { return ck ? wall_when(ck->wall(x)) : slot_when(x, days); }

// 时段横条 (日内栏下方; 同 OrderFlow 的事件横条): 开着的市场各一条, 自 p0 起宽 w 一条高 lane_h;
//   暗底 = 休市, 各段按段色涂满 (无边框), 放得下的段名写在段内, 市场名压在左端; 悬停一段 → 提示市场 · 段名 · 北京时间 (美股另列美东时间)
//   横轴 = 上方图的 [x0, x1] (A 股钟) 经 ck 的显示轴线性铺满 (非交易时段与图一起折叠)
float lane_h() { return std::floor(ImGui::GetFontSize() * kTagScale) + 2.f; }
void session_lanes(const Clock24 &ck, double x0, double x1, ImVec2 p0, float w, const MktSet &on) {
  const auto pos = [&](double t) { return ck.disp(t); };     // 墙钟 → 横轴
  const auto unpos = [&](double v) { return ck.undisp(v); }; // 横轴 → 墙钟
  const double w0 = ck.wall(x0), w1 = ck.wall(x1), u0 = pos(w0), u1 = pos(w1);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  ImFont *font = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * kTagScale, h = lane_h();
  const auto px = [&](double t) { return p0.x + static_cast<float>((pos(t) - u0) / (u1 - u0)) * w; };
  const ImVec2 mouse = ImGui::GetMousePos();
  const bool hov = ImGui::IsWindowHovered() && mouse.x >= p0.x && mouse.x < p0.x + w;
  const double mw = unpos(u0 + (mouse.x - p0.x) / w * (u1 - u0)); // 鼠标处墙钟
  const auto at = [](double t) { return hm(static_cast<int>(std::lround(t))); };
  for (int m = 0, row = 0; m < kMkts; ++m) {
    if (!on[static_cast<size_t>(m)])
      continue;
    const char *name = kMktDefs[m].name;
    const float y0 = p0.y + static_cast<float>(row++) * h, y1 = y0 + h - 1.f;
    dl->PushClipRect(ImVec2(p0.x, y0), ImVec2(p0.x + w, y1), true);
    dl->AddRectFilled(ImVec2(p0.x, y0), ImVec2(p0.x + w, y1), IM_COL32(0, 0, 0, 90));
    std::string tip = std::string(name) + " · 休市";
    each_span24(w0, w1, [&](const WallSpan &s, double a, double b, int sh) {
      if (s.m != m)
        return;
      const float xa = px(a), xb = std::max(px(b), xa + 1.f);
      dl->AddRectFilled(ImVec2(xa, y0), ImVec2(xb, y1), s.lane);
      if (const ImVec2 ts = font->CalcTextSizeA(fs, FLT_MAX, 0.f, s.name); ts.x + 4.f <= xb - xa)
        dl->AddText(font, fs, ImVec2(0.5f * (xa + xb - ts.x), y0), IM_COL32(255, 255, 255, 200), s.name);
      if (hov && mouse.y >= y0 && mouse.y < y1 && mw >= a && mw < b) {
        tip = std::string(name) + " · " + s.name + "  " + at(a) + "–" + at(b);
        if (sh)
          tip += " (美东 " + at(a - sh) + "–" + at(b - sh) + ")";
      }
    });
    const ImVec2 ns = font->CalcTextSizeA(fs, FLT_MAX, 0.f, name);
    dl->AddRectFilled(ImVec2(p0.x, y0), ImVec2(p0.x + ns.x + 6.f, y1), IM_COL32(20, 20, 24, 220));
    dl->AddText(font, fs, ImVec2(p0.x + 3.f, y0), ImGui::GetColorU32(ImGuiCol_Text), name);
    dl->PopClipRect();
    if (hov && mouse.y >= y0 && mouse.y < y1)
      ImGui::SetTooltip("%s", tip.c_str());
  }
}

MktSet mkts_now() {
  const Wall now = wall_now();
  const double w = wall_abs(now.date, now.i);
  MktSet in{};
  each_span24(w, w, [&](const WallSpan &s, double a, double b, int) {
    if (w >= a && w < b && (s.m == kMktA || s.lane == kRegular || s.lane == kAuction))
      in[s.m] = true;
  });
  return in;
}

MktSet ClockLanes(int clock) {
  MktSet o{};
  for (int m = 0; m < kMkts; ++m)
    o[static_cast<size_t>(m)] = kClockDefs[clock].mkts >> m & 1u;
  return o;
}
MktSet OverlayLanes(const OverlayState &st) {
  MktSet o{};
  for (size_t m = 0; m < o.size(); ++m)
    o[m] = st.picked[m] || st.lane[m];
  return o;
}
MktSet OverlayShade(const OverlayState &st) {
  MktSet o = OverlayLanes(st);
  for (size_t m = 0; m < o.size(); ++m)
    o[m] = o[m] && st.shade[m];
  return o;
}
int MktOf(Ref r) {
  if (!r.is(kForeign))
    return kMktA;
  switch (kForeignDefs[r.key].axis) {
  case AxisId::A:
  case AxisId::Bond:
    return kMktA;
  case AxisId::Inner:
    return kMktInner;
  case AxisId::Hk:
  case AxisId::Tw:
  case AxisId::Kr:
  case AxisId::Au:
  case AxisId::In:
  case AxisId::Id:
    return kMktAsia;
  case AxisId::Eu:
    return kMktEu;
  case AxisId::Us:
  case AxisId::Br:
    return kMktUS;
  case AxisId::FullNy:
    return kMktFut;
  default:
    return -1;
  }
}

void PlotSessions24(const Clock24 &ck, const MktSet &on) {
  const ImPlotRect lim = ImPlot::GetPlotLimits();
  const double w0 = ck.wall(lim.X.Min), w1 = ck.wall(lim.X.Max);
  if (w1 - w0 > static_cast<double>(kSessionDays) * kMinutes)
    return;
  const ImVec2 pp = ImPlot::GetPlotPos(), ps = ImPlot::GetPlotSize();
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  each_span24(w0, w1, [&](const WallSpan &s, double a, double b, int) {
    if (!s.shade || !on[s.m])
      return;
    const float xa = ImPlot::PlotToPixels(ck.axis(a), 0.0).x, xb = std::max(ImPlot::PlotToPixels(ck.axis(b), 0.0).x, xa + 1.f);
    dl->AddRectFilled(ImVec2(xa, pp.y), ImVec2(xb, pp.y + ps.y), (s.lane & ~IM_COL32_A_MASK) | (kShadeA << IM_COL32_A_SHIFT));
  });
  ImPlot::PopPlotClipRect();
}

} // namespace GUI::Market
