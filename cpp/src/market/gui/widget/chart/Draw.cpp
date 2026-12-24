// 行情各图共用的画件 (日内栏 / NAV 主图 / 走势格 / 个股图同一份): 日 / 时刻读数, 24h 线的两种段, 交易时段表 (Session.hpp) → 竖条底色 / 时段横条 / 此刻所在时段,
//   线上的成交点 / 账户读数 — 见 chart/Draw.hpp
#include "market/gui/widget/chart/Common.hpp"
#include "shared/gui/chart/Palette.hpp" // kUp / kDn / kFlat

#include "imgui.h"
#include "implot.h"
#include "lib/base/text/Format.hpp"
#include "shared/gui/widget/Tip.hpp"
#include "shared/gui/widget/Widget.hpp" // toggle_btn (区间档位条)

#include <algorithm>
#include <cassert>
#include <cfloat>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <optional>
#include <span>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace market::gui {

using namespace detail;

int detail::amount_tick(double v, char *buf, int size, void *) { return std::snprintf(buf, static_cast<size_t>(size), "%s", base::money(std::max(v, 0.0)).c_str()); }

namespace {

// ---- 区间档位 (span_d0 / span_bar) ----
// d 往前推 m 个月 (落到不存在的日 → 该月末日)
base::Ymd months_before(base::Ymd d, int m) {
  namespace ch = std::chrono;
  ch::year_month_day y{base::to_days(d)};
  y -= ch::months{m};
  if (!y.ok())
    y = y.year() / y.month() / ch::last;
  return base::from_days(ch::sys_days{y});
}
// 区间 [d0, d1) 的日历长度 = 整月 months + 余日 days (起点前收 → 末日; span_d0 的逆): 起点前收可落在 [前一交易日, 首日前一天] 任一天
//   (首日无前一交易日 → 往前至多一周), 取最整的一天 (余日 0 → 余日整周 → 余日最少)
struct SpanLen {
  int months = 0, days = 0;
};
SpanLen span_len(const std::vector<base::Ymd> &dates, int d0, int d1) {
  assert(0 <= d0 && d0 < d1 && d1 <= static_cast<int>(dates.size()));
  const base::Ymd end = dates[static_cast<size_t>(d1 - 1)], last = base::add_days(dates[static_cast<size_t>(d0)], -1);
  const base::Ymd first = d0 > 0 ? dates[static_cast<size_t>(d0 - 1)] : base::add_days(last, -6);
  const auto rank = [](const SpanLen &l) { return std::tuple(l.days != 0, l.days % 7 != 0, l.days); };
  std::optional<SpanLen> best;
  for (base::Ymd x = first; x <= last; x = base::add_days(x, 1)) {
    int m = std::max(0, base::months_full(x, end) + 1);
    while (m > 0 && months_before(end, m) < x)
      --m;
    const SpanLen l{m, static_cast<int>((base::to_days(months_before(end, m)) - base::to_days(x)).count())};
    if (!best || rank(l) < rank(*best))
      best = l;
  }
  return *best;
}

// ---- 24h 轴的时段 (见 plot_sessions24): 交易时段表各行的段, 时刻按其本地钟; 段外 = 休市 ----
// 段色 [SessionKind] (时段横条; 竖条底色同色淡画): 竞价 / 连续 / 盘前盘后 / 休
constexpr ImU32 kKindCol[] = {IM_COL32(232, 163, 58, 150), IM_COL32(63, 160, 150, 90), IM_COL32(90, 141, 238, 60), IM_COL32(120, 126, 138, 90)};
constexpr uint32_t kShadeA = 40; // 竖条底色的 alpha (色同横条)
ImU32 kind_col(SessionKind k) { return kKindCol[static_cast<size_t>(k)]; }
// 段涂竖条底色: 竞价 / 休恒涂, 连续段看行 (SessionDef::shade), 盘前盘后不涂
bool shaded(const SessionDef &s, const SessionSeg &g) { return g.kind == SessionKind::Call || g.kind == SessionKind::Rest || (g.kind == SessionKind::Trade && s.shade); }

} // namespace

std::string md(base::Ymd d) {
  char s[8];
  std::snprintf(s, sizeof(s), "%02d-%02d", d / 100 % 100, d % 100);
  return s;
}
std::string hm(int mn) { return base::hm((mn % kMinutes + kMinutes) % kMinutes); }
std::string md_hm(base::Ymd d, int mn) { return md(d) + " " + hm(mn); }
std::string ymd_hm(base::Ymd d, int mn) { return base::dash(d) + " " + hm(mn); }

std::pair<base::Ymd, int> wall_when(double w) {
  const double r = std::round(w), d = std::floor(r / kMinutes);
  return {base::from_days(std::chrono::sys_days(std::chrono::days(static_cast<long>(d)))), static_cast<int>(r - d * kMinutes)};
}
std::pair<base::Ymd, int> slot_when(double x, const std::vector<base::Ymd> &days) {
  const long k = day_at(x);
  return {k >= 0 && static_cast<size_t>(k) < days.size() ? days[static_cast<size_t>(k)] : 0, slot_label(slot_at(x))};
}
std::pair<base::Ymd, int> when_of(double x, const std::vector<base::Ymd> &days, const Clock24 *ck) { return ck ? wall_when(ck->wall(x)) : slot_when(x, days); }
double cross_x(double mx, size_t nd, const Clock24 *ck) {
  assert(nd > 0);
  return ck ? ck->axis(std::round(ck->wall(mx))) : std::clamp(std::round(mx), 0.0, slot_x(nd - 1, kLastSlot));
}

// 时段横条 (日内栏下方; 同 OrderFlow 的事件横条): 开着的时段各一条, 自 p0 起宽 w 一条高 lane_h;
//   暗底 = 休市, 各段按段色涂满 (无边框), 放得下的段名写在段内, 时段名压在左端; 悬停一段 → 提示时段 · 段名 · 北京时间 (非北京钟另列当地时间)
//   横轴 = 上方图的 [x0, x1] (A 股钟) 经 ck 的显示轴线性铺满 (非交易时段与图一起折叠)
float detail::lane_h() { return std::floor(ImGui::GetFontSize() * kTagScale) + 2.f; }
void detail::session_lanes(const Clock24 &ck, double x0, double x1, ImVec2 p0, float w, const SessionSet &on) {
  const auto pos = [&](double t) { return ck.disp(t); };     // 墙钟 → 横轴
  const auto unpos = [&](double v) { return ck.undisp(v); }; // 横轴 → 墙钟
  const double w0 = ck.wall(x0), w1 = ck.wall(x1), u0 = pos(w0), u1 = pos(w1);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  ImFont *font = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * kTagScale, h = lane_h();
  const auto px = [&](double t) { return p0.x + static_cast<float>((pos(t) - u0) / (u1 - u0)) * w; };
  const ImVec2 mouse = ImGui::GetMousePos();
  const bool hover = ImGui::IsWindowHovered() && mouse.x >= p0.x && mouse.x < p0.x + w;
  const double mw = unpos(u0 + (mouse.x - p0.x) / w * (u1 - u0)); // 鼠标处墙钟
  const auto at = [](double t) { return hm(static_cast<int>(std::lround(t))); };
  for (int x = 0, row = 0; x < kSessionCount; ++x) {
    if (!on[static_cast<size_t>(x)])
      continue;
    const char *name = kSessions[x].name;
    const float y0 = p0.y + static_cast<float>(row++) * h, y1 = y0 + h - 1.f;
    dl->PushClipRect(ImVec2(p0.x, y0), ImVec2(p0.x + w, y1), true);
    dl->AddRectFilled(ImVec2(p0.x, y0), ImVec2(p0.x + w, y1), IM_COL32(0, 0, 0, 90));
    std::string tip = std::string(name) + " · 休市";
    session_each(static_cast<SessionId>(x), w0, w1, true, [&](const SessionSeg &g, double a, double b, int sh) {
      const float xa = px(a), xb = std::max(px(b), xa + 1.f);
      dl->AddRectFilled(ImVec2(xa, y0), ImVec2(xb, y1), kind_col(g.kind));
      if (const ImVec2 ts = font->CalcTextSizeA(fs, FLT_MAX, 0.f, g.name); ts.x + 4.f <= xb - xa)
        dl->AddText(font, fs, ImVec2(0.5f * (xa + xb - ts.x), y0), IM_COL32(255, 255, 255, 200), g.name);
      if (hover && mouse.y >= y0 && mouse.y < y1 && mw >= a && mw < b) {
        tip = std::string(name) + " · " + g.name + "  " + at(a) + "–" + at(b);
        if (sh)
          tip += " (当地 " + at(a - sh) + "–" + at(b - sh) + ")";
      }
    });
    const ImVec2 ns = font->CalcTextSizeA(fs, FLT_MAX, 0.f, name);
    dl->AddRectFilled(ImVec2(p0.x, y0), ImVec2(p0.x + ns.x + 6.f, y1), IM_COL32(20, 20, 24, 220));
    dl->AddText(font, fs, ImVec2(p0.x + 3.f, y0), ImGui::GetColorU32(ImGuiCol_Text), name);
    dl->PopClipRect();
    if (hover && mouse.y >= y0 && mouse.y < y1)
      kit::tip("%s", tip.c_str());
  }
}

SessionSet detail::sessions_now() {
  const Wall now = wall_now();
  const double w = wall_abs(now.date, now.i);
  SessionSet in{};
  for (int x = 0; x < kSessionCount; ++x)
    session_each(static_cast<SessionId>(x), w, w + 1, true, [&](const SessionSeg &g, double a, double b, int) {
      if (w >= a && w < b && g.kind != SessionKind::Ext)
        in[static_cast<size_t>(x)] = true;
    });
  return in;
}

SessionId session_of(Ref r) { return r.is(kForeign) ? kForeignDefs[r.key].venue.session : SessionId::A; }

Path24 split24(std::span<const double> x, std::span<const double> y, std::span<const uint8_t> gray) {
  Path24 p;
  gray24(x, y, gray, -HUGE_VAL, HUGE_VAL, p.gx, p.gy);
  live24(x, y, gray, p.cx, p.cy);
  return p;
}
void plot_path24(const char *label, const Path24 &p, const ImVec4 &col, float w, ImPlotItemFlags flags) {
  ImPlot::SetNextLineStyle(col, w);
  ImPlot::PlotLine(label, p.cx.data(), p.cy.data(), static_cast<int>(p.cx.size()), flags);
  if (p.gx.empty())
    return;
  ImPlot::SetNextLineStyle(kShut, 1.5f);
  ImPlot::PlotLine((std::string(label) + "_idle").c_str(), p.gx.data(), p.gy.data(), static_cast<int>(p.gx.size()), ImPlotItemFlags_NoLegend | ImPlotItemFlags_NoFit);
}

void plot_sessions24(const Clock24 &ck, const SessionSet &on) {
  const ImPlotRect lim = ImPlot::GetPlotLimits();
  const double w0 = ck.wall(lim.X.Min), w1 = ck.wall(lim.X.Max);
  if (w1 - w0 > static_cast<double>(kSessionDays) * kMinutes)
    return;
  const ImVec2 pp = ImPlot::GetPlotPos(), ps = ImPlot::GetPlotSize();
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  for (int x = 0; x < kSessionCount; ++x)
    if (on[static_cast<size_t>(x)])
      session_each(static_cast<SessionId>(x), w0, w1, true, [&](const SessionSeg &g, double a, double b, int) {
        if (!shaded(kSessions[x], g))
          return;
        const float xa = ImPlot::PlotToPixels(ck.axis(a), 0.0).x, xb = std::max(ImPlot::PlotToPixels(ck.axis(b), 0.0).x, xa + 1.f);
        dl->AddRectFilled(ImVec2(xa, pp.y), ImVec2(xb, pp.y + ps.y), (kind_col(g.kind) & ~IM_COL32_A_MASK) | (kShadeA << IM_COL32_A_SHIFT));
      });
  ImPlot::PopPlotClipRect();
}

constexpr float kDotMin = 2.5f, kDotMax = 4.5f; // 成交点三角的半边长 [px]: 买卖总额 0 → 图内最大 (按平方根)
constexpr float kDotTiny = 2.3f;                // 主图成交点的圆点半径 [px]
const TradeDot *plot_trade_dots(std::span<const TradeDot> dots, bool tiny) {
  double top = 0;
  for (const TradeDot &d : dots)
    top = std::max(top, d.m->amount[live::kBuy] + d.m->amount[live::kSell]);
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  const ImVec2 mp = ImGui::GetMousePos();
  const bool hover = ImPlot::IsPlotHovered();
  float best = kit::kNearPx;
  const TradeDot *near = nullptr;
  ImPlot::PushPlotClipRect();
  for (const TradeDot &d : dots) {
    const ImVec2 c = ImPlot::PlotToPixels(d.x, d.y);
    const live::Sides<double> &a = d.m->amount;
    const bool buy = a[live::kBuy] >= a[live::kSell];
    const ImU32 col = ImGui::ColorConvertFloat4ToU32(buy ? kit::kUp : kit::kDn);
    const float r = kDotMin + (top > 0 ? (kDotMax - kDotMin) * static_cast<float>(std::sqrt((a[live::kBuy] + a[live::kSell]) / top)) : 0.f), h = r * 0.8f;
    if (tiny)
      dl->AddCircleFilled(c, kDotTiny, col);
    else if (buy)
      dl->AddTriangleFilled(ImVec2(c.x, c.y - r), ImVec2(c.x + r, c.y + h), ImVec2(c.x - r, c.y + h), col);
    else
      dl->AddTriangleFilled(ImVec2(c.x, c.y + r), ImVec2(c.x - r, c.y - h), ImVec2(c.x + r, c.y - h), col);
    if (const float dd = std::hypot(mp.x - c.x, mp.y - c.y); hover && dd < best)
      best = dd, near = &d;
  }
  ImPlot::PopPlotClipRect();
  return near;
}

void trade_tip(const TradeMark &m) {
  ImGui::Text("成交 %s–%s · 买 %s / 卖 %s", md_hm(m.date, slot_label(m.slot) - 1).c_str(), hm(slot_label(m.slot + m.span - 1)).c_str(),
              base::money(m.amount[live::kBuy]).c_str(), base::money(m.amount[live::kSell]).c_str());
  for (const TradeSec &x : m.secs)
    for (const int side : live::kSides)
      if (const double a = x.amount[side]; a > 0)
        ImGui::TextColored(side > 0 ? kit::kUp : kit::kDn, "%s %s %s %s (%.0f股)", side > 0 ? "买" : "卖", x.code.c_str(), x.name.c_str(), base::money(a).c_str(), x.qty[side]);
}

void equity_tip(const EquityPt &p) {
  ImGui::Text("复权净资产 %s", base::money(p.adj).c_str());
  ImGui::TextColored(p.dd_adj < -0.5 ? kit::kDn : kit::kFlat, "复权回撤 %.2f%% (%s)", 100.0 * p.dd_pct, base::money(p.dd_adj).c_str());
  ImGui::TextColored(p.dd_real < -0.5 ? kit::kDn : kit::kFlat, "真正回撤 %s", base::money(p.dd_real).c_str());
}

int span_d0(const std::vector<base::Ymd> &dates, SpanId s) {
  const SpanDef &d = kSpanDefs[s];
  const base::Ymd from = months_before(base::add_days(dates.back(), -d.days), d.months);
  return static_cast<int>(std::min(base::upper(dates, from), dates.size() - 1));
}

std::optional<SpanId> span_bar(const std::vector<base::Ymd> &dates, int d0, int d1) {
  const int D = static_cast<int>(dates.size());
  const SpanLen len = D > 0 && d0 < d1 ? span_len(dates, d0, d1) : SpanLen{};
  const int n[kSpanIds] = {len.days / 7, len.months % 12, len.months % 120 / 12, len.months / 120}; // [SpanId] 份数
  std::optional<SpanId> hit;
  ImGui::BeginDisabled(D == 0);
  for (int i = kSpanIds - 1; i >= 0; --i) {
    const SpanDef &s = kSpanDefs[i];
    if (i != kSpanIds - 1)
      ImGui::SameLine(0, 2);
    const int s0 = D > 0 ? span_d0(dates, static_cast<SpanId>(i)) : 0;
    const std::string label = base::strf("%d%s###span%d", n[i] * s.step, s.unit, i);
    if (kit::toggle_btn(label.c_str(), D > 0 && d0 == s0 && d1 == D, n[i] == 0))
      hit = static_cast<SpanId>(i);
    if (D > 0 && ImGui::IsItemHovered())
      kit::tip("点 = %s: %s ~ %s", s.name, base::dash(dates[static_cast<size_t>(s0)]).c_str(), base::dash(dates.back()).c_str());
  }
  ImGui::EndDisabled();
  ImGui::SameLine(0, 4);
  if (len.days % 7)
    ImGui::Text("%d日", len.days % 7);
  else
    ImGui::TextDisabled("0日");
  return hit;
}

} // namespace market::gui
