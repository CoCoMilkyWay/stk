#include "shared/gui/chart/DayAxis.hpp"
#include "shared/gui/theme/Theme.hpp"

namespace kit {

int ymd_text(char *buf, int size, base::Ymd y, int mn) {
  const int n = std::snprintf(buf, static_cast<size_t>(size), "%02d/%02d/%02d", base::year_of(y) % 100, base::month_of(y), base::mday_of(y));
  return mn < 0 ? n : n + std::snprintf(buf + n, static_cast<size_t>(size - n), " %02d:%02d", mn / 60, mn % 60);
}

When DayAxis::when(double v) const {
  if (pick)
    return pick(v);
  const auto idx = std::views::iota(size_t{0}, dates.size());
  const long d = static_cast<long>(std::ranges::partition_point(idx, [&](size_t k) { return x(k) <= v; }) - idx.begin());
  return when_at(dates, std::max(d - 1, 0L));
}

int DayAxis::text(double v, char *buf, int size) const {
  const When t = when(v);
  return t.day ? ymd_text(buf, size, t.day, t.mn) : std::snprintf(buf, static_cast<size_t>(size), " ");
}

static long day_period(base::Ymd y, int u) {
  if (u == kTickWeek) // 1970-01-01 是周四: +3 ⇒ 周一换周
    return (static_cast<long>(base::to_days(y).time_since_epoch().count()) + 3) / 7;
  return u == kTickMonth ? base::ym_of(y) : base::year_of(y);
}

static bool day_tick_on(const DayAxis &a, size_t d, int u) { return u == kTickDay || d == 0 || day_period(a.dates[d - 1], u) != day_period(a.dates[d], u); }

static float day_label_w(int u) {
  constexpr const char *kSample[] = {"00/00/00", "00/00/00", "0000/00", "00"};
  return ImGui::CalcTextSize(kSample[u]).x * kDayLabelGap;
}

DayTicks day_ticks(const DayAxis &a, const ImPlotRange &r, float px) {
  assert(a.xs.empty() || a.xs.size() == a.dates.size());
  const auto idx = std::views::iota(size_t{0}, a.dates.size());
  DayTicks o;
  o.d0 = static_cast<size_t>(std::ranges::partition_point(idx, [&](size_t d) { return a.x(d) < r.Min; }) - idx.begin());
  o.d1 = static_cast<size_t>(std::ranges::partition_point(idx, [&](size_t d) { return a.x(d) <= r.Max; }) - idx.begin());
  for (; o.u < kTickYear; ++o.u) {
    size_t n = 0;
    for (size_t d = o.d0; d < o.d1 && n <= kDayTickMax; ++d)
      n += day_tick_on(a, d, o.u);
    if (n <= kDayTickMax && static_cast<double>(n) * day_label_w(o.u) <= px)
      break;
  }
  return o;
}

static void day_locator(ImPlotTicker &t, const ImPlotRange &r, float px, bool, ImPlotFormatter, void *ud) {
  const DayAxis &a = *static_cast<const DayAxis *>(ud);
  const auto [u, d0, d1] = day_ticks(a, r, px);
  const double ppx = px / (r.Max - r.Min), lw = day_label_w(u);
  double last = -HUGE_VAL; // 上个刻度的像素 x
  char s[16];
  for (size_t d = d0; d < d1; ++d) {
    if (!day_tick_on(a, d, u))
      continue;
    const double p = (a.x(d) - r.Min) * ppx;
    const bool room = p - last >= lw; // 竖线恒画, 标签放不下 (离上个标签不足一个标签宽) 才略
    if (room)
      last = p;
    const base::Ymd y = a.dates[d];
    if (u == kTickYear)
      std::snprintf(s, sizeof(s), "%02d", base::year_of(y) % 100);
    else if (u == kTickMonth)
      std::snprintf(s, sizeof(s), "%04d/%02d", base::year_of(y), base::month_of(y));
    else
      ymd_text(s, sizeof(s), y);
    t.AddTick(a.x(d), true, 0, room, s);
  }
}

DayAxis point_days(std::span<const base::Ymd> dates) {
  return {dates, 1.0, 0.0, {}, [dates](double v) { return when_at(dates, std::lround(v)); }};
}

static int day_axis_fmt(double v, char *buf, int size, void *ud) { return static_cast<const DayAxis *>(ud)->text(v, buf, size); }

void setup_day_axis(const DayAxis &a) {
  ImPlot::SetupAxisFormat(ImAxis_X1, day_axis_fmt, const_cast<DayAxis *>(&a));
  ImPlot::GetCurrentPlot()->Axes[ImAxis_X1].Locator = day_locator;
}

static double day_step(const DayAxis &a, double lo, double hi, double min, int u, int dir) {
  double o = std::numeric_limits<double>::quiet_NaN();
  for (size_t d = 0; d < a.dates.size(); ++d) {
    const double t = a.x(d);
    if (dir > 0 ? t > hi - min : t >= lo)
      break;
    if ((dir < 0 || t > lo) && day_tick_on(a, d, u)) {
      o = t;
      if (dir > 0)
        break;
    }
  }
  return o;
}

void XView::track(bool arm) {
  if (frame_ != ImGui::GetFrameCount())
    frame_ = ImGui::GetFrameCount(), hover = arm_ = false;
  const ImPlotRange r = ImPlot::GetPlotLimits().X;
  mx_ = std::clamp(ImPlot::GetPlotMousePos().x, r.Min, r.Max);
  if (ImPlot::IsPlotHovered()) {
    r_ = r, wpx_ = std::max(1.f, ImPlot::GetPlotSize().x), hover = true, arm_ = arm, px_ = (r.Max - r.Min) / wpx_;
    ImGui::SetKeyOwner(ImGuiKey_MouseWheelY, ImPlot::GetCurrentPlot()->ID); // 占住滚轮 (不滚外层窗口)
  }
  if (!boxing())
    return;
  const ImVec2 pos = ImPlot::GetPlotPos(), size = ImPlot::GetPlotSize();
  const float a = ImPlot::PlotToPixels(std::min(box_, mx_), 0.0).x, b = ImPlot::PlotToPixels(std::max(box_, mx_), 0.0).x;
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  dl->AddRectFilled(ImVec2(a, pos.y), ImVec2(b, pos.y + size.y), ImGui::GetColorU32(theme::fade(theme::kGrab, 0.16f)));
  for (const float e : {a, b})
    dl->AddLine(ImVec2(e, pos.y), ImVec2(e, pos.y + size.y), ImGui::GetColorU32(theme::fade(theme::kGrab, 0.63f)));
  ImPlot::PopPlotClipRect();
}

bool XView::settle(const XLimits &l) {
  if (frame_ != ImGui::GetFrameCount() - 1) // 上帧没有图起来
    hover = arm_ = false;
  const double a = lo, b = hi;
  const ImGuiIO &io = ImGui::GetIO();
  const auto cells = [&](double d, int dir) { // 宽 d 的格数取整 (dir: −1 下取 / 0 就近 / +1 上取); 连续 = 原值
    const double u = d / l.q;
    return l.q > 0 ? (dir < 0 ? std::floor(u) : dir > 0 ? std::ceil(u)
                                                        : std::round(u)) *
                         l.q
                   : d;
  };
  const auto grid = [&](double x, int dir) { return cells(x - l.e, dir) + l.e; }; // x 吸附到格界
  if (hover && arm_ && ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left))
    lo = l.h0, hi = l.h1, box_ = kNaN;
  else if (hover && arm_ && ImGui::IsMouseClicked(ImGuiMouseButton_Left))
    box_ = mx_, box_px_ = io.MousePos.x;
  if (boxing() && !ImGui::IsMouseReleased(ImGuiMouseButton_Left)) {
    ImGui::SetMouseCursor(ImGuiMouseCursor_ResizeEW);
  } else if (boxing()) {
    const double x0 = grid(std::min(box_, mx_), -1), x1 = grid(std::max(box_, mx_), 1);
    if (std::abs(io.MousePos.x - box_px_) >= kPx && x1 - x0 >= l.min)
      lo = x0, hi = x1;
    box_ = kNaN;
  }
  if (hover && ImGui::IsMouseClicked(ImGuiMouseButton_Right))
    pan_ = io.MousePos.x, pan_lo_ = lo, pan_hi_ = hi, pan_px_ = px_;
  if (!std::isnan(pan_) && !ImGui::IsMouseDown(ImGuiMouseButton_Right)) {
    pan_ = kNaN;
  } else if (!std::isnan(pan_)) {
    const double d = cells((io.MousePos.x - pan_) * pan_px_, 0);
    lo = pan_lo_ - d, hi = pan_hi_ - d;
    ImGui::SetMouseCursor(ImGuiMouseCursor_ResizeAll);
  }
  if (hover && io.MouseWheel != 0) {
    int k = 0; // 走过的刻度数
    if (l.days)
      for (const int u = day_ticks(*l.days, r_, wpx_).u, n = std::max(1, static_cast<int>(std::lround(std::abs(io.MouseWheel)))); k < n; ++k) {
        const double s = day_step(*l.days, lo, hi, l.min, u, io.MouseWheel > 0 ? 1 : -1);
        if (std::isnan(s))
          break;
        lo = s;
      }
    if (k == 0) {
      double w = cells((hi - lo) * std::pow(kWheel, io.MouseWheel), 0);
      if (l.q > 0 && w == cells(hi - lo, 0)) // 格太少缩不动: 至少挪一格
        w += io.MouseWheel > 0 ? -l.q : l.q;
      lo = hi - std::clamp(w, l.min, l.b1 - l.b0);
    }
  }
  const double w = std::min(hi - lo, l.b1 - l.b0);
  lo = grid(std::clamp(lo, l.b0, l.b1 - w), 0), hi = grid(lo + w, 0);
  return lo != a || hi != b;
}

void range_bar(DayRange &rg, const std::vector<base::Ymd> &dates, double day_w) {
  const int D = static_cast<int>(dates.size());
  if (D == 0)
    return;
  std::vector<int> ms; // 吸附点 = 月初下标, 末尾补 D
  for (int i = 0; i < D; ++i)
    if (i == 0 || dates[i] / 100 != dates[i - 1] / 100)
      ms.push_back(i);
  ms.push_back(D);
  const int K = static_cast<int>(ms.size()) - 1;
  const auto near_k = [&](double day, int lo, int hi) { // ms[lo..hi] 里离 day 最近的那个的下标
    int best = lo;
    for (int k = lo + 1; k <= hi; ++k)
      if (std::abs(ms[k] - day) < std::abs(ms[best] - day))
        best = k;
    return best;
  };
  const ImPlotRect lim = ImPlot::GetPlotLimits();
  const auto px_of = [&](int day) { return ImPlot::PlotToPixels(day * day_w, lim.Y.Min).x; };
  const ImVec2 pp = ImPlot::GetPlotPos(), ps = ImPlot::GetPlotSize(), mp = ImGui::GetMousePos();
  const double mday = ImPlot::GetPlotMousePos().x / day_w;
  constexpr float kGrab = 7.0f; // 把手抓取半宽 (px)
  int over = 0;                 // 鼠标下: 1 左把手 / 2 右把手 / 3 段内
  if (mp.x >= pp.x && mp.x <= pp.x + ps.x && mp.y >= pp.y && mp.y <= pp.y + ps.y && ImGui::IsWindowHovered(ImGuiHoveredFlags_AllowWhenBlockedByActiveItem)) {
    const float x0 = px_of(rg.d0), x1 = px_of(rg.d1);
    over = std::abs(mp.x - x0) <= kGrab ? 1 : std::abs(mp.x - x1) <= kGrab ? 2
                                          : (mp.x > x0 && mp.x < x1)       ? 3
                                                                           : 0;
  }
  assert(0 <= rg.d0 && rg.d0 < rg.d1 && rg.d1 <= D);
  if (over != 0 && ImGui::IsMouseDoubleClicked(0)) { // 左 / 右把手 = 该边拉到头, 段内 = 回全段
    if (over != 2)
      rg.d0 = 0;
    if (over != 1)
      rg.d1 = D;
  } else if (rg.drag == 0 && over != 0 && ImGui::IsMouseClicked(0)) {
    rg.drag = over, rg.grab_day = mday, rg.grab_d0 = rg.d0, rg.grab_d1 = rg.d1;
  }
  if (rg.drag != 0 && !ImGui::IsMouseDown(0))
    rg.drag = 0;
  if (rg.drag == 1) { // 左边取 < d1 的月初
    const int hi = static_cast<int>(std::ranges::lower_bound(ms, rg.d1) - ms.begin()) - 1;
    rg.d0 = ms[near_k(mday, 0, hi)];
  } else if (rg.drag == 2) { // 右边取 > d0 的月初 / 末尾
    const int lo = static_cast<int>(std::ranges::upper_bound(ms, rg.d0) - ms.begin());
    rg.d1 = ms[near_k(mday, lo, K)];
  } else if (rg.drag == 3) {
    const int w = rg.grab_d1 - rg.grab_d0;
    rg.d0 = std::clamp(rg.grab_d0 + static_cast<int>(std::lround(mday - rg.grab_day)), 0, D - w), rg.d1 = rg.d0 + w;
  }
  const int act = rg.drag != 0 ? rg.drag : over;
  if (act == 1 || act == 2)
    ImGui::SetMouseCursor(ImGuiMouseCursor_ResizeEW);
  else if (act == 3)
    ImGui::SetMouseCursor(ImGuiMouseCursor_Hand);

  // 画: 段外压暗 + 段内淡色 + 两边竖把手 (带握纹, 悬停 / 拖动高亮)
  const float x0 = px_of(rg.d0), x1 = px_of(rg.d1), yb = pp.y + ps.y;
  ImDrawList &dl = *ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  dl.AddRectFilled(pp, ImVec2(x0, yb), IM_COL32(0, 0, 0, 120));
  dl.AddRectFilled(ImVec2(x1, pp.y), ImVec2(pp.x + ps.x, yb), IM_COL32(0, 0, 0, 120));
  dl.AddRectFilled(ImVec2(x0, pp.y), ImVec2(x1, yb), ImGui::GetColorU32(theme::fade(theme::kAcc, 0.11f)));
  const auto handle = [&](float x, bool hot) {
    const ImU32 c = ImGui::GetColorU32(hot ? theme::kHi : theme::kAcc);
    dl.AddLine(ImVec2(x, pp.y), ImVec2(x, yb), c, hot ? 3.0f : 2.0f);
    constexpr float hw = 5.0f;
    const float cx = std::clamp(x, pp.x + hw, pp.x + ps.x - hw), cy = pp.y + ps.y * 0.5f, hh = ps.y * 0.28f;
    dl.AddRectFilled(ImVec2(cx - hw, cy - hh), ImVec2(cx + hw, cy + hh), c, 3.0f);
    for (const float gx : {cx - 1.5f, cx + 1.5f})
      dl.AddLine(ImVec2(gx, cy - hh * 0.5f), ImVec2(gx, cy + hh * 0.5f), ImGui::GetColorU32(theme::kInk), 1.0f);
  };
  handle(x0, act == 1 || act == 3);
  handle(x1, act == 2 || act == 3);
  if (act != 0) { // 起止日贴把手外侧 (放不下改内侧)
    const std::string s0 = base::slash(dates[rg.d0]), s1 = base::slash(dates[rg.d1 - 1]);
    const ImVec2 t0 = ImGui::CalcTextSize(s0.c_str()), t1 = ImGui::CalcTextSize(s1.c_str());
    float lx = x0 - 9.0f - t0.x, rx = x1 + 9.0f;
    if (lx < pp.x)
      lx = x0 + 9.0f;
    if (rx + t1.x > pp.x + ps.x)
      rx = x1 - 9.0f - t1.x;
    const auto label = [&](float tx, const char *s, const ImVec2 &ts) {
      dl.AddRectFilled(ImVec2(tx - 3.0f, pp.y + 2.0f), ImVec2(tx + ts.x + 3.0f, pp.y + 4.0f + ts.y), ImGui::GetColorU32(theme::kPopup), 3.0f);
      dl.AddText(ImVec2(tx, pp.y + 3.0f), ImGui::GetColorU32(theme::kHi), s);
    };
    if (ps.y < 2.f * t0.y) // 矮条放不下: 起止日改在提示里
      ImGui::SetTooltip("%s – %s", s0.c_str(), s1.c_str());
    else
      label(lx, s0.c_str(), t0), label(rx, s1.c_str(), t1);
  }
  ImPlot::PopPlotClipRect();
}

} // namespace kit
