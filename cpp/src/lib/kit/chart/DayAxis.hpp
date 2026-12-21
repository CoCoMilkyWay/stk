#pragma once

// 日轴与 x 视野 (横轴为交易日的各图同一份): 日轴 DayAxis (刻度 + 鼠标读数) · x 视野 XView (框选 / 平移 / 滚轮 / 回家) · 区间条 (range_bar / ViewBar / range_plot)

#include "imgui.h"
#include "implot.h"
#include "implot_internal.h" // ImPlotTicker / 轴的 Locator (日轴刻度)
#include "lib/base/time/Date.hpp"
#include "lib/kit/chart/Chart.hpp" // push_range_style / x_ticks_inside (区间条)
#include "lib/kit/theme/Theme.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <functional>
#include <limits>
#include <ranges>
#include <span>
#include <string>
#include <vector>

namespace kit {

// 日 y 的短写 YY/MM/DD, 带时刻 mn (当日分 hh · 60 + mm; < 0 = 只到日) 再接 " HH:MM" (日轴刻度 / 鼠标读数 / 区间条同一写法)
inline int ymd_text(char *buf, int size, base::Ymd y, int mn = -1) {
  const int n = std::snprintf(buf, static_cast<size_t>(size), "%02d/%02d/%02d", base::year_of(y) % 100, base::month_of(y), base::mday_of(y));
  return mn < 0 ? n : n + std::snprintf(buf + n, static_cast<size_t>(size - n), " %02d:%02d", mn / 60, mn % 60);
}

// 日轴读数的落点: 日 (0 = 无, 读数空) + 时刻 mn (当日分 hh · 60 + mm; < 0 = 只到日)
struct When {
  base::Ymd day = 0;
  int mn = -1;
};
// dates 第 i 日 (出界 = 无) 带时刻 mn
inline When when_at(std::span<const base::Ymd> dates, long i, int mn = -1) { return {i >= 0 && i < static_cast<long>(dates.size()) ? dates[static_cast<size_t>(i)] : 0, mn}; }

// 日轴刻度 (横轴为交易日的各图同一份, 日内画分钟也一样): 竖线只落在 日 / 周 / 月 / 年 的首个交易日的日界 (轴首日算所在周 / 月 / 年的首日),
//   档 = 视野内刻度数不超过 kDayTickMax、且按平均间距排得下各标签 (刻度数 × kDayLabelGap 个标签宽 ≤ 图宽) 的最细一档, 都不行取年
//   (一档内不隔日 / 隔周地抽); 标签 日 / 周 = YY/MM/DD, 月 = YYYY/MM, 年 = YY;
//   竖线恒画 (该档的每个日界都有), 离上个标签不足 kDayLabelGap 个标签宽的只略标签 (节假日短周 / 短月挤在一起, 或年档仍排不下时).
//   日 d 的日界 x = d · w + at; xs 非空则取 xs[d] (不等宽的轴, 升序). 鼠标读数 = pick(v) 的落点经 ymd_text (刻度标签不经它; pick 空 = v 所在日). 须活到 EndPlot
struct DayAxis {
  std::span<const base::Ymd> dates;
  double w = 1, at = 0;
  std::span<const double> xs;
  std::function<When(double)> pick;
  double x(size_t d) const { return xs.empty() ? static_cast<double>(d) * w + at : xs[d]; }
  // v 的落点: pick; 无 = v 所在日 (日界 ≤ v 的末日, 轴首日之前取首日)
  When when(double v) const {
    if (pick)
      return pick(v);
    const auto idx = std::views::iota(size_t{0}, dates.size());
    const long d = static_cast<long>(std::ranges::partition_point(idx, [&](size_t k) { return x(k) <= v; }) - idx.begin());
    return when_at(dates, std::max(d - 1, 0L));
  }
  int text(double v, char *buf, int size) const {
    const When t = when(v);
    return t.day ? ymd_text(buf, size, t.day, t.mn) : std::snprintf(buf, static_cast<size_t>(size), " ");
  }
};
inline constexpr size_t kDayTickMax = 20;
inline constexpr float kDayLabelGap = 1.1f;
enum DayTick : int { kTickDay,
                     kTickWeek,
                     kTickMonth,
                     kTickYear };
// 日 y 所在档期的编号 (周 = 周一起的自然周 / 月 = YYYYMM / 年 = YYYY; 日档不用)
inline long day_period(base::Ymd y, int u) {
  if (u == kTickWeek) // 1970-01-01 是周四: +3 ⇒ 周一换周
    return (static_cast<long>(base::to_days(y).time_since_epoch().count()) + 3) / 7;
  return u == kTickMonth ? base::ym_of(y) : base::year_of(y);
}
// 日轴 a 在视野 r (宽 px 像素) 下选的档 (DayTick, 选法见上) + 视野内的日 [d0, d1); 档 u 下日 d 是否落刻度 = day_tick_on
struct DayTicks {
  int u = kTickDay;
  size_t d0 = 0, d1 = 0;
};
inline bool day_tick_on(const DayAxis &a, size_t d, int u) { return u == kTickDay || d == 0 || day_period(a.dates[d - 1], u) != day_period(a.dates[d], u); }
inline float day_label_w(int u) {
  constexpr const char *kSample[] = {"00/00/00", "00/00/00", "0000/00", "00"};
  return ImGui::CalcTextSize(kSample[u]).x * kDayLabelGap;
}
inline DayTicks day_ticks(const DayAxis &a, const ImPlotRange &r, float px) {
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
inline void day_locator(ImPlotTicker &t, const ImPlotRange &r, float px, bool, ImPlotFormatter, void *ud) {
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
// 点日轴 (一日一点, x = 日下标; 日界 = 该日点位): 读数 = 最近的日
inline DayAxis point_days(std::span<const base::Ymd> dates) {
  return {dates, 1.0, 0.0, {}, [dates](double v) { return when_at(dates, std::lround(v)); }};
}
// 鼠标读数 (ImPlot 的格式回调, ud = 轴)
inline int day_axis_fmt(double v, char *buf, int size, void *ud) { return static_cast<const DayAxis *>(ud)->text(v, buf, size); }
// 当前图的 X1 设为日轴 (SetupAxis 之后, SetupFinish 之前; 回调只读 a)
inline void setup_day_axis(const DayAxis &a) {
  ImPlot::SetupAxisFormat(ImAxis_X1, day_axis_fmt, const_cast<DayAxis *>(&a));
  ImPlot::GetCurrentPlot()->Axes[ImAxis_X1].Locator = day_locator;
}
// 滚轮一格 (右端 hi 钉住) 的左端: 档 u (= 图上所见刻度的档) 的刻度里, 自 lo 朝缩放方向的相邻一个 (dir > 0 放大: lo 之后且 ≤ hi − min 的首个; dir < 0 缩小: lo 之前的末个);
//   该方向无刻度 (视野已不足该档一期, 如日内放大 / 已到轴首) → NaN
inline double day_step(const DayAxis &a, double lo, double hi, double min, int u, int dir) {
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

// x 视野的约束: 家 [h0, h1] (双击回它) / 界 [b0, b1] (宽不过界宽, 不出界) / 最小宽 min / 格 q (> 0 = 两端吸附到格界 k · q + e, 滚轮至少挪一格; 0 = 连续)
//   / 日轴 days (非空 = 滚轮一格左端走到相邻刻度, 见 day_step; 须活到 settle)
struct XLimits {
  double h0, h1, b0, b1, min, q = 0, e = 0;
  const DayAxis *days = nullptr;
};
// x 视野 (ASSET 行情两图 / Lines 主图 / CTA 三图同一件): [lo, hi] 轴坐标, 交互只改它 (各图照它设 x; ImPlot 自带的拖动 / 滚轮 / 双击不起):
//   左键横拖 = 框选放大 (屏上拖过 ≥ kPx 才算; 拖动中联动的各图同画竖带) · 右键拖 = 平移 · 滚轮 = 钉住右端缩放 (一格宽 × kWheel^±1, 上滚 = 放大;
//   带日轴则一格 = 左端走到所见日 / 周 / 月 / 年刻度的相邻一个, 一帧攒下几格走几个) · 双击 = 回家;
//   一帧: 画图之前 settle 一次落定 (本帧的输入 + 上帧各图 track 记下的悬停 / 图几何; 改动本帧即进图) → 各图 (BeginPlot 之后) track (可起框选 / 双击)
struct XView {
  static constexpr float kPx = 4.f;
  static constexpr double kWheel = 0.8;
  double lo = 0, hi = 0;
  bool hover = false; // 本帧鼠标在联动的某张图上
  bool boxing() const { return !std::isnan(box_); }
  void track(bool arm = true) {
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
  // 返回视野变了
  bool settle(const XLimits &l) {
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

private:
  static constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
  int frame_ = -1;
  bool arm_ = false;  // 鼠标所在的图可起框选 / 双击
  double mx_ = 0;     // 鼠标 x (截到视野)
  double px_ = 1;     // 鼠标所在的图: 一像素的轴宽
  ImPlotRange r_;     // 鼠标所在的图: x 范围 (所见刻度的档由它定)
  float wpx_ = 1;     // 鼠标所在的图: 图宽 (px)
  double box_ = kNaN; // 框选起点 x; NaN = 未在框选
  float box_px_ = 0;
  double pan_ = kNaN, pan_lo_ = 0, pan_hi_ = 0, pan_px_ = 1; // 平移起点的屏幕 x (NaN = 未在平移) / 其时的视野 / 一像素的轴宽
};
// 带复位键的 x 视野 (ASSET 行情两图 / CTA 三图同一件): 键 (标的 / 档 / 根数) 变 → 回家
template <class K>
struct KeyedView : XView {
  K key{};
  // 键 k 不同于上次 → 视野回 [h0, h1], 返回 true
  bool reset(const K &k, double h0, double h1) {
    if (key == k)
      return false;
    key = k, lo = h0, hi = h1;
    return true;
  }
};

// 区间条的日段 [d0, d1) (日轴下标) + 拖动态
struct DayRange {
  int d0 = 0, d1 = 0;
  int drag = 0;                 // 拖动中: 0 无 / 1 左把手 / 2 右把手 / 3 段内平移
  double grab_day = 0.0;        // 按下时鼠标所在日 (平移按与它的差算)
  int grab_d0 = 0, grab_d1 = 0; // 按下时的 [d0, d1) (平移保持日数)
};
// 当前图内的区间条 (调用方已 BeginPlot / 设轴 / 画底线; x = 日下标 · day_w): 选段 [d0, d1), 拖动中即生效;
//   左右边 = 竖把手 (拖改起止, 吸附到月初 = 每月首个交易日, 右边 = 下月月初 / 末尾; 双击拉到头); 段内拖 = 平移 (日数不变), 段内双击 = 回全段;
//   悬停 / 拖动时把手旁标起止日
inline void range_bar(DayRange &rg, const std::vector<base::Ymd> &dates, double day_w) {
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

// x 视野 + 区间条 (Lines 主图 / CTA 三图同一件): 视野为主 (交互只改它); 区间条 bar = 视野所含的整日段 [d0, d1) (日轴下标), 由视野按日界推出, 拖了 → 视野 = 该整日段.
//   日界 edge(k) (k ∈ [0, K], 升序): 日 k 占 x ∈ [edge(k), edge(k + 1)); 视野吸附到整日 (XLimits::q) ⇒ 区间条与视野恰同一段
template <class V>
struct ViewBar : V {
  DayRange bar;
  // 区间条 ← 视野 (K 日; 无日 = 空段)
  template <class E>
  void cover(int K, const E &edge) {
    if (K == 0) {
      bar.d0 = bar.d1 = 0;
      return;
    }
    const auto idx = std::views::iota(0, K + 1);
    const int a = static_cast<int>(std::ranges::partition_point(idx, [&](int k) { return edge(k) <= this->lo; }) - idx.begin()) - 1;
    const int b = static_cast<int>(std::ranges::partition_point(idx, [&](int k) { return edge(k) < this->hi; }) - idx.begin());
    bar.d0 = std::clamp(a, 0, K - 1), bar.d1 = std::clamp(b, bar.d0 + 1, K);
  }
  // 视野 ← 整日段 [d0, d1)
  template <class E>
  void uncover(int d0, int d1, const E &edge) {
    bar.d0 = d0, bar.d1 = d1;
    this->lo = edge(d0), this->hi = edge(d1);
  }
};

// 区间条一整张 (NAV / VAL / MARGIN / CTA 同一件; 高 size): x = 日下标 · day_w, 全段 [0, D · day_w]; 底线 = line() (图内画, 进 y 贴合);
//   y 可 log; 选段 = vb.bar (先按日界 edge 由视野推出, 拖了反写视野; 见 ViewBar), 拖法见 range_bar. 矮条 (高不足两行字, 如同滚动条高) 不画底线与刻度, 只留选段
template <class V, class E, class Line>
void range_plot(const char *id, ViewBar<V> &vb, const std::vector<base::Ymd> &dates, double day_w, const E &edge, const ImVec2 &size, bool log, const Line &line) {
  vb.cover(static_cast<int>(dates.size()), edge);
  DayRange &rg = vb.bar;
  const int d0 = rg.d0, d1 = rg.d1;
  push_range_style();
  if (ImPlot::BeginPlot(id, size, ImPlotFlags_NoTitle | ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoBoxSelect | ImPlotFlags_NoMouseText)) {
    ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_NoTickLabels, ImPlotAxisFlags_NoDecorations | ImPlotAxisFlags_AutoFit);
    if (!dates.empty())
      ImPlot::SetupAxisLimits(ImAxis_X1, 0.0, static_cast<double>(dates.size()) * day_w, ImPlotCond_Always);
    DayAxis ax{dates, day_w};
    setup_day_axis(ax);
    const bool tall = size.y >= 2.f * ImGui::GetTextLineHeight();
    if (log && tall)
      ImPlot::SetupAxisScale(ImAxis_Y1, ImPlotScale_Log10);
    if (tall)
      line(), x_ticks_inside();
    range_bar(rg, dates, day_w);
    ImPlot::EndPlot();
  }
  ImPlot::PopStyleVar();
  if (rg.d0 != d0 || rg.d1 != d1)
    vb.uncover(rg.d0, rg.d1, edge);
}

} // namespace kit
