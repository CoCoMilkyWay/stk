#pragma once

// 日轴与 x 视野 (横轴为交易日的各图同一份): 日轴 DayAxis (刻度 + 鼠标读数) · x 视野 XView (框选 / 平移 / 滚轮 / 回家) · 区间条 (range_bar / ViewBar / range_plot)

#include "imgui.h"
#include "implot.h"
#include "implot_internal.h" // ImPlotTicker / 轴的 Locator (日轴刻度)
#include "lib/base/time/Date.hpp"
#include "shared/gui/chart/Chart.hpp" // push_range_style / x_ticks_inside (区间条)
#include "shared/gui/theme/Theme.hpp"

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
int ymd_text(char *buf, int size, base::Ymd y, int mn = -1);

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
  When when(double v) const;
  int text(double v, char *buf, int size) const;
};
inline constexpr size_t kDayTickMax = 20;
inline constexpr float kDayLabelGap = 1.1f;
enum DayTick : int { kTickDay,
                     kTickWeek,
                     kTickMonth,
                     kTickYear };
// 日 y 所在档期的编号 (周 = 周一起的自然周 / 月 = YYYYMM / 年 = YYYY; 日档不用)
// 日轴 a 在视野 r (宽 px 像素) 下选的档 (DayTick, 选法见上) + 视野内的日 [d0, d1); 档 u 下日 d 是否落刻度 = day_tick_on
struct DayTicks {
  int u = kTickDay;
  size_t d0 = 0, d1 = 0;
};
DayTicks day_ticks(const DayAxis &a, const ImPlotRange &r, float px);
// 点日轴 (一日一点, x = 日下标; 日界 = 该日点位): 读数 = 最近的日
DayAxis point_days(std::span<const base::Ymd> dates);
// 鼠标读数 (ImPlot 的格式回调, ud = 轴)
// 当前图的 X1 设为日轴 (SetupAxis 之后, SetupFinish 之前; 回调只读 a)
void setup_day_axis(const DayAxis &a);
// 滚轮一格 (右端 hi 钉住) 的左端: 档 u (= 图上所见刻度的档) 的刻度里, 自 lo 朝缩放方向的相邻一个 (dir > 0 放大: lo 之后且 ≤ hi − min 的首个; dir < 0 缩小: lo 之前的末个);
//   该方向无刻度 (视野已不足该档一期, 如日内放大 / 已到轴首) → NaN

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
  void track(bool arm = true);
  // 返回视野变了
  bool settle(const XLimits &l);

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
void range_bar(DayRange &rg, const std::vector<base::Ymd> &dates, double day_w);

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
