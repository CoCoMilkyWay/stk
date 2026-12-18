#pragma once

// 图表公共件 (ASSET 行情 / Market 净值 / Beta 风格表同一份): 涨跌色, 名次色 + 截面名次 + 表头排序口径, x 视野交互, 图内提示, 色环, 右表宽, 开关按钮 / 档位按钮条, 线尾小字, 现价十字,
//   刻度区定尺, 蜡烛, 区间条, 日轴 (刻度 + 鼠标读数)

#include "gui/util/Kit.hpp" // kHead / toggle_button
#include "imgui.h"
#include "implot.h"
#include "implot_internal.h" // ImPlotTicker / 轴的 Locator (日轴刻度)
#include "misc/date.hpp"

#include <algorithm>
#include <cassert>
#include <cfloat>
#include <cmath>
#include <cstdio>
#include <functional>
#include <initializer_list>
#include <limits>
#include <numbers>
#include <ranges>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace GUI {

// 涨跌色: 涨红 / 跌绿 / 平灰
inline constexpr ImVec4 kUp(0.945f, 0.298f, 0.298f, 1.f), kDn(0.416f, 0.600f, 0.333f, 1.f), kFlat(0.80f, 0.80f, 0.80f, 1.f);
inline ImVec4 tint(double v, double ref) { return v > ref ? kUp : v < ref ? kDn
                                                                          : kFlat; }

inline constexpr ImVec4 kStratCol(1.0f, 0.55f, 0.15f, 1.0f); // 强调 (策略线 / 新选)

// 金额 [元] 的显示 (各表 / 图 / 轴 / 提示同一份): 按 万亿 / 亿 / 万 / 元 取档, 档内三位有效 (≥ 100 → 0 位小数, ≥ 10 → 1 位, 其余 2 位; 元档 0 位);
//   sign = 正数带 "+"; |v| < 0.5 视作 0; 不可算 → "-"
inline std::string money_text(double v, bool sign = false) {
  if (!std::isfinite(v))
    return "-";
  const double a = std::abs(v);
  if (a < 0.5)
    return "0";
  struct Tier {
    double unit;
    const char *name;
  };
  constexpr Tier kTiers[] = {{1e12, "万亿"}, {1e8, "亿"}, {1e4, "万"}, {1, "元"}};
  const Tier &t = *std::ranges::find_if(kTiers, [&](const Tier &x) { return a >= x.unit || x.unit == 1; });
  const double x = a / t.unit;
  const int prec = t.unit == 1 || x >= 100 ? 0 : x >= 10 ? 1
                                                         : 2;
  char s[32];
  std::snprintf(s, sizeof(s), "%s%.*f%s", v < 0 ? "-" : sign ? "+"
                                                             : "",
                prec, x, t.name);
  return s;
}

// 日 y 的短写 YY/MM/DD, 带时刻 mn (当日分 hh · 60 + mm; < 0 = 只到日) 再接 " HH:MM" (日轴刻度 / 鼠标读数 / 区间条同一写法)
inline int ymd_text(char *buf, int size, misc::Ymd y, int mn = -1) {
  const int n = std::snprintf(buf, static_cast<size_t>(size), "%02d/%02d/%02d", y / 10000 % 100, y / 100 % 100, y % 100);
  return mn < 0 ? n : n + std::snprintf(buf + n, static_cast<size_t>(size - n), " %02d:%02d", mn / 60, mn % 60);
}

// 好 → 差色: u ∈ [0, 1] (0 = 最便宜 / 名次最好 绿 → 1 = 最贵 / 最差 红) 按色相渐变 (VAL band / 各右表名次底色同一份)
inline ImVec4 band_col(double u, float a) {
  ImVec4 c(0.f, 0.f, 0.f, a);
  ImGui::ColorConvertHSVtoRGB(0.33f * static_cast<float>(1.0 - u), 0.8f, 0.9f, c.x, c.y, c.z);
  return c;
}
// 表格名次底色 (各表同一口径): 只铺两头 (名次 u 在最好 / 最差 kRankTail 内), 中间留空, 一眼看到两端; alpha = kRankA (格里的字仍读得清)
inline constexpr float kRankA = 0.30f;
inline constexpr double kRankTail = 0.2;
inline bool rank_tail(double u) { return u <= kRankTail || u >= 1.0 - kRankTail; }

// 截面名次 (各表的名次底色 / 截面色同一核): n 个值 x(i) 在有限值里排名 → put(i, u), u ∈ [0, 1] (0 = 最好, 即 band_col 的绿端;
//   并列取中, 只一个 = 0.5); good = +1 → x 高为好, −1 → x 低为好; 非有限的不排 (不 put). 排序一遍 O(n log n)
template <class X, class Put>
void rank_by(size_t n, int good, const X &x, const Put &put) {
  std::vector<std::pair<double, size_t>> v; // (−good · x, i)
  for (size_t i = 0; i < n; ++i)
    if (const double y = x(i); std::isfinite(y))
      v.push_back({-good * y, i});
  std::sort(v.begin(), v.end());
  const size_t m = v.size();
  for (size_t a = 0, b = 0; a < m; a = b) {
    while (b < m && v[b].first == v[a].first)
      ++b;
    const double u = m > 1 ? (static_cast<double>(a) + 0.5 * static_cast<double>(b - a - 1)) / static_cast<double>(m - 1) : 0.5;
    for (size_t k = a; k < b; ++k)
      put(v[k].second, u);
  }
}

// OKLCH (感知均匀: 同 L / C 的色环上两色的感知距离 = OKLab 弦长, 小角度 ∝ 色相差) → sRGB; 分量截到 [0, 1] 只吸收舍入
inline ImVec4 oklch(float L, float C, float hue) {
  const float h = 2.0f * std::numbers::pi_v<float> * hue, a = C * std::cos(h), b = C * std::sin(h);
  const float l = std::pow(L + 0.3963377774f * a + 0.2158037573f * b, 3.0f), m = std::pow(L - 0.1055613458f * a - 0.0638541728f * b, 3.0f),
              s = std::pow(L - 0.0894841775f * a - 1.2914855480f * b, 3.0f);
  const auto gamma = [](float x) {
    x = std::clamp(x, 0.0f, 1.0f);
    return x <= 0.0031308f ? 12.92f * x : 1.055f * std::pow(x, 1.0f / 2.4f) - 0.055f;
  };
  return {gamma(4.0767416621f * l - 3.3077115913f * m + 0.2309699292f * s), gamma(-1.2684380046f * l + 2.6097574011f * m - 0.3413193965f * s),
          gamma(-0.0041960863f * l - 0.7034186147f * m + 1.7076147010f * s), 1.0f};
}
inline constexpr float kRowL = 0.75f, kRowC = 0.125f; // 行色的 OKLCH 亮度 / 艳度: 该亮度下整环都在 sRGB 色域内的艳度上限附近 (环不被截变形)

// 右表宽 (Market 各页与 Beta→Style 同宽, 不随内容: 字符格数, 表格超宽横滚) / 至多占整宽的比例; avail = 页内可用宽
inline float sheet_width(float avail) {
  constexpr float kCells = 100.0f, kMaxFrac = 0.5f;
  const ImGuiStyle &st = ImGui::GetStyle();
  return std::min(kCells * ImGui::CalcTextSize("0").x + 2.0f * (st.WindowPadding.x + st.ChildBorderSize), avail * kMaxFrac);
}

// 一排小按钮单选 (toggle_button, 选中的开): 点 = cur 换成它; 返回是否换了. 项 = 名 (const char *) 或定义表的项 (按钮名取 .name)
template <class T>
bool button_bar(std::span<const T> items, int &cur) {
  bool changed = false;
  for (int i = 0; i < static_cast<int>(items.size()); ++i) {
    if (i)
      ImGui::SameLine(0, 2);
    const T &x = items[static_cast<size_t>(i)];
    const char *name;
    if constexpr (std::is_convertible_v<const T &, const char *>)
      name = x;
    else
      name = x.name;
    if (toggle_button(name, cur == i) && cur != i) {
      cur = i;
      changed = true;
    }
  }
  return changed;
}
template <class T, size_t N>
bool button_bar(const T (&items)[N], int &cur) { return button_bar(std::span<const T>(items), cur); }
inline bool button_bar(const char *const names[], int n, int &cur) { return button_bar(std::span<const char *const>(names, static_cast<size_t>(n)), cur); }

// 线尾小字: at = 线末点的像素位置
struct EndTag {
  ImVec2 at;
  ImU32 col;
  std::string text;
};
inline constexpr float kTagGap = 4.0f; // 离末点的间距 (px)
// 小字 (字号 = 字体 × scale) 占的最宽像素, 含两侧间距
inline float end_tags_width(const std::vector<EndTag> &tags, float scale) {
  ImFont *font = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * scale;
  float w = 0.0f;
  for (const EndTag &t : tags)
    w = std::max(w, font->CalcTextSizeA(fs, FLT_MAX, 0.0f, t.text.c_str()).x);
  return w + 2.0f * kTagGap;
}
// 当前图内画小字: 按像素 y 排开不重叠 (自上而下推开, 再自下而上收进图底), 贴末点右侧, 右缘不过 right;
//   tick > 0: 末点右侧先画一道长 tick [px] 的短横 (字色, 与线色分开) 标出末点的真 y (不随字推开), 字接在短横后
inline void draw_end_tags(std::vector<EndTag> &tags, float scale, float right, float tick = 0.0f) {
  std::sort(tags.begin(), tags.end(), [](const EndTag &a, const EndTag &b) { return a.at.y < b.at.y; });
  ImFont *font = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * scale, bottom = ImPlot::GetPlotPos().y + ImPlot::GetPlotSize().y, off = tick > 0.0f ? tick + kTagGap : 0.0f;
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  if (tick > 0.0f)
    for (const EndTag &t : tags) {
      const float x0 = t.at.x + kTagGap, y = std::round(t.at.y);
      dl->AddLine(ImVec2(x0, y), ImVec2(x0 + tick, y), ImGui::GetColorU32(ImGuiCol_Text), 2.0f);
    }
  for (size_t i = 1; i < tags.size(); ++i)
    tags[i].at.y = std::max(tags[i].at.y, tags[i - 1].at.y + fs);
  for (size_t i = tags.size(); i-- > 0;)
    tags[i].at.y = std::min(tags[i].at.y, i + 1 < tags.size() ? tags[i + 1].at.y - fs : bottom - 0.5f * fs);
  for (const EndTag &t : tags) {
    const ImVec2 sz = font->CalcTextSizeA(fs, FLT_MAX, 0.0f, t.text.c_str());
    dl->AddText(font, fs, ImVec2(std::min(t.at.x + kTagGap + off, right - sz.x), t.at.y - 0.5f * sz.y), t.col, t.text.c_str());
  }
  ImPlot::PopPlotClipRect();
}

// 一段横 / 竖虚线 [px] (kDashOn 实 / kDashOff 空)
inline constexpr float kDashOn = 4.f, kDashOff = 3.f;
inline void dash(ImDrawList *dl, ImVec2 a, const ImVec2 &b, ImU32 col) {
  const float len = std::abs(b.x - a.x) + std::abs(b.y - a.y);
  const ImVec2 u((b.x - a.x) / len, (b.y - a.y) / len);
  for (float t = 0; t < len; t += kDashOn + kDashOff) {
    const float e = std::min(t + kDashOn, len);
    dl->AddLine(ImVec2(a.x + u.x * t, a.y + u.y * t), ImVec2(a.x + u.x * e, a.y + u.y * e), col);
  }
}

// 现价十字: 过末点 at [px] 的横 / 竖虚线 (色 col), 右壁标读数 y, 底壁标时刻 x (色底黑字)
struct NowCross {
  ImVec2 at;
  ImU32 col;
  std::string y, x;
};
inline constexpr ImVec2 kCrossPad(2.f, 1.f); // 标签框内边距
// 右壁标签占的宽 (字号 = 字体 × scale)
inline float now_cross_width(const NowCross &c, float scale) {
  return ImGui::GetFont()->CalcTextSizeA(ImGui::GetFontSize() * scale, FLT_MAX, 0.f, c.y.c_str()).x + 2 * kCrossPad.x;
}
// 当前图内画十字; 右壁标签右缘 = right
inline void draw_now_cross(const NowCross &c, float scale, float right) {
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  ImFont *font = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * scale;
  const ImVec2 pos = ImPlot::GetPlotPos(), psz = ImPlot::GetPlotSize();
  const float top = pos.y, bottom = pos.y + psz.y, px = std::round(c.at.x) + 0.5f, py = std::round(c.at.y) + 0.5f;
  const ImU32 ink = IM_COL32(17, 17, 17, 255);
  ImPlot::PushPlotClipRect();
  dash(dl, ImVec2(pos.x, py), ImVec2(pos.x + psz.x, py), c.col);
  dash(dl, ImVec2(px, top), ImVec2(px, bottom), c.col);
  const auto label = [&](const std::string &s, float x, float y) { // (x, y) = 底框左上角
    const ImVec2 sz = font->CalcTextSizeA(fs, FLT_MAX, 0.f, s.c_str());
    dl->AddRectFilled(ImVec2(x, y), ImVec2(x + sz.x + 2 * kCrossPad.x, y + sz.y + 2 * kCrossPad.y), c.col);
    dl->AddText(font, fs, ImVec2(x + kCrossPad.x, y + kCrossPad.y), ink, s.c_str());
  };
  const float bw = now_cross_width(c, scale), bh = fs + 2 * kCrossPad.y;
  label(c.y, right - bw, std::clamp(py - bh * 0.5f, top, bottom - bh));
  const float tw = font->CalcTextSizeA(fs, FLT_MAX, 0.f, c.x.c_str()).x + 2 * kCrossPad.x;
  label(c.x, std::clamp(px - tw * 0.5f, pos.x, pos.x + psz.x - tw), bottom - bh);
  ImPlot::PopPlotClipRect();
}

// 刻度区定尺: 当前图轴 ax 的刻度区至少容下各样板文字的标签框 (同 Tag: 文字 + 两侧 AnnotationPadding). BeginPlot 之后任意处调, 落到下一帧:
//   ImPlot 的刻度区每帧以上帧 LateSize 为底再随刻度 / 标签撑大 ⇒ 刻度 / 标签的写法不超样板时, 换标的、缩放、标签随出随没都不改图框
inline void pin_axis(ImAxis ax, std::initializer_list<const char *> samples) {
  const ImVec2 pad = ImPlot::GetStyle().AnnotationPadding;
  ImPlotTicker &t = ImPlot::GetCurrentPlot()->Axes[ax].Ticker;
  for (const char *s : samples) {
    const ImVec2 text = ImGui::CalcTextSize(s);
    t.OverrideSizeLate(ImVec2(text.x + 2 * pad.x, text.y + 2 * pad.y));
  }
}

// 蜡烛 (行情 K 线 / OrderFlow 分钟 K / Inspect 分钟 K 同一画法): 一根的价 Ohlc, 画法 Stick = 价 + 色 + 空心
struct Ohlc {
  double o, h, l, c;
};
struct Stick {
  Ohlc px;
  ImU32 col;
  bool hollow = false;
};
// 涨跌色: 收不低于开 = 涨红, 否则跌绿
inline ImU32 rise_col(const Ohlc &b) { return ImGui::ColorConvertFloat4ToU32(b.c >= b.o ? kUp : kDn); }
// 当前图一组蜡烛 = 一个 item (id "##" 起头不进图例; 进图例的图例色 = kFlat): 第 i 根在 xs[i] (升序), 半宽 half [轴单位], at(i) → Stick;
//   fit 帧贴全部根的高低, 只画视野内的; 影线 l → h 落像素中线, 实体 o → c 至少 1 px 宽高
template <class At>
void plot_candles(const char *id, std::span<const double> xs, double half, const At &at) {
  if (xs.empty() || !ImPlot::BeginItem(id))
    return;
  ImPlot::GetCurrentItem()->Color = ImGui::ColorConvertFloat4ToU32(kFlat);
  if (ImPlot::FitThisFrame())
    for (size_t i = 0; i < xs.size(); ++i) {
      const Ohlc b = at(i).px;
      ImPlot::FitPoint(ImPlotPoint(xs[i], b.l));
      ImPlot::FitPoint(ImPlotPoint(xs[i], b.h));
    }
  const ImPlotRange r = ImPlot::GetPlotLimits().X;
  ImDrawList &dl = *ImPlot::GetPlotDrawList();
  const auto to_x = [](double x) { return ImPlot::PlotToPixels(x, 0.0).x; };
  const auto to_y = [](double y) { return ImPlot::PlotToPixels(0.0, y).y; };
  const size_t i1 = static_cast<size_t>(std::upper_bound(xs.begin(), xs.end(), r.Max + half) - xs.begin());
  for (size_t i = static_cast<size_t>(std::lower_bound(xs.begin(), xs.end(), r.Min - half) - xs.begin()); i < i1; ++i) {
    const auto [b, col, hollow] = at(i);
    const float cx = std::round(to_x(xs[i])) + 0.5f, yo = to_y(b.o), yc = to_y(b.c);
    dl.AddLine(ImVec2(cx, to_y(b.h)), ImVec2(cx, to_y(b.l)), col);
    const float y0 = std::min(yo, yc), y1 = std::max(std::max(yo, yc), y0 + 1.f);
    const ImVec2 p0(std::min(to_x(xs[i] - half), cx - 0.5f), y0), p1(std::max(to_x(xs[i] + half), cx + 0.5f), y1);
    hollow ? dl.AddRect(p0, p1, col) : dl.AddRectFilled(p0, p1, col);
  }
  ImPlot::EndItem();
}

// 日轴读数的落点: 日 (0 = 无, 读数空) + 时刻 mn (当日分 hh · 60 + mm; < 0 = 只到日)
struct When {
  misc::Ymd day = 0;
  int mn = -1;
};
// dates 第 i 日 (出界 = 无) 带时刻 mn
inline When when_at(std::span<const misc::Ymd> dates, long i, int mn = -1) { return {i >= 0 && i < static_cast<long>(dates.size()) ? dates[static_cast<size_t>(i)] : 0, mn}; }

// 日轴刻度 (横轴为交易日的各图同一份, 日内画分钟也一样): 竖线只落在 日 / 周 / 月 / 年 的首个交易日的日界 (轴首日算所在周 / 月 / 年的首日),
//   档 = 视野内刻度数不超过 kDayTickMax、且按平均间距排得下各标签 (刻度数 × kDayLabelGap 个标签宽 ≤ 图宽) 的最细一档, 都不行取年
//   (一档内不隔日 / 隔周地抽); 标签 日 / 周 = YY/MM/DD, 月 = YYYY/MM, 年 = YY;
//   竖线恒画 (该档的每个日界都有), 离上个标签不足 kDayLabelGap 个标签宽的只略标签 (节假日短周 / 短月挤在一起, 或年档仍排不下时).
//   日 d 的日界 x = d · w + at; xs 非空则取 xs[d] (不等宽的轴, 升序). 鼠标读数 = pick(v) 的落点经 ymd_text (刻度标签不经它; pick 空 = v 所在日). 须活到 EndPlot
struct DayAxis {
  std::span<const misc::Ymd> dates;
  double w = 1, at = 0;
  std::span<const double> xs;
  std::function<When(double)> pick;
  double x(size_t d) const { return xs.empty() ? static_cast<double>(d) * w + at : xs[d]; }
  // v 的落点: pick; 无 = v 所在日 (日界 ≤ v 的末日, 轴首日之前取首日)
  When when(double v) const {
    if (pick)
      return pick(v);
    const auto ix = std::views::iota(size_t{0}, dates.size());
    const long d = static_cast<long>(std::ranges::partition_point(ix, [&](size_t k) { return x(k) <= v; }) - ix.begin());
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
inline long day_period(misc::Ymd y, int u) {
  if (u == kTickWeek) // 1970-01-01 是周四: +3 ⇒ 周一换周
    return (static_cast<long>(misc::to_days(y).time_since_epoch().count()) + 3) / 7;
  return u == kTickMonth ? y / 100 : y / 10000;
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
  const auto ix = std::views::iota(size_t{0}, a.dates.size());
  DayTicks o;
  o.d0 = static_cast<size_t>(std::ranges::partition_point(ix, [&](size_t d) { return a.x(d) < r.Min; }) - ix.begin());
  o.d1 = static_cast<size_t>(std::ranges::partition_point(ix, [&](size_t d) { return a.x(d) <= r.Max; }) - ix.begin());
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
    const misc::Ymd y = a.dates[d];
    if (u == kTickYear)
      std::snprintf(s, sizeof(s), "%02d", y / 10000 % 100);
    else if (u == kTickMonth)
      std::snprintf(s, sizeof(s), "%04d/%02d", y / 10000, y / 100 % 100);
    else
      ymd_text(s, sizeof(s), y);
    t.AddTick(a.x(d), true, 0, room, s);
  }
}
// 点日轴 (一日一点, x = 日下标; 日界 = 该日点位): 读数 = 最近的日
inline DayAxis point_days(std::span<const misc::Ymd> dates) {
  return {dates, 1.0, 0.0, {}, [dates](double v) { return when_at(dates, std::lround(v)); }};
}
// 鼠标读数 (ImPlot 的格式回调, ud = 轴)
inline int day_axis_fmt(double v, char *buf, int size, void *ud) { return static_cast<const DayAxis *>(ud)->text(v, buf, size); }
// 当前图的 X1 设为日轴 (SetupAxis 之后, SetupFinish 之前)
inline void setup_day_axis(DayAxis &a) {
  ImPlot::SetupAxisFormat(ImAxis_X1, day_axis_fmt, &a);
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
//   左键横拖 = 框选放大 (屏上拖过 ≥ kPx 才算; 拖动中联动的各图同画竖带) · 右键拖 = 平移 · 滚轮 = 钉住右端缩放 (一格宽 × kWheel^±1, 上滚 = 放大; 带日轴则一格 = 左端走到所见日 / 周 / 月 / 年刻度的相邻一个) · 双击 = 回家;
//   一帧: 各图 (BeginPlot 之后) track(可起框选 / 双击) → 都画完 settle 一次落定 (改动下一帧进图)
struct XView {
  static constexpr float kPx = 4.f;
  static constexpr double kWheel = 0.8;
  double lo = 0, hi = 0;
  bool hov = false; // 本帧鼠标在联动的某张图上
  bool boxing() const { return !std::isnan(box_); }
  void track(bool arm = true) {
    if (frame_ != ImGui::GetFrameCount())
      frame_ = ImGui::GetFrameCount(), hov = arm_ = false;
    const ImPlotRange r = ImPlot::GetPlotLimits().X;
    mx_ = std::clamp(ImPlot::GetPlotMousePos().x, r.Min, r.Max);
    if (ImPlot::IsPlotHovered()) {
      r_ = r, wpx_ = std::max(1.f, ImPlot::GetPlotSize().x), hov = true, arm_ = arm, px_ = (r.Max - r.Min) / wpx_;
      ImGui::SetKeyOwner(ImGuiKey_MouseWheelY, ImPlot::GetCurrentPlot()->ID); // 占住滚轮 (不滚外层窗口)
    }
    if (!boxing())
      return;
    const ImVec2 pos = ImPlot::GetPlotPos(), sz = ImPlot::GetPlotSize();
    const float a = ImPlot::PlotToPixels(std::min(box_, mx_), 0.0).x, b = ImPlot::PlotToPixels(std::max(box_, mx_), 0.0).x;
    ImDrawList *dl = ImPlot::GetPlotDrawList();
    ImPlot::PushPlotClipRect();
    dl->AddRectFilled(ImVec2(a, pos.y), ImVec2(b, pos.y + sz.y), IM_COL32(86, 156, 214, 40));
    for (const float e : {a, b})
      dl->AddLine(ImVec2(e, pos.y), ImVec2(e, pos.y + sz.y), IM_COL32(86, 156, 214, 160));
    ImPlot::PopPlotClipRect();
  }
  // 返回视野变了
  bool settle(const XLimits &l) {
    if (frame_ != ImGui::GetFrameCount()) // 本帧没有图起来
      hov = arm_ = false;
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
    if (hov && arm_ && ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left))
      lo = l.h0, hi = l.h1, box_ = kNaN;
    else if (hov && arm_ && ImGui::IsMouseClicked(ImGuiMouseButton_Left))
      box_ = mx_, box_px_ = io.MousePos.x;
    if (boxing() && !ImGui::IsMouseReleased(ImGuiMouseButton_Left)) {
      ImGui::SetMouseCursor(ImGuiMouseCursor_ResizeEW);
    } else if (boxing()) {
      const double x0 = grid(std::min(box_, mx_), -1), x1 = grid(std::max(box_, mx_), 1);
      if (std::abs(io.MousePos.x - box_px_) >= kPx && x1 - x0 >= l.min)
        lo = x0, hi = x1;
      box_ = kNaN;
    }
    if (hov && ImGui::IsMouseClicked(ImGuiMouseButton_Right))
      pan_ = io.MousePos.x, pan_lo_ = lo, pan_hi_ = hi, pan_px_ = px_;
    if (!std::isnan(pan_) && !ImGui::IsMouseDown(ImGuiMouseButton_Right)) {
      pan_ = kNaN;
    } else if (!std::isnan(pan_)) {
      const double d = cells((io.MousePos.x - pan_) * pan_px_, 0);
      lo = pan_lo_ - d, hi = pan_hi_ - d;
      ImGui::SetMouseCursor(ImGuiMouseCursor_ResizeAll);
    }
    if (const double s = hov && io.MouseWheel != 0 && l.days ? day_step(*l.days, lo, hi, l.min, day_ticks(*l.days, r_, wpx_).u, io.MouseWheel > 0 ? 1 : -1) : kNaN; !std::isnan(s)) {
      lo = s;
    } else if (hov && io.MouseWheel != 0) {
      double w = cells((hi - lo) * std::pow(kWheel, io.MouseWheel), 0);
      if (l.q > 0 && w == cells(hi - lo, 0)) // 格太少缩不动: 至少挪一格
        w += io.MouseWheel > 0 ? -l.q : l.q;
      lo = hi - std::clamp(w, l.min, l.b1 - l.b0);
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

// 当前图正中的灰字 (等数据 / 选中提示; 只经绘制列表画, 不动光标)
inline void plot_hint(const char *s) {
  const ImVec2 p = ImPlot::GetPlotPos(), sz = ImPlot::GetPlotSize(), t = ImGui::CalcTextSize(s);
  ImPlot::PushPlotClipRect();
  ImPlot::GetPlotDrawList()->AddText(ImVec2(p.x + 0.5f * (sz.x - t.x), p.y + 0.5f * (sz.y - t.y)), ImGui::GetColorU32(ImGuiCol_TextDisabled), s);
  ImPlot::PopPlotClipRect();
}

// 区间条的图: 窄边框 (左右 2 px 同主图, 上下 1 px), x 刻度标签不占轴下一行 (NoTickLabels; 刻度照算, 由 x_ticks_inside 画进图区); 推到 EndPlot 之后再 PopStyleVar (setup 锁定时才读边距)
inline void push_range_style() { ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(2.0f, 1.0f)); }
// 图内刻度字的底衬: 绘图区实际底色 (窗口底 ⊕ PlotBg) 的 kBackdropAlpha 不透明, 刻度字压在线 / 蜡烛上也读得清
inline constexpr float kBackdropAlpha = 0.6f;
inline ImU32 inside_backdrop() {
  const ImVec4 w = ImGui::GetStyleColorVec4(ImGuiCol_WindowBg), p = ImPlot::GetStyleColorVec4(ImPlotCol_PlotBg);
  return ImGui::ColorConvertFloat4ToU32(ImVec4(w.x + (p.x - w.x) * p.w, w.y + (p.y - w.y) * p.w, w.z + (p.z - w.z) * p.w, kBackdropAlpha));
}
// 图内一段带底衬的字 (左上角 at)
inline void inside_text(ImDrawList &dl, ImVec2 at, ImU32 bg, ImU32 col, const char *text, const ImVec2 &size) {
  dl.AddRectFilled(ImVec2(at.x - 1.0f, at.y), ImVec2(at.x + size.x + 1.0f, at.y + size.y), bg);
  dl.AddText(at, col, text);
}
// 当前图 X1 的刻度标签画在图区内底边, 贴各刻度线右侧; center = 以刻度线居中 (类目轴: 刻度即类目) (轴设 NoTickLabels 时用; 图内、setup 锁定之后调)
inline void x_ticks_inside(bool center = false) {
  const ImPlotAxis &a = ImPlot::GetCurrentPlot()->Axes[ImAxis_X1];
  const float yb = ImPlot::GetPlotPos().y + ImPlot::GetPlotSize().y;
  const ImU32 bg = inside_backdrop();
  ImDrawList &dl = *ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  for (int t = 0; t < a.Ticker.TickCount(); ++t)
    if (const ImPlotTick &k = a.Ticker.Ticks[t]; k.ShowLabel && k.TextOffset >= 0)
      inside_text(dl, ImVec2(center ? k.PixelPos - 0.5f * k.LabelSize.x : k.PixelPos + 3.0f, yb - k.LabelSize.y - 1.0f), bg, a.ColorTxt, a.Ticker.GetText(t), k.LabelSize);
  ImPlot::PopPlotClipRect();
}
// 当前图竖轴 ax 的刻度标签画在图区内, 贴各刻度线上方: Y1 右对齐贴右边, Y2 / Y3 左对齐贴左边 (轴设 NoTickLabels 时用: 不占轴旁一列, 上下各图绘图区同宽;
//   图内、setup 锁定之后调); col = 0 → 轴字色; left = 一律左对齐贴左边 (主图: 左轴标在图内左侧)
inline void y_ticks_inside(ImAxis ax = ImAxis_Y1, ImU32 col = 0, bool left = false) {
  const ImPlotAxis &a = ImPlot::GetCurrentPlot()->Axes[ax];
  const float xl = ImPlot::GetPlotPos().x, xr = xl + ImPlot::GetPlotSize().x;
  const ImU32 bg = inside_backdrop();
  ImDrawList &dl = *ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  for (int t = 0; t < a.Ticker.TickCount(); ++t)
    if (const ImPlotTick &k = a.Ticker.Ticks[t]; k.ShowLabel && k.TextOffset >= 0)
      inside_text(dl, ImVec2(ax == ImAxis_Y1 && !left ? xr - k.LabelSize.x - 3.0f : xl + 3.0f, k.PixelPos - k.LabelSize.y - 1.0f), bg, col ? col : a.ColorTxt, a.Ticker.GetText(t),
                  k.LabelSize);
  ImPlot::PopPlotClipRect();
}
// 细框图 (Alpha→Inspect 各图 / 分层图同一身): 刻度在图外 (轴设 kAxisThin: 无轴名), 绘图区 1px 淡描边 (kBorderAlpha) + 底比窗口底略亮 (kCardTint),
//   网格淡到 kGridAlpha (数据为主), 无外框底色, 窄边距. 构造 push, 析构 pop, 包住 BeginPlot / EndPlot (子图则包住 BeginSubplots / EndSubplots; setup 锁定时才读边距)
// 刻度 / 标题 / 图例 / 标注小一号 (kThinFont): ImPlot 在 SetupFinish 量并画刻度 (含标题占位), 在 EndPlot 画标题 / 图例 / 标注 → 两处各包小号字
//   (thin_setup 替 SetupFinish, 须在首个 item 前显式调; thin_end 替 EndPlot); 其间的图内自绘文字与悬停提示照常字号
inline constexpr ImPlotAxisFlags kAxisThin = ImPlotAxisFlags_NoLabel;
inline constexpr float kCardTint = 0.035f, kGridAlpha = 0.125f, kBorderAlpha = 0.25f, kThinFont = 0.8f;
struct ThinPlot {
  ThinPlot() {
    const ImVec4 txt = ImGui::GetStyleColorVec4(ImGuiCol_Text);
    ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(2.0f, 1.0f));
    ImPlot::PushStyleVar(ImPlotStyleVar_LabelPadding, ImVec2(2.0f, 1.0f));
    ImPlot::PushStyleVar(ImPlotStyleVar_PlotBorderSize, 1.0f);
    ImPlot::PushStyleColor(ImPlotCol_FrameBg, ImVec4(0, 0, 0, 0));
    ImPlot::PushStyleColor(ImPlotCol_PlotBg, ImVec4(1, 1, 1, kCardTint));
    ImPlot::PushStyleColor(ImPlotCol_PlotBorder, ImVec4(txt.x, txt.y, txt.z, kBorderAlpha));
    ImPlot::PushStyleColor(ImPlotCol_AxisGrid, ImVec4(txt.x, txt.y, txt.z, kGridAlpha));
  }
  ~ThinPlot() {
    ImPlot::PopStyleColor(4);
    ImPlot::PopStyleVar(3);
  }
  ThinPlot(const ThinPlot &) = delete;
  ThinPlot &operator=(const ThinPlot &) = delete;
};
struct ThinFont {
  ThinFont() { ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kThinFont); }
  ~ThinFont() { ImGui::PopFont(); }
};
// 页首行 / 图首行 (工具 + 状态; 行情页的 Recompute 行与日内栏首行同一号) 的字号: 主字与小号的折中
inline constexpr float kBarFont = 0.9f;
struct BarFont {
  BarFont() { ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kBarFont); }
  ~BarFont() { ImGui::PopFont(); }
};
inline void thin_setup() {
  ThinFont f;
  ImPlot::SetupFinish();
}
inline void thin_end() {
  ThinFont f;
  ImPlot::EndPlot();
}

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
inline void range_bar(DayRange &rg, const std::vector<misc::Ymd> &dates, double day_w) {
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
  dl.AddRectFilled(ImVec2(x0, pp.y), ImVec2(x1, yb), IM_COL32(102, 204, 255, 28));
  const auto handle = [&](float x, bool hot) {
    const ImU32 c = hot ? IM_COL32(190, 240, 255, 255) : IM_COL32(102, 204, 255, 255);
    dl.AddLine(ImVec2(x, pp.y), ImVec2(x, yb), c, hot ? 3.0f : 2.0f);
    constexpr float hw = 5.0f;
    const float cx = std::clamp(x, pp.x + hw, pp.x + ps.x - hw), cy = pp.y + ps.y * 0.5f, hh = ps.y * 0.28f;
    dl.AddRectFilled(ImVec2(cx - hw, cy - hh), ImVec2(cx + hw, cy + hh), c, 3.0f);
    for (const float gx : {cx - 1.5f, cx + 1.5f})
      dl.AddLine(ImVec2(gx, cy - hh * 0.5f), ImVec2(gx, cy + hh * 0.5f), IM_COL32(20, 50, 70, 255), 1.0f);
  };
  handle(x0, act == 1 || act == 3);
  handle(x1, act == 2 || act == 3);
  if (act != 0) { // 起止日贴把手外侧 (放不下改内侧)
    char s0[16], s1[16];
    const misc::Ymd a = dates[rg.d0], b = dates[rg.d1 - 1];
    std::snprintf(s0, sizeof(s0), "%d/%02d/%02d", a / 10000, a / 100 % 100, a % 100);
    std::snprintf(s1, sizeof(s1), "%d/%02d/%02d", b / 10000, b / 100 % 100, b % 100);
    const ImVec2 t0 = ImGui::CalcTextSize(s0), t1 = ImGui::CalcTextSize(s1);
    float lx = x0 - 9.0f - t0.x, rx = x1 + 9.0f;
    if (lx < pp.x)
      lx = x0 + 9.0f;
    if (rx + t1.x > pp.x + ps.x)
      rx = x1 - 9.0f - t1.x;
    const auto label = [&](float tx, const char *s, const ImVec2 &ts) {
      dl.AddRectFilled(ImVec2(tx - 3.0f, pp.y + 2.0f), ImVec2(tx + ts.x + 3.0f, pp.y + 4.0f + ts.y), IM_COL32(10, 20, 30, 220), 3.0f);
      dl.AddText(ImVec2(tx, pp.y + 3.0f), IM_COL32(255, 255, 255, 255), s);
    };
    if (ps.y < 2.f * t0.y) // 矮条放不下: 起止日改在提示里
      ImGui::SetTooltip("%s – %s", s0, s1);
    else
      label(lx, s0, t0), label(rx, s1, t1);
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
    const auto ix = std::views::iota(0, K + 1);
    const int a = static_cast<int>(std::ranges::partition_point(ix, [&](int k) { return edge(k) <= this->lo; }) - ix.begin()) - 1;
    const int b = static_cast<int>(std::ranges::partition_point(ix, [&](int k) { return edge(k) < this->hi; }) - ix.begin());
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
void range_plot(const char *id, ViewBar<V> &vb, const std::vector<misc::Ymd> &dates, double day_w, const E &edge, const ImVec2 &size, bool log, const Line &line) {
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

} // namespace GUI
