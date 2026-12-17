// 行情图的个股图 (ASSET 右栏 / Live 持仓页右栏同一面板): 日内 + 五档 + K 线; 状态行 / 来源注 / 日内的根 (叠加图同读) — 见 QuotesPanel.hpp
#include "fundamental/AssetAxis.hpp"
#include "gui/Tasks.hpp" // StatusColor (状态行进度条 / 更新格)
#include "gui/task_live/LiveLine.hpp"
#include "gui/task_market/ui/QuotesCommon.hpp"
#include "gui/util/Chart.hpp" // kUp / kDn / tint / button_bar
#include "gui/util/Kit.hpp"   // 面板 / 表格样式
#include "gui/util/Stage.hpp"

#include "imgui.h"
#include "implot.h"
#include "implot_internal.h" // ImPlotTicker (刻度区定尺)

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <initializer_list>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Market {

namespace {

// 均线表: 根数 / 名 / 色 (K 线按并后的根)
struct MaDef {
  int n;
  const char *name;
  ImVec4 col;
};
constexpr MaDef kMaDefs[] = {{5, "MA5", ImVec4(0.843f, 0.729f, 0.490f, 1.f)}, {10, "MA10", ImVec4(0.306f, 0.788f, 0.690f, 1.f)}, {20, "MA20", ImVec4(0.773f, 0.525f, 0.753f, 1.f)}};
constexpr ChartSpan kKSpans[] = {{"周", 5}, {"月", 22}, {"年", 250}, {"10年", 2500}}; // K 线档 [交易日]
constexpr const char *kHours[] = {"09:30", "10:30", "11:30/13:00", "14:00", "15:00"};
constexpr float kMinPx = 3.f;  // 蜡烛每根最窄 [px] (窄了并根)
constexpr double kMinSpan = 5; // 视野至少几槽 (框选 / 滚轮)
constexpr ImVec4 kRefTag(0.55f, 0.55f, 0.55f, 1.f);
constexpr float kBookPad = 3.f; // 五档表的格内边距 (横) [px]

// 量 [股] → 手
int fmt_lots(char *buf, int size, double vol) {
  const double h = vol / 100.0;
  return h >= 1e8   ? std::snprintf(buf, size, "%.2f亿手", h / 1e8)
         : h >= 1e4 ? std::snprintf(buf, size, "%.1f万手", h / 1e4)
                    : std::snprintf(buf, size, "%.0f手", h);
}
// 额轴: 金额 [元]
int amount_tick(double v, char *buf, int size, void *) { return std::snprintf(buf, static_cast<size_t>(size), "%s", money_text(std::max(v, 0.0)).c_str()); }
// 右轴: 涨跌幅; 无基准 → 空刻度 (轴照留, 图框不变)
int pct_tick(double v, char *buf, int size, void *ud) {
  return *static_cast<const double *>(ud) > 0 ? std::snprintf(buf, size, "%.1f%%", v) : std::snprintf(buf, size, " ");
}
// 额图的右轴: 不标刻度, 只占与价图右轴同宽的位 (两图图区左右对齐, 蜡烛与额柱上下对得上)
int blank_tick(double, char *buf, int size, void *) { return std::snprintf(buf, size, " "); }
// 涨跌幅标签 (现价 / 前收 / 十字): 至多 7 字 (= 右轴定尺的样板): |p| < 100 两位小数, < 1000 一位, 再大取整
int pct_text(char *buf, int size, double p) {
  const double a = std::abs(p);
  return std::snprintf(buf, static_cast<size_t>(size), a < 100 ? "%+.2f%%" : a < 1000 ? "%+.1f%%"
                                                                                      : "%+.0f%%",
                       p);
}

// 刻度区定尺: 尺寸 = 样板文字的标签框 (同 Tag: 文字 + 两侧 AnnotationPadding), 左 = 价 / 额, 右 = 涨跌幅, 底 = 时刻.
//   ImPlot 的刻度区每帧以上帧 LateSize 为底再随刻度 / 标签撑大 (Tag 经 OverrideSizeLate 计入);
//   底先垫到最大标签框, 各标签的写法又都不超样板 (价 "%.2f" / 额 money_text 三位有效 / 涨跌幅 pct_text / 时刻)
//   ⇒ 现价 / 十字标签随出随没、十字移动、换标的、缩放都不改图框
void pin(ImAxis ax, std::initializer_list<const char *> samples) {
  const ImVec2 pad = ImPlot::GetStyle().AnnotationPadding;
  ImPlotTicker &t = ImPlot::GetCurrentPlot()->Axes[ax].Ticker;
  for (const char *s : samples) {
    const ImVec2 text = ImGui::CalcTextSize(s);
    t.OverrideSizeLate(ImVec2(text.x + 2 * pad.x, text.y + 2 * pad.y));
  }
}
// 当前图各轴定尺 (BeginPlot 之后任意处调; 落到下一帧); x = 底轴有刻度
void pin_axes(bool x) {
  pin(ImAxis_Y1, {"0000.00"});
  pin(ImAxis_Y2, {"+00.00%"});
  if (x)
    pin(ImAxis_X1, {"00-00 00:00", "0000-00-00"});
}

// K 线底轴读数: 分钟根 "MM-DD HH:MM", 日根 "MM-DD", 月以上一根 "YYYY-MM"
int k_tick(double v, char *buf, int size, void *ud) {
  const PlotBars &s = *static_cast<const PlotBars *>(ud);
  const long k = day_at(v);
  if (k < 0 || k >= static_cast<long>(s.days.size()))
    return std::snprintf(buf, size, " ");
  const misc::Ymd d = s.days[static_cast<size_t>(k)];
  if (s.g < kSlots)
    return std::snprintf(buf, size, "%s", md_hm(d, slot_label(slot_at(v))).c_str());
  if (s.g >= 20 * kSlots)
    return std::snprintf(buf, size, "%04d-%02d", d / 10000, d / 100 % 100);
  return std::snprintf(buf, size, "%s", md(d).c_str());
}

int nearest(const PlotBars &s, double at) {
  const int n = static_cast<int>(s.x.size());
  int i = static_cast<int>(std::lower_bound(s.x.begin(), s.x.end(), at) - s.x.begin());
  if (i > 0 && (i == n || s.x[i] - at > at - s.x[i - 1]))
    --i;
  return i;
}

// 第 i 根的时刻: 分钟根 = 短时刻 (槽 = 组末槽除 kSlots 的余), 日根 "YYYY-MM-DD" (几日一根 = 组首日)
std::string when_text(const PlotBars &s, size_t i) {
  const misc::Ymd d = s.bars[i].date;
  return s.g < kSlots ? md_hm(d, slot_label(slot_at(s.x[i] + (s.g - 1) * 0.5))) : misc::dash(d);
}

void tooltip(const PlotBars &s, int i) {
  const Candle &b = s.bars[static_cast<size_t>(i)];
  const std::string when = when_text(s, static_cast<size_t>(i));
  char chg[48] = "";
  if (b.ref > 0)
    std::snprintf(chg, sizeof(chg), "\n涨跌 %+.2f  %+.2f%%", b.close - b.ref, (b.close / b.ref - 1.0) * 100.0);
  if (s.called(static_cast<size_t>(i))) {
    ImGui::SetTooltip("%s\n竞价匹配价 %.2f%s", when.c_str(), b.close, chg);
    return;
  }
  ImGui::SetTooltip("%s\n高 %.2f  低 %.2f\n收 %.2f%s\n额 %s", when.c_str(), b.high, b.low, b.close, chg, money_text(b.amount).c_str());
}

// 一根蜡烛 (当前轴坐标): 实体 from → close, 涨红跌绿 (close vs from), 体至少 1 px; 影线 low → high, 半宽 half; hollow = 空心 (竞价根)
void candle(ImDrawList *dl, double x, double half, double from, double high, double low, double close, bool hollow) {
  const ImU32 col = ImGui::ColorConvertFloat4ToU32(close >= from ? kUp : kDn);
  const float cx = std::round(ImPlot::PlotToPixels(x, 0.0).x) + 0.5f;
  const float x0 = ImPlot::PlotToPixels(x - half, 0.0).x, x1 = ImPlot::PlotToPixels(x + half, 0.0).x;
  const float yo = ImPlot::PlotToPixels(0.0, from).y, yc = ImPlot::PlotToPixels(0.0, close).y;
  dl->AddLine(ImVec2(cx, ImPlot::PlotToPixels(0.0, high).y), ImVec2(cx, ImPlot::PlotToPixels(0.0, low).y), col);
  const float y0 = std::min(yo, yc), y1 = std::max(std::max(yo, yc), y0 + 1.f);
  const ImVec2 a(std::min(x0, cx - 0.5f), y0), b(std::max(x1, cx + 0.5f), y1);
  hollow ? dl->AddRect(a, b, col) : dl->AddRectFilled(a, b, col);
}

// 并根的槽数: span 槽在 px 宽里每根不窄于 kMinPx 的最小 kSlots 因子; days → 不够再取 kSlots 的整数倍 (几日一根)
int lod(double span, float px, bool days) {
  int g = 1;
  while (g < kSlots && (kSlots % g || px * g < kMinPx * span))
    ++g;
  while (days && px * g < kMinPx * span)
    g += kSlots;
  return g;
}

// 每 g 槽并一根 (开取先, 高 / 低取极, 收取后, 额相加; 日 / 前收取组首根), x = 组中点; 含缺口的组整组不画
void merge(PlotBars &s, int g) {
  s.g = g;
  if (g == 1)
    return;
  std::vector<long> holed; // 含缺口的组 (升序)
  for (const double c : s.cut)
    holed.push_back(static_cast<long>(c) / g);
  size_t n = 0;
  long key = -1;
  for (size_t i = 0; i < s.bars.size(); ++i) {
    const long k = static_cast<long>(s.x[i]) / g;
    if (std::ranges::binary_search(holed, k))
      continue;
    if (n && k == key) {
      Candle &b = s.bars[n - 1];
      const Candle &c = s.bars[i];
      b.high = std::max(b.high, c.high);
      b.low = std::min(b.low, c.low);
      b.close = c.close;
      b.amount += c.amount;
      continue;
    }
    key = k;
    s.bars[n] = s.bars[i];
    s.x[n] = static_cast<double>(k * g) + (g - 1) * 0.5;
    ++n;
  }
  s.bars.resize(n);
  s.x.resize(n);
}

// 价 (蜡烛 + 前收 / 现价线, K 线另叠均线; 右轴涨跌幅) 叠 额, x 联动; s = 视野 v 的根 (已并好); 交互 = XView (约束 lim: 家 = 档窗口);
//   y 恒随视野内的根贴合 (日内以前收居中: 上下取两侧较大者对称). 视野的改动在下一帧生效 (本帧已设给 ImPlot).
// 档位按钮叠在价图左上角 (在图之后提交, 抢得到悬停). 画完光标停在按钮处, 调用方显式定位下一块
void plot_chart(const char *id, const PlotBars &s, const XLimits &lim, QuotesView &v, const ImVec2 &size, std::span<const ChartSpan> spans, int &cur) {
  const int n = static_cast<int>(s.bars.size());
  const int w0 = static_cast<int>(std::lower_bound(s.x.begin(), s.x.end(), v.x.lo) - s.x.begin());
  const int w1 = static_cast<int>(std::upper_bound(s.x.begin(), s.x.end(), v.x.hi) - s.x.begin());
  double lo = std::numeric_limits<double>::max(), hi = -lo, vmax = 0;
  for (int i = w0; i < w1; ++i) {
    const Candle &b = s.bars[static_cast<size_t>(i)];
    const double f = s.from(static_cast<size_t>(i));
    lo = std::min({lo, static_cast<double>(b.low), f}), hi = std::max({hi, static_cast<double>(b.high), f}), vmax = std::max(vmax, b.amount);
  }
  if (w0 >= w1)
    lo = hi = s.ref > 0 ? s.ref : 1.0;
  if (s.intraday && s.ref > 0) {
    const double d = std::max(hi - s.ref, s.ref - lo);
    lo = s.ref - d, hi = s.ref + d;
  }
  const double pad = (hi > lo ? hi - lo : hi * 0.01) * 0.06, ylo = lo - pad, yhi = hi + pad;
  const auto pct = [&](double p) { return (p / s.ref - 1.0) * 100.0; };

  std::vector<double> tick_x;
  std::vector<std::string> tick_s;
  std::vector<const char *> tick_p;
  std::vector<double> seps;
  if (s.intraday) {
    const int nd = static_cast<int>(s.days.size());
    if (nd <= 1) {
      for (int h = 0; h < 5; ++h)
        tick_x.push_back(slot_x(0, h * 60 + kEdge)), tick_s.emplace_back(kHours[h]);
    } else {
      for (size_t k = 0; k < static_cast<size_t>(nd); ++k) {
        tick_x.push_back(day_edge(k) + 0.5 * kSlots), tick_s.push_back(md(s.days[k]));
        if (k)
          seps.push_back(day_edge(k));
      }
    }
    for (const std::string &t : tick_s)
      tick_p.push_back(t.c_str());
  }
  DayAxis day_ax{s.days, static_cast<double>(kSlots), kEdge, {}, k_tick, const_cast<PlotBars *>(&s)};
  const auto setup_x = [&](bool labels) {
    ImPlot::SetupAxis(ImAxis_X1, nullptr, labels ? ImPlotAxisFlags_None : ImPlotAxisFlags_NoTickLabels);
    ImPlot::SetupAxisLimits(ImAxis_X1, v.x.lo, v.x.hi, ImPlotCond_Always);
    if (s.intraday)
      ImPlot::SetupAxisTicks(ImAxis_X1, tick_x.data(), static_cast<int>(tick_x.size()), tick_p.data());
    else
      setup_day_axis(day_ax);
  };
  const auto visible = [&](const ImPlotRect &lim, int &a, int &b) {
    a = static_cast<int>(std::lower_bound(s.x.begin(), s.x.end(), lim.X.Min - s.g) - s.x.begin());
    b = static_cast<int>(std::upper_bound(s.x.begin(), s.x.end(), lim.X.Max + s.g) - s.x.begin());
  };
  // 每格: 视野交互 (XView::track; 框选中两格同画选区).
  //   十字光标 (非框选时): 竖线吸附到最近一根, 鼠标在两格任一 (上帧) 即两格同画; 返回 = 本格画横线 (鼠标在本格)
  const auto input = [&] {
    v.x.track();
    const bool here = ImPlot::IsPlotHovered();
    if (v.x.boxing())
      return false;
    if ((here || v.cross) && n > 0) {
      const double x = s.x[static_cast<size_t>(nearest(s, ImPlot::GetPlotMousePos().x))];
      ImPlot::SetNextLineStyle(kCrossLine, 1.f);
      ImPlot::PlotInfLines("##cx", &x, 1);
    }
    return here;
  };
  const auto cross_y = [](double y) {
    ImPlot::SetNextLineStyle(kCrossLine, 1.f);
    ImPlot::PlotInfLines("##cy", &y, 1, ImPlotInfLinesFlags_Horizontal);
  };

  // 贴边: 图区让给蜡烛; 刻度 / 标签 / 图例 / 档位按钮小一号 (ThinFont), 两侧刻度区按样板定宽
  ThinFont font;
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(1, 1));
  ImPlot::PushStyleVar(ImPlotStyleVar_LabelPadding, ImVec2(2, 0));
  ImPlot::PushStyleVar(ImPlotStyleVar_AnnotationPadding, ImVec2(2, 0));
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotBorderSize, 0.f);
  if (!ImPlot::BeginSubplots(id, 2, 1, size, ImPlotSubplotFlags_NoTitle | ImPlotSubplotFlags_NoMenus | ImPlotSubplotFlags_LinkCols, v.rows)) {
    ImPlot::PopStyleVar(4);
    return;
  }

  ImVec2 corner(-1, -1); // 价图区左上角
  if (ImPlot::BeginPlot("##px", ImVec2(), ImPlotFlags_NoMenus | ImPlotFlags_NoBoxSelect | (s.intraday ? ImPlotFlags_NoLegend : 0))) {
    ImPlot::SetupLegend(ImPlotLocation_NorthEast, ImPlotLegendFlags_Horizontal);
    setup_x(false);
    ImPlot::SetupAxisLimits(ImAxis_Y1, ylo, yhi, ImPlotCond_Always);
    ImPlot::SetupAxisFormat(ImAxis_Y1, "%.2f");
    ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_AuxDefault);
    ImPlot::SetupAxisLimits(ImAxis_Y2, s.ref > 0 ? pct(ylo) : 0.0, s.ref > 0 ? pct(yhi) : 1.0, ImPlotCond_Always);
    ImPlot::SetupAxisFormat(ImAxis_Y2, pct_tick, const_cast<double *>(&s.ref));
    pin_axes(false);
    ImPlot::SetupFinish();
    corner = ImPlot::GetPlotPos();
    const ImPlotRect lim = ImPlot::GetPlotLimits();
    // 水平线的两端标签: 左 = 价, 右 = 对前收的涨跌幅 (右轴同一基准)
    const auto tags = [&](double y, const ImVec4 &c) {
      ImPlot::TagY(y, c, "%.2f", y);
      if (!(s.ref > 0))
        return;
      char t[16];
      pct_text(t, sizeof(t), pct(y));
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
      ImPlot::TagY(pct(y), c, "%s", t);
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
    };

    if (!seps.empty()) {
      ImPlot::SetNextLineStyle(kRule, 1.f);
      ImPlot::PlotInfLines("##sep", seps.data(), static_cast<int>(seps.size()));
    }
    if (s.intraday && s.ref > 0) {
      ImPlot::SetNextLineStyle(kRule, 1.f);
      ImPlot::PlotInfLines("##ref", &s.ref, 1, ImPlotInfLinesFlags_Horizontal);
      tags(s.ref, kRefTag);
    }
    std::vector<double> ma(static_cast<size_t>(n));
    for (const MaDef &a : s.intraday ? std::span<const MaDef>{} : std::span<const MaDef>(kMaDefs)) {
      double sum = 0;
      for (int i = 0; i < n; ++i) {
        sum += s.bars[static_cast<size_t>(i)].close;
        if (i >= a.n)
          sum -= s.bars[static_cast<size_t>(i - a.n)].close;
        ma[static_cast<size_t>(i)] = sum / a.n;
      }
      const int m = std::max(0, n - a.n + 1);
      ImPlot::SetNextLineStyle(a.col, 1.f);
      ImPlot::PlotLine(a.name, s.x.data() + (n - m), ma.data() + (n - m), m, ImPlotItemFlags_NoFit);
    }
    if (n > 0 && ImPlot::BeginItem("##k", ImPlotItemFlags_NoLegend)) {
      if (ImPlot::FitThisFrame())
        for (int i = 0; i < n; ++i) {
          ImPlot::FitPoint(ImPlotPoint(s.x[i], s.bars[static_cast<size_t>(i)].low));
          ImPlot::FitPoint(ImPlotPoint(s.x[i], s.bars[static_cast<size_t>(i)].high));
        }
      ImDrawList *dl = ImPlot::GetPlotDrawList();
      int a, b;
      visible(lim, a, b);
      for (int i = a; i < b; ++i) {
        const Candle &k = s.bars[static_cast<size_t>(i)];
        candle(dl, s.x[i], kBody * s.g, s.from(static_cast<size_t>(i)), k.high, k.low, k.close, s.called(static_cast<size_t>(i)));
      }
      ImPlot::EndItem();
    }
    if (n > 0) {
      const double last = s.bars.back().close;
      const ImVec4 c = tint(last, s.ref > 0 ? s.ref : last);
      ImPlot::SetNextLineStyle(ImVec4(c.x, c.y, c.z, 0.55f), 1.f);
      ImPlot::PlotInfLines("##last", &last, 1, ImPlotInfLinesFlags_Horizontal);
      tags(last, c);
    }
    if (input()) { // 十字横线: 左标价 / 右标涨跌幅
      const double y = ImPlot::GetPlotMousePos().y;
      cross_y(y);
      tags(y, kCross);
    }
    ImPlot::EndPlot();
  }

  if (ImPlot::BeginPlot("##vol", ImVec2(), ImPlotFlags_NoMenus | ImPlotFlags_NoBoxSelect | ImPlotFlags_NoLegend)) {
    setup_x(true);
    ImPlot::SetupAxisLimits(ImAxis_Y1, 0, vmax > 0 ? vmax * 1.1 : 1.0, ImPlotCond_Always);
    ImPlot::SetupAxisFormat(ImAxis_Y1, amount_tick, nullptr);
    ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_AuxDefault | ImPlotAxisFlags_NoGridLines);
    ImPlot::SetupAxisFormat(ImAxis_Y2, blank_tick, nullptr);
    pin_axes(true);
    ImPlot::SetupFinish();
    if (!seps.empty()) {
      ImPlot::SetNextLineStyle(kRule, 1.f);
      ImPlot::PlotInfLines("##sep", seps.data(), static_cast<int>(seps.size()));
    }
    if (n > 0 && ImPlot::BeginItem("##v", ImPlotItemFlags_NoLegend)) {
      ImDrawList *dl = ImPlot::GetPlotDrawList();
      int a, b;
      visible(ImPlot::GetPlotLimits(), a, b);
      for (int i = a; i < b; ++i) {
        const Candle &k = s.bars[static_cast<size_t>(i)];
        const ImVec4 c = k.close >= s.from(static_cast<size_t>(i)) ? kUp : kDn;
        const ImVec2 p0 = ImPlot::PlotToPixels(s.x[i] - kBody * s.g, k.amount), p1 = ImPlot::PlotToPixels(s.x[i] + kBody * s.g, 0.0);
        dl->AddRectFilled(ImVec2(std::min(p0.x, p1.x), p0.y), ImVec2(std::max(p0.x, p1.x) + 1.f, p1.y),
                          ImGui::ColorConvertFloat4ToU32(ImVec4(c.x, c.y, c.z, 0.75f)));
      }
      ImPlot::EndItem();
    }
    if (n > 0 && ImPlot::IsPlotHovered()) // 悬停提示只在额图: 价图留给框选 / 十字读价
      tooltip(s, nearest(s, ImPlot::GetPlotMousePos().x));
    if (input()) { // 十字横线: 左标额
      const double y = ImPlot::GetPlotMousePos().y;
      cross_y(y);
      ImPlot::TagY(y, kCross, false);
    }
    if (!v.x.boxing() && (v.x.hov || v.cross) && n > 0) { // 十字竖线落在底轴的时刻
      const size_t i = static_cast<size_t>(nearest(s, ImPlot::GetPlotMousePos().x));
      ImPlot::TagX(s.x[i], kCross, "%s", when_text(s, i).c_str());
    }
    ImPlot::EndPlot();
  }
  ImPlot::EndSubplots();
  ImPlot::PopStyleVar(4);
  XLimits l = lim; // K 线: 滚轮一格 = 左端走到相邻刻度
  if (!s.intraday)
    l.days = &day_ax;
  v.x.settle(l);
  v.cross = v.x.hov;
  if (corner.x >= 0) {
    ImGui::SetCursorScreenPos(ImVec2(corner.x + 4, corner.y + 4));
    button_bar(spans, cur);
  }
}

// 五档 (卖5 → 卖1 / 买1 → 买5): 价 / 涨幅按昨收着色, 额 = 价 × 量, 底条 = 该档额 / 十档最大; 下接摘要. date = 行情日
void render_book(const sina::Quote *p, misc::Ymd date) {
  if (!p || p->sym.empty()) {
    ImGui::TextDisabled("等待快照…");
    return;
  }
  const sina::Quote &q = *p;
  const double ref = q.last_close;
  double wmax = 0;
  for (int k = 0; k < sina::kLevels; ++k)
    wmax = std::max({wmax, q.bid[k] * q.bid_vol[k], q.ask[k] * q.ask_vol[k]});
  constexpr const char *kAsk[] = {"卖1", "卖2", "卖3", "卖4", "卖5"}, *kBid[] = {"买1", "买2", "买3", "买4", "买5"};
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(kBookPad, 0));
  if (ImGui::BeginTable("##book", 4, ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_NoSavedSettings)) {
    ImGui::TableSetupColumn("档");
    ImGui::TableSetupColumn("价");
    ImGui::TableSetupColumn("额", ImGuiTableColumnFlags_WidthStretch);
    ImGui::TableSetupColumn("涨幅");
    const auto row = [&](const char *name, float px, double vol, bool last) {
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      ImGui::TextDisabled("%s", name);
      if (!(px > 0)) {
        ImGui::TableSetColumnIndex(1);
        ImGui::TextDisabled("-");
        return;
      }
      const ImVec4 c = tint(px, ref);
      ImGui::TableSetColumnIndex(1);
      ImGui::TextColored(c, "%.2f", px);
      ImGui::TableSetColumnIndex(2);
      if (wmax > 0) {
        const ImVec2 p = ImGui::GetCursorScreenPos();
        const float w = ImGui::GetContentRegionAvail().x * static_cast<float>(px * vol / wmax);
        ImGui::GetWindowDrawList()->AddRectFilled(p, ImVec2(p.x + w, p.y + ImGui::GetTextLineHeight()), IM_COL32(86, 156, 214, 56));
      }
      ImGui::TextUnformatted(money_text(px * vol).c_str());
      ImGui::TableSetColumnIndex(3);
      if (ref > 0)
        ImGui::TextColored(c, "%+.2f%%", (px / ref - 1.0) * 100.0);
      if (last) // 卖 / 买 分界
        ImGui::GetWindowDrawList()->AddLine(ImVec2(ImGui::GetWindowPos().x, ImGui::GetItemRectMax().y + 1.f),
                                            ImVec2(ImGui::GetWindowPos().x + ImGui::GetWindowWidth(), ImGui::GetItemRectMax().y + 1.f),
                                            ImGui::GetColorU32(kRule));
    };
    for (int k = sina::kLevels - 1; k >= 0; --k)
      row(kAsk[k], q.ask[k], q.ask_vol[k], k == 0);
    for (int k = 0; k < sina::kLevels; ++k)
      row(kBid[k], q.bid[k], q.bid_vol[k], false);
    ImGui::EndTable();
  }
  ImGui::Spacing();
  if (ImGui::BeginTable("##kv", 4, ImGuiTableFlags_SizingStretchProp | ImGuiTableFlags_NoSavedSettings)) {
    ImGui::TableSetupColumn("k0", ImGuiTableColumnFlags_WidthFixed);
    ImGui::TableSetupColumn("v0", ImGuiTableColumnFlags_WidthStretch);
    ImGui::TableSetupColumn("k1", ImGuiTableColumnFlags_WidthFixed);
    ImGui::TableSetupColumn("v1", ImGuiTableColumnFlags_WidthStretch);
    char vol[32];
    fmt_lots(vol, sizeof(vol), q.volume);
    const auto px = [&](const char *k, float v) {
      ImGui::TableNextColumn();
      ImGui::TextDisabled("%s", k);
      ImGui::TableNextColumn();
      if (v > 0)
        ImGui::TextColored(tint(v, ref), "%.2f", v);
      else
        ImGui::TextDisabled("-");
    };
    const auto txt = [&](const char *k, const char *v) {
      ImGui::TableNextColumn();
      ImGui::TextDisabled("%s", k);
      ImGui::TableNextColumn();
      ImGui::TextUnformatted(v);
    };
    px("今开", q.open);
    px("最高", q.high);
    px("最低", q.low);
    ImGui::TableNextColumn();
    ImGui::TextDisabled("昨收");
    ImGui::TableNextColumn();
    ImGui::Text("%.2f", q.last_close);
    txt("量", vol);
    txt("额", money_text(q.amount).c_str());
    char amp[16] = "-";
    if (ref > 0 && q.high > 0)
      std::snprintf(amp, sizeof(amp), "%.2f%%", (q.high - q.low) / ref * 100.0);
    txt("振幅", amp);
    char when[16];
    std::snprintf(when, sizeof(when), "%02d:%02d:%02d", q.sec / 3600, q.sec / 60 % 60, q.sec % 60);
    txt(q.date == date ? "时刻" : misc::dash(q.date).c_str(), when);
    ImGui::EndTable();
  }
  ImGui::PopStyleVar();
}

// K 线的日根 = 源的日序列
std::vector<Candle> k_days(const Source &src) {
  std::vector<Candle> o(src.size());
  for (size_t i = 0; i < o.size(); ++i)
    o[i] = src.candle(i);
  return o;
}

// K 线视野 [lo, hi] 的根 (px = 图宽; days = k_days, 分钟根读 src 同下标): g = lod (可几日一根); 涨跌基准 = 末根前收.
//   g < kSlots → 各日的分钟根 (该日无分钟 → 空), 否则日根; 视野左侧多取最长均线的根数 (均线起得来), 再按 g 并根
void k_bars(std::span<const Candle> days, const Source &src, double lo, double hi, float px, PlotBars &s) {
  s = {};
  const int g = lod(hi - lo, px, true);
  const long nd = static_cast<long>(days.size());
  long k0 = std::clamp(day_at(lo - static_cast<double>(std::end(kMaDefs)[-1].n) * g), 0L, nd);
  const long k1 = std::clamp(day_at(hi) + 1, k0, nd);
  if (g > kSlots)
    k0 -= k0 % (g / kSlots);
  for (const Candle &c : days)
    s.days.push_back(c.date);
  if (nd)
    s.ref = days.back().ref;
  if (g <= kSlots && src.joined && src.today->call)
    s.call = static_cast<int>(src.daily.size());
  Bars b;
  for (long k = k0; k < k1; ++k) {
    const size_t kk = static_cast<size_t>(k);
    const Candle &d = days[kk];
    if (g >= kSlots) {
      s.push(d, slot_x(kk, kLastSlot * 0.5));
      continue;
    }
    if (!src.bars(kk, b))
      continue;
    for (int j = 0; j < kSlots; ++j)
      if (b.has[static_cast<size_t>(j)])
        s.push({b.cell[static_cast<size_t>(j)], d.date, d.ref}, slot_x(kk, j));
      else if (b.hole[static_cast<size_t>(j)])
        s.cut.push_back(slot_x(kk, j));
  }
  merge(s, g);
}

// 标题行 (标题 · 最新价 / 涨跌) + 注行: 恒两行, 图区起点不随内容动 (注行末可再 SameLine 一个 SmallButton, 同高)
void header(const char *title, const Source &src, const char *note) {
  ImGui::TextUnformatted(title);
  if (const Candle *k = src.last(); k && k->ref > 0) {
    ImGui::SameLine();
    ImGui::TextColored(tint(k->close, k->ref), "%.2f  %+.2f  %+.2f%%", k->close, k->close - k->ref, (k->close / k->ref - 1.0) * 100.0);
  }
  ImGui::TextDisabled("%s", note);
}

// ---- 状态行 (个股图 / 叠加图同一条): 此刻 (本机时刻) + 进度条 (各路在取的与价格库在做的合计) + 盘口快照的出口 (直连 / 代理 + 已用);
//      悬停 = 一张表: 行 = 交易所 (A 股一行, 外盘按所名), 列 = 快照 + 各级 K; 表下另列价格库 (在做 / 用不了) 与日内特征库 (worker/live/LiveBoard.hpp);
//      点击 = 同一张表常驻 (点外面即收; 格上悬停 = 该格的来源与读法), 表上一个刷新 = 两路快照即刻重试;
//      色一律全局色表 (StatusColor), 表格 / 进度条同一口径: 绿 = 齐 / 紫 = 在取 / 黄 = 缺 / 红 = 失败 · 停滞 / 灰 = 不取 · 无此级 · 未到 ----
constexpr const char *kRouteColName[kRouteCols] = {"1分", "5分", "15分", "30分", "60分", "日"};
// 一格的状态: 色 + 字
struct Mark {
  TaskStatus::Kind kind;
  std::string text;
};
Mark snap_mark(const RouteStatus &s) {
  if (s.stalled())
    return {TaskStatus::Kind::Error, "停滞"};
  return s.date ? Mark{TaskStatus::Kind::Ready, "✓"} : Mark{TaskStatus::Kind::Muted, "等首轮"};
}
Mark cell_mark(const RouteCell &c) {
  if (!c.has)
    return {TaskStatus::Kind::Muted, "—"};
  if (c.idle)
    return {TaskStatus::Kind::Muted, c.idle};
  if (c.fail)
    return {TaskStatus::Kind::Error, "失败 " + std::to_string(c.fail)};
  if (c.busy())
    return {TaskStatus::Kind::Busy, std::to_string(c.got) + "/" + std::to_string(c.n)};
  if (c.lack)
    return {TaskStatus::Kind::Warn, "缺 " + std::to_string(c.lack)};
  return {TaskStatus::Kind::Ready, "✓"};
}
// 格上悬停的读法: 快照 / K 两类 × 两路
void route_tip(int r, bool snap) {
  if (snap)
    tip("快照 hq.sinajs.cn: %s, 盘中 %ds 一轮\n• 用途: %s\n• 停滞: 距末次取到超 节拍 + %ds\n• 没取到: 隔 %ds 再问, 不退避 (出口坏了由代理池换); 点刷新即刻再取",
        r == kRouteStock ? "全市场 800 只一批 (另一批订阅码)" : "此刻在市的品种一批", StockService::kTick,
        r == kRouteStock ? "合成当日分钟 K + 末快照五档" : "拼此刻所在分钟的暂根", StockService::kStall, StockService::kAgain);
  else if (r == kRouteStock)
    tip("分钟 K 补根 quotes.sina.cn: 快照没盯住的根逐只补, 一只一请求\n• 已取 / 已取 + 待取\n• 缺: 有缺口的只 (缺口所在根定稿才补)\n• 失败: 末次没取到的只 (至多 %ds 后再排)\n• 等快照: 首轮快照未到, 不排补取\n• 不补: 行情日已入基本面",
        StockService::kPoll);
  else
    tip("K 线 (新浪各族 host): 到点逐品种取\n• 已取 / 到点\n• 缺: 有断链待补的品种\n• 失败: 末次没取到的品种 (隔 %ds 再试)", ForeignService::kRetry);
}
// ---- 盘口快照的出口: 色 = 代理 紫 / 直连 绿 / 提取失败 黄 / 待提 灰 (状态行的底色 / 表下的出口字同一口径;
//      表里快照列的底色 (色晕) 无出口一律黄, 表下有色例) ----
constexpr int kLowLeft = 100; // 订单余量低于此标红 (快代理后台的默认预警线)
// 时长: 1h02m03s / 2m03s / 3s
std::string hms(std::time_t s) {
  const int h = static_cast<int>(s / 3600), m = static_cast<int>(s / 60 % 60), x = static_cast<int>(s % 60);
  char b[32];
  if (h)
    std::snprintf(b, sizeof(b), "%dh%02dm%02ds", h, m, x);
  else if (m)
    std::snprintf(b, sizeof(b), "%dm%02ds", m, x);
  else
    std::snprintf(b, sizeof(b), "%ds", x);
  return b;
}
// 出口: 色 + 名 (代理不带地址)
Mark ip_head(const IpStatus &ip) {
  if (!ip.addr.empty())
    return {TaskStatus::Kind::Busy, "代理"};
  if (ip.direct)
    return {TaskStatus::Kind::Ready, "直连"};
  return ip.why.empty() ? Mark{TaskStatus::Kind::Muted, "代理待提"} : Mark{TaskStatus::Kind::Warn, "代理提取失败"};
}
// 当前出口已用多久 (无出口 = 空)
std::string ip_age(const IpStatus &ip) { return ip.addr.empty() && !ip.direct ? std::string() : hms(std::max<std::time_t>(0, std::time(nullptr) - ip.got)); }
// 状态行的一句: 出口 + 已用
Mark ip_mark(const IpStatus &ip) {
  Mark m = ip_head(ip);
  if (const std::string a = ip_age(ip); !a.empty())
    m.text += " " + a;
  return m;
}
// 表格一格的底色 (色晕): 色淡铺
void cell_bg(TaskStatus::Kind k) {
  const ImVec4 c = StatusColor(k);
  ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, 0.22f)));
}
void ip_tip() {
  tip("盘口快照 (hq.sinajs.cn: A 股 / 外盘 / 实盘取价) 的出口 (快代理私密代理池; 分钟 K / 外盘 K 直连)\n• 直连优先: 无 IP 先直连, 直连不通才提 IP; IP 到期 / 判坏后先回试直连\n• 不退避: 没取到即刻再问; 新浪 403 即判坏, 网络错 %ds 内反复都不通判坏; IP 到期前至多 %ds 即弃 (时长照每个 IP 的提取回包)\n• 成功 / 请求: 当前出口 (换出口清零)\n• 落盘: output/data/quote/ip_pool.json, 重启照用未到期的 IP; 凭据见 Settings → 数据源凭据",
      IpPool::kWindow, IpPool::kMargin);
}
// 代理池 (表下, 两行, 只重点着色; 状态行只出 出口 + 已用, 余下的详情都在这里):
//   ① 出口 (IP 带地址) · 已用 / IP 可用时长 · 成功 / 请求 (有败 = 黄) ② 今日已提 · 判坏 (有 = 黄) · 订单余量 (低 = 红) · 提取失败的原因 (黄)
void ip_line(const IpStatus &ip) {
  bool lead = true;
  const auto put = [&](TaskStatus::Kind k, const std::string &s) { // 接着上一段写 (lead = 新起一行)
    if (!std::exchange(lead, false))
      ImGui::SameLine(0, 0);
    if (k == TaskStatus::Kind::Muted)
      ImGui::TextDisabled("%s", s.c_str());
    else
      ImGui::TextColored(StatusColor(k), "%s", s.c_str());
  };
  constexpr TaskStatus::Kind M = TaskStatus::Kind::Muted;
  ImGui::BeginGroup();
  const Mark h = ip_head(ip);
  put(h.kind, h.text + (ip.addr.empty() ? "" : " " + ip.addr));
  if (const std::string a = ip_age(ip); !a.empty()) {
    put(M, " · 已用 " + a + (ip.addr.empty() ? "" : " / " + hms(ip.expire - ip.got)) + " · 成功 ");
    put(ip.ok < ip.sent ? TaskStatus::Kind::Warn : M, std::to_string(ip.ok) + "/" + std::to_string(ip.sent));
  }
  lead = true;
  put(M, "今日已提 " + std::to_string(ip.used) + " 个 · 判坏 ");
  put(ip.bad ? TaskStatus::Kind::Warn : M, std::to_string(ip.bad));
  if (ip.left >= 0) {
    put(M, " · 余 ");
    put(ip.left < kLowLeft ? TaskStatus::Kind::Error : M, std::to_string(ip.left));
  }
  if (!ip.why.empty()) {
    put(M, " · ");
    put(TaskStatus::Kind::Warn, ip.why);
  }
  ImGui::EndGroup();
  if (ImGui::IsItemHovered())
    ip_tip();
}
// 色例 (表下): 快照列的底色 = 出口
void ip_legend() {
  const float h = ImGui::GetTextLineHeight();
  ImGui::TextDisabled("快照底色:");
  for (const auto &[k, name] : {std::pair(TaskStatus::Kind::Busy, "代理"), std::pair(TaskStatus::Kind::Ready, "直连"), std::pair(TaskStatus::Kind::Warn, "无出口")}) {
    ImGui::SameLine(0, 8);
    const ImVec2 p = ImGui::GetCursorScreenPos();
    const ImVec4 c = StatusColor(k);
    ImGui::GetWindowDrawList()->AddRectFilled(ImVec2(p.x, p.y + h * 0.15f), ImVec2(p.x + h * 0.7f, p.y + h * 0.85f), ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, 0.5f)), 2.f);
    ImGui::Dummy(ImVec2(h * 0.7f, h));
    ImGui::SameLine(0, 4);
    ImGui::TextDisabled("%s", name);
  }
}
// 日内特征库 (临时库; 今天由上表 A 股一路的新浪当日驱动, 临时整日由 bar1m 分片): 标题一行, 其下一库一条 "• 池中文名: 一句话" (悬停 = 详情; 同 Compute 库表的临时列)
void live_lines() {
  const std::shared_ptr<const live_board::Board> b = live_board::get();
  if (b->empty()) {
    ImGui::TextDisabled("日内特征库: 未起 (随 Live → Board 选中的组合所用的池起建)");
    return;
  }
  ImGui::TextDisabled("日内特征库 (临时库):");
  for (const auto &[l, s] : *b)
    GUI::Live::live_line(l, s, "• " + pool_def(lib_pool(l)).name_cn + ":");
}
// 悬停 / 常驻的表
void route_table(const Frame &f) {
  if (ImGui::BeginTable("##routes", 2 + kRouteCols, kSheetFlags)) {
    ImGui::TableSetupColumn("交易所");
    ImGui::TableSetupColumn("快照");
    for (const char *c : kRouteColName)
      ImGui::TableSetupColumn(c);
    head_row();
    const auto cell = [](const Mark &m) { // 居中一格
      ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.f, ImGui::GetContentRegionAvail().x - ImGui::CalcTextSize(m.text.c_str()).x) * 0.5f);
      ImGui::TextColored(StatusColor(m.kind), "%s", m.text.c_str());
    };
    for (int r = 0; r < kRoutes; ++r) {
      const RouteStatus &s = f.route[static_cast<size_t>(r)];
      const Mark snap = snap_mark(s);
      for (const RouteRow &w : s.rows) {
        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::TextUnformatted(w.name);
        ImGui::TableNextColumn();
        cell_bg( // 底色 = 盘口快照的出口 (待提 / 提取失败都算无出口)
            f.ip.addr.empty() && !f.ip.direct ? TaskStatus::Kind::Warn : ip_head(f.ip).kind);
        cell(snap);
        if (ImGui::IsItemHovered())
          route_tip(r, true);
        for (const RouteCell &c : w.cells) {
          ImGui::TableNextColumn();
          cell(cell_mark(c));
          if (c.has && ImGui::IsItemHovered())
            route_tip(r, false);
        }
      }
    }
    ImGui::EndTable();
  }
  ip_legend();
  if (!f.lack.empty())
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "价格库用不了: %s", f.lack.c_str());
  else if (!f.lib.idle || !f.view)
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "%s", f.lib.idle ? "价格库待发布…" : f.lib.text().c_str());
  live_lines();
  ip_line(f.ip); // 出网 (最下): 代理池
}

} // namespace

// 日内的根 = 日轴各日的分钟 (源的日序列; 某日无源 → 留空; 缺口记进 cut, guess = 带估值的缺口改收作估值根), x = 第 k 日 · kSlots + 槽;
//   价前复权到末个有根日 (末日真价; Source::adj); 分钟根的前收 = 同日日根的 (同乘); 涨跌基准 = 末个有根日的前收
void intra_bars(const Source &src, std::span<const misc::Ymd> days, PlotBars &s, bool guess) {
  s.intraday = true;
  s.days.assign(days.begin(), days.end());
  struct Got {
    size_t k, i; // 日轴 / 日序列下标
    Bars b;
  };
  std::vector<Got> got;
  src.each_day(days, [&](size_t k, size_t i, const Bars &b) { got.push_back({k, i, b}); });
  if (got.empty())
    return;
  const double end = src.adj(got.back().i); // 末个有根日的复权倍数
  for (const auto &[k, i, b] : got) {
    if (i == src.daily.size() && src.today->call)
      s.call = static_cast<int>(k);
    const double a = src.adj(i) / end;
    const float ref = static_cast<float>(src.candle(i).ref * a);
    s.ref = ref;
    for (size_t j = 0; j < static_cast<size_t>(kSlots); ++j) {
      const double x = slot_x(k, static_cast<double>(j));
      const bool est = guess && b.guess[j];
      if (b.has[j] || est) {
        s.push({scaled(b.cell[j], a), days[k], ref}, x);
        if (guess)
          s.est.push_back(est);
      } else if (b.hole[j]) {
        s.cut.push_back(x);
      }
    }
  }
}

// 来源注 (个股 / 篮子同一行; 只历史, 当日两路的时刻在状态行): all.bar 库末日 · 基本面段末日 · 新浪归档末日;
//   行情日 (y = 当日; nullptr = 未到) 在日脊之后却接不上 (历史落后) → 注明, 返回 true
bool coverage(const PriceView &v, const Quote::Live *y, char *buf, size_t size) {
  assert(size >= 160);
  const misc::Ymd a = v.lib_last(), f = v.fund_last(), b = v.last();
  const auto at = [&] { return static_cast<size_t>(std::strlen(buf)); };
  std::snprintf(buf, size, "all.bar 至 %s", md(a).c_str());
  if (f > a)
    std::snprintf(buf + at(), size - at(), " · bar1d / bar1m 补至 %s", md(f).c_str());
  if (b > f)
    std::snprintf(buf + at(), size - at(), " · 新浪归档补至 %s", md(b).c_str());
  if (!y || y->date <= b || v.joins(y->prev))
    return false;
  std::snprintf(buf + at(), size - at(), " · 历史落后, 未接当日 %s", md(y->date).c_str());
  return true;
}

void status_line(QuoteHub &mk, bool after) {
  const Frame &f = mk.now();
  if (after)
    ImGui::SameLine(0, 10);
  double done = 0, total = 0;
  bool lack = !f.lack.empty(), bad = false; // 黄 = 缺 / 价格库用不了; 红 = 停滞 / 失败
  for (const RouteStatus &s : f.route) {
    bad = bad || s.stalled();
    for (int l = 0; l < kRouteCols; ++l) {
      const RouteCell c = s.col(l);
      bad = bad || c.fail, lack = lack || c.lack;
      if (c.busy())
        done += c.got, total += c.n;
    }
  }
  if (!f.lib.idle && f.lib.total)
    done += static_cast<double>(f.lib.done), total += static_cast<double>(f.lib.total);
  ImGui::BeginGroup();
  const int sec = misc::local_now().sec;
  ImGui::TextColored(StatusColor(bad ? TaskStatus::Kind::Error : TaskStatus::Kind::Muted), "%02d:%02d:%02d", sec / 3600, sec / 60 % 60, sec % 60);
  ImGui::SameLine(0, 6);
  const float h = ImGui::GetTextLineHeight(), w = ImGui::CalcTextSize("00:00:00").x, bh = std::floor(h * 0.4f);
  const ImVec2 p = ImGui::GetCursorScreenPos(), p0(p.x, p.y + std::floor((h - bh) * 0.5f));
  const ImVec4 k = StatusColor(bad ? TaskStatus::Kind::Error : lack    ? TaskStatus::Kind::Warn
                                                           : total > 0 ? TaskStatus::Kind::Busy
                                                                       : TaskStatus::Kind::Ready);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->AddRectFilled(p0, ImVec2(p0.x + w, p0.y + bh), ImGui::GetColorU32(ImVec4(k.x, k.y, k.z, 0.15f)), bh * 0.5f);
  dl->AddRectFilled(p0, ImVec2(p0.x + w * static_cast<float>(total > 0 ? done / total : 1.0), p0.y + bh), ImGui::GetColorU32(ImVec4(k.x, k.y, k.z, 0.75f)), bh * 0.5f);
  ImGui::Dummy(ImVec2(w, h));
  { // 盘口快照的出口: 只 直连 / 代理 + 已用 (底色分出口; 详情在表下)
    const IpStatus &ip = f.ip;
    ImGui::SameLine(0, 8);
    const Mark m = ip_mark(ip);
    const ImVec4 c = StatusColor(m.kind);
    const ImVec2 at = ImGui::GetCursorScreenPos(), sz = ImGui::CalcTextSize(m.text.c_str()), pad(6.f, 1.f);
    dl->AddRectFilled(ImVec2(at.x, at.y - pad.y), ImVec2(at.x + sz.x + 2 * pad.x, at.y + sz.y + pad.y), ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, 0.3f)), 3.f);
    ImGui::SetCursorScreenPos(ImVec2(at.x + pad.x, at.y));
    ImGui::TextUnformatted(m.text.c_str());
    ImGui::SameLine(0, 0);
    ImGui::Dummy(ImVec2(pad.x, sz.y));
  }
  ImGui::EndGroup();
  if (ImGui::IsItemClicked())
    ImGui::OpenPopup("##routes");
  else if (ImGui::IsItemHovered() && !ImGui::IsPopupOpen("##routes")) {
    ImGui::BeginTooltip();
    route_table(f);
    ImGui::EndTooltip();
  }
  if (ImGui::BeginPopup("##routes")) {
    if (ImGui::SmallButton("刷新"))
      mk.kick();
    if (ImGui::IsItemHovered())
      ImGui::SetTooltip("两路各批快照即刻再取一拍");
    route_table(f);
    ImGui::EndPopup();
  }
}

// 个股图的两级键控缓存: 外级 = 标的的源 (持着所读的存储) + 日内日轴 → 内级 = K 线视野 / 图宽
struct StockKey {
  Source src;
  std::vector<misc::Ymd> days;
  bool operator==(const StockKey &) const = default;
};
struct KlineKey {
  double lo = 0, hi = 0;
  float px = 0;
  bool operator==(const KlineKey &) const = default;
};
struct StockData {
  PlotBars intra;              // 日内 (未并根)
  std::vector<Candle> days;    // K 线的日根 [k] (= 源的日序列)
  Stage<KlineKey, PlotBars> k; // K 线视野的根 (视野 / 图宽变才重建)
};
struct StockSeries : Stage<StockKey, StockData> {};

namespace {

// 两图 (同一形: 档窗口 = 家; 界 = 日内的日轴 ⇄ K 线的全史): 日内 = 日轴各日
void plot_intraday(const char *name, const PlotBars &intra, uint32_t id, ChartState &st, const ImVec2 &size) {
  const size_t nd = std::max<size_t>(1, intra.days.size());
  const double lo = day_edge(0), hi = day_edge(nd);
  st.iv.x.reset({id, st.intraday, nd}, lo, hi);
  PlotBars s = intra;
  merge(s, lod(st.iv.x.hi - st.iv.x.lo, size.x, false));
  plot_chart(name, s, {lo, hi, lo, hi, kMinSpan}, st.iv, size, kIntraSpans, st.intraday);
}
// K 线档窗口右端 = 最新一日; 不足一档的历史靠右, 左侧留空
void plot_k(const char *name, StockSeries &c, uint32_t id, ChartState &st, const ImVec2 &size) {
  StockData &v = c.val;
  const size_t nd = v.days.size();
  const double hi = day_edge(nd), lo = hi - kKSpans[st.kline].days * kSlots;
  st.kv.x.reset({id, st.kline, nd}, lo, hi);
  v.k.update({st.kv.x.lo, st.kv.x.hi, size.x}, [&](PlotBars &b) { k_bars(v.days, c.key.src, st.kv.x.lo, st.kv.x.hi, size.x, b); });
  plot_chart(name, v.k.val, {lo, hi, std::min(lo, day_edge(0)), hi, kMinSpan}, st.kv, size, kKSpans, st.kline);
}

// 个股行情的图区: 上 日内 (右挂五档, 定宽 = 样板一行; 上下 6 : 4) / 下 K 线; 图占其余, 是主体.
//   显式定位 (档位按钮叠在图上, 画完光标不在流式位置)
void charts(const char *name, StockSeries &c, uint32_t id, ChartState &st, const sina::Quote *book, misc::Ymd date) {
  ImGui::PushID(name);
  const float gap = 2.f;
  const ImVec2 p0 = ImGui::GetCursorScreenPos(), avail = ImGui::GetContentRegionAvail();
  float bw = 0; // 五档宽: 小一号字下样板一行 (档 · 价 · 额 · 涨幅) + 各格内边距
  {
    ThinFont f;
    for (const char *s : {"卖5", "0000.00", "000.0万", "+00.00%"})
      bw += ImGui::CalcTextSize(s).x + 2 * kBookPad;
    bw = std::ceil(bw);
  }
  const float iw = avail.x - bw - gap;
  const float top_h = std::floor((avail.y - gap) * 0.6f);
  plot_intraday("##ichart", c.val.intra, id, st, ImVec2(iw, top_h));
  ImGui::SetCursorScreenPos(ImVec2(p0.x + iw + gap, p0.y));
  ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(0, 0));
  ImGui::BeginChild("##book", ImVec2(bw, top_h), false);
  {
    ThinFont f;
    render_book(book, date);
  }
  ImGui::EndChild();
  ImGui::PopStyleVar();
  ImGui::SetCursorScreenPos(ImVec2(p0.x, p0.y + top_h + gap));
  plot_k("##kchart", c, id, st, ImVec2(avail.x, avail.y - top_h - gap));
  ImGui::PopID();
}

} // namespace

void Want(QuoteHub &mk, StockState &st, uint32_t id) {
  if (id != st.want) {
    st.want = id;
    mk.select(id);
  }
  if (id == Ref::kNone)
    st.shown = Ref::kNone;
  else if (mk.want({kStock, id}, true))
    st.shown = id;
}

void RenderStockPanel(QuoteHub &mk, StockState &st, const std::string &title) {
  const Frame &f = mk.now();
  if (st.shown == Ref::kNone) {
    const Ref r{kStock, st.want};
    status_line(mk, false);
    if (st.want == Ref::kNone)
      ImGui::TextWrapped("点表格中的一行查看行情.");
    else
      ImGui::TextWrapped("读取历史… %s", mk.wait({&r, 1}).c_str());
    return;
  }
  const uint32_t id = st.shown;
  const Source src = f.of({kStock, id});
  const std::vector<misc::Ymd> days = IntraDays(mk, st.chart.intraday);
  if (!st.series)
    st.series = std::make_shared<StockSeries>();
  st.series->update({src, days}, [&](StockData &d) {
    d = {.days = k_days(src)};
    intra_bars(src, days, d.intra, false);
  });

  char note[256];
  if (st.want != id)
    std::snprintf(note, sizeof(note), "读取 %s 历史…", asset_axis().code(st.want).c_str());
  else if (!f.view)
    std::snprintf(note, sizeof(note), "只画当日 · %s", f.lack.c_str());
  else {
    coverage(*f.view, f.live.get(), note, sizeof(note));
    if (!src.se)
      std::snprintf(note + std::strlen(note), sizeof(note) - std::strlen(note), " · 本只无历史, 只画当日");
  }
  if (!mk.listed(id))
    std::snprintf(note + std::strlen(note), sizeof(note) - std::strlen(note), " · 不在新浪全市场");
  header(title.c_str(), src, note);
  status_line(mk, true);
  charts("stock", *st.series, id, st.chart, f.live ? f.live->quote(id) : nullptr, f.live ? f.live->date : 0);
}

std::vector<misc::Ymd> IntraDays(const QuoteHub &mk, int span) {
  const Quote::Live *y = mk.now().live.get();
  if (!y || !y->date) // 行情日未知 (首轮快照前)
    return {};
  const std::vector<misc::Ymd> &trading = mk.calendar().days;
  const auto end = std::lower_bound(trading.begin(), trading.end(), y->date);
  std::vector<misc::Ymd> days(end - std::min<std::ptrdiff_t>(kIntraSpans[span].days - 1, end - trading.begin()), end);
  days.push_back(y->date);
  return days;
}

} // namespace GUI::Market
