#include "gui/task_market/ui/QuotesPanel.hpp"
#include "fundamental/AssetAxis.hpp"
#include "gui/Tasks.hpp"         // StatusColor (补分钟进度条 = 进行中色)
#include "gui/quote/Foreign.hpp" // 24h 档的外盘原始根
#include "gui/util/Chart.hpp"    // kUp / kDn / tint / toggle_button / button_bar / EndTag
#include "gui/util/HoverSync.hpp"
#include "gui/util/Sparkline.hpp" // 走势格 (sparkzero)
#include "gui/util/Stage.hpp"
#include "gui/util/Tip.hpp"
#include "shared/Basket.hpp" // 0 轴净流入柱的默认标的 (全A.等)

#include "imgui.h"
#include "implot.h"
#include "implot_internal.h"

#include <algorithm>
#include <cassert>
#include <cfloat>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Market {

namespace {

constexpr ImVec4 kRule(0.55f, 0.55f, 0.55f, 0.45f);
constexpr int kMaN[] = {5, 10, 20};
constexpr const char *kMaName[] = {"MA5", "MA10", "MA20"};
constexpr ImVec4 kMaCol[] = {ImVec4(0.843f, 0.729f, 0.490f, 1.f), ImVec4(0.306f, 0.788f, 0.690f, 1.f),
                             ImVec4(0.773f, 0.525f, 0.753f, 1.f)};
constexpr int kIntras = 5; // 日内档: 第 k 档 = k + 1 日
constexpr const char *kIntraName[kIntras] = {"日内", "2日", "3日", "4日", "5日"};
constexpr const char *kFlowUnitName[] = {"占比", "金额"};
constexpr int kKSpan[] = {5, 22, 250, 2500}; // K 线档 [交易日]
constexpr const char *kKName[] = {"周", "月", "年", "10年"};
constexpr const char *kHours[] = {"09:30", "10:30", "11:30/13:00", "14:00", "15:00"};
constexpr double kBody = 0.35; // 蜡烛 / 额柱半宽 [槽]
constexpr float kMinPx = 3.f;  // 蜡烛每根最窄 [px] (窄了并根)
constexpr double kMinSpan = 5; // 视野至少几槽 (框选 / 滚轮)
constexpr double kWheel = 0.8; // 滚轮一格视野宽 × kWheel (向前 = 放大)
constexpr ImVec4 kRefTag(0.55f, 0.55f, 0.55f, 1.f);
constexpr ImVec4 kGridTag(0.62f, 0.62f, 0.62f, 0.8f);                                     // 叠加图横网格的内标小字
constexpr float kTagScale = 0.8f, kGridPx = 28.f;                                         // 叠加图内标小字字号 (× 字体) / 横网格约每格像素
constexpr ImVec4 kCross(0.85f, 0.85f, 0.85f, 1.f), kCrossLine(0.85f, 0.85f, 0.85f, 0.5f); // 十字光标: 标签底 / 线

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

// 刻度区定尺: 尺寸 = 样板文字的标签框 (同 Tag: 文字 + 两侧 AnnotationPadding), 左 = 价 / 量 / 额, 右 = 涨跌幅, 底 = 时刻.
//   ImPlot 的刻度区每帧以上帧 LateSize 为底再随刻度 / 标签撑大 (Tag 经 OverrideSizeLate 计入);
//   底先垫到最大标签框 ⇒ 现价 / 十字标签随出随没、换标的、缩放都不改图框. 超尺的刻度照实撑开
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
  pin(ImAxis_Y1, {"0000.00", "0000万", "0000.00亿"});
  pin(ImAxis_Y2, {"-000.0%", "+00.00%"});
  if (x)
    pin(ImAxis_X1, {"00-00 00:00", "0000-00-00"});
}

// 一张图的根: x = 第 k 日 · kSlots + 槽 (日内 = 日轴各日, K 线 = 全史各日; 无成交的槽留空; 并根 = 组中点, 每根 g 槽, g ≥ kSlots = 几日一根)
struct PlotBars {
  bool intraday = false;
  std::vector<Candle> bars;
  std::vector<double> x;
  std::vector<double> cut;     // 缺口槽的 x (升序; Bars::hole): 不画根, 线在此断开, 并根时含缺口的组整组不画
  std::vector<bool> est;       // [bars] 估值根 (缺口的估价, Bars::guess; 只 intraday 带估值时收, 否则空)
  std::vector<misc::Ymd> days; // [k]
  double ref = 0;              // 涨跌幅轴基准 (末日前收); 0 = 无
  int g = 1;
  int call = -1; // 竞价的日 (Day::call) 的 k: 该日只一根竞价根 (空心, 无额); −1 = 无
  void push(const Candle &b, double at) {
    bars.push_back(b);
    x.push_back(at);
  }
  // 第 i 根是竞价根 (并根不跨日 ⇒ 并后照判)
  bool called(size_t i) const { return call >= 0 && static_cast<long>(std::floor((x[i] + 0.5) / kSlots)) == call; }
  // 第 i 根实体起点 = 上一根收 (根根首尾相接); 首根 = 前收 (无 → 开)
  double from(size_t i) const { return i ? bars[i - 1].close : bars[0].ref > 0 ? bars[0].ref
                                                                               : bars[0].open; }
};

// K 线底轴读数: 分钟根 "MM-DD HH:MM", 日根 "MM-DD", 月以上一根 "YYYY-MM"
int k_tick(double v, char *buf, int size, void *ud) {
  const PlotBars &s = *static_cast<const PlotBars *>(ud);
  const long k = static_cast<long>(std::floor((v + 0.5) / kSlots));
  if (k < 0 || k >= static_cast<long>(s.days.size()))
    return std::snprintf(buf, size, " ");
  const misc::Ymd d = s.days[static_cast<size_t>(k)];
  if (s.g < kSlots) {
    const int m = slot_label(std::clamp(static_cast<int>(std::lround(v) - k * kSlots), 0, kSlots - 1));
    return std::snprintf(buf, size, "%02d-%02d %02d:%02d", d / 100 % 100, d % 100, m / 60, m % 60);
  }
  if (s.g >= 20 * kSlots)
    return std::snprintf(buf, size, "%04d-%02d", d / 10000, d / 100 % 100);
  return std::snprintf(buf, size, "%02d-%02d", d / 100 % 100, d % 100);
}

int nearest(const PlotBars &s, double at) {
  const int n = static_cast<int>(s.x.size());
  int i = static_cast<int>(std::lower_bound(s.x.begin(), s.x.end(), at) - s.x.begin());
  if (i > 0 && (i == n || s.x[i] - at > at - s.x[i - 1]))
    --i;
  return i;
}

// 第 i 根的时刻: 分钟根 "MM-DD HH:MM" (槽 = 组末槽除 kSlots 的余), 日根 "YYYY-MM-DD" (几日一根 = 组首日)
void fmt_when(char *buf, int size, const PlotBars &s, size_t i) {
  const misc::Ymd d = s.bars[i].date;
  if (s.g < kSlots) {
    const int m = slot_label(static_cast<int>(s.x[i] + (s.g - 1) * 0.5) % kSlots);
    std::snprintf(buf, size, "%02d-%02d %02d:%02d", d / 100 % 100, d % 100, m / 60, m % 60);
  } else {
    std::snprintf(buf, size, "%s", misc::dash(d).c_str());
  }
}

void tooltip(const PlotBars &s, int i) {
  const Candle &b = s.bars[static_cast<size_t>(i)];
  char when[32], chg[48] = "";
  fmt_when(when, sizeof(when), s, static_cast<size_t>(i));
  if (b.ref > 0)
    std::snprintf(chg, sizeof(chg), "\n涨跌 %+.2f  %+.2f%%", b.close - b.ref, (b.close / b.ref - 1.0) * 100.0);
  if (s.called(static_cast<size_t>(i))) {
    ImGui::SetTooltip("%s\n竞价匹配价 %.2f%s", when, b.close, chg);
    return;
  }
  ImGui::SetTooltip("%s\n高 %.2f  低 %.2f\n收 %.2f%s\n额 %s", when, b.high, b.low, b.close, chg, money_text(b.amount).c_str());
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

// 复位键变 → 视野回档窗口 [lo, hi]
void reset(QuotesView &v, uint64_t key, double lo, double hi) {
  if (v.key == key)
    return;
  v.key = key;
  v.lo = lo, v.hi = hi, v.zoom.cancel();
}

// 价 (蜡烛 + 前收 / 现价线, K 线另叠均线; 右轴涨跌幅) 叠 额, x 联动; s = 视野 v 的根 (已并好). 双击 → 视野复位到档窗口 [win_lo, win_hi];
//   左键拖动 = 框选 x 段放大; wheel > 0 → 滚轮只缩放 x (至多 wheel 宽), 右端锚在 win_hi (最新一根); y 恒随视野内的根贴合 (日内以前收居中: 上下取两侧较大者对称).
//   视野的改动在下一帧生效 (本帧已设给 ImPlot).
// 档位按钮叠在价图左上角 (在图之后提交, 抢得到悬停). 画完光标停在按钮处, 调用方显式定位下一块
void plot_chart(const char *id, const PlotBars &s, double win_lo, double win_hi, QuotesView &v, const ImVec2 &size,
                const char *const ranges[], int nr, int &cur, double wheel) {
  const int n = static_cast<int>(s.bars.size());
  const int w0 = static_cast<int>(std::lower_bound(s.x.begin(), s.x.end(), v.lo) - s.x.begin());
  const int w1 = static_cast<int>(std::upper_bound(s.x.begin(), s.x.end(), v.hi) - s.x.begin());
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
        tick_x.push_back(h * 60 - 0.5), tick_s.emplace_back(kHours[h]);
    } else {
      for (int k = 0; k < nd; ++k) {
        char buf[8];
        std::snprintf(buf, sizeof(buf), "%02d-%02d", s.days[k] / 100 % 100, s.days[k] % 100);
        tick_x.push_back((k + 0.5) * kSlots - 0.5), tick_s.emplace_back(buf);
        if (k)
          seps.push_back(k * kSlots - 0.5);
      }
    }
    for (const std::string &t : tick_s)
      tick_p.push_back(t.c_str());
  }
  DayAxis day_ax{s.days, static_cast<double>(kSlots), -0.5, {}, k_tick, const_cast<PlotBars *>(&s)}; // K 线: 日界 = 首槽前半格
  const auto setup_x = [&](bool labels) {
    ImPlot::SetupAxis(ImAxis_X1, nullptr, labels ? ImPlotAxisFlags_None : ImPlotAxisFlags_NoTickLabels);
    ImPlot::SetupAxisLimits(ImAxis_X1, v.lo, v.hi, ImPlotCond_Always);
    if (s.intraday)
      ImPlot::SetupAxisTicks(ImAxis_X1, tick_x.data(), static_cast<int>(tick_x.size()), tick_p.data());
    else
      setup_day_axis(day_ax);
  };
  const auto visible = [&](const ImPlotRect &lim, int &a, int &b) {
    a = static_cast<int>(std::lower_bound(s.x.begin(), s.x.end(), lim.X.Min - s.g) - s.x.begin());
    b = static_cast<int>(std::upper_bound(s.x.begin(), s.x.end(), lim.X.Max + s.g) - s.x.begin());
  };
  // 每格: 收悬停 / 鼠标 x (价图坐标), 占住滚轮 (不滚外层窗口); 框选中两格同画选区.
  //   十字光标 (非框选时): 竖线吸附到最近一根, 鼠标在两格任一 (上帧) 即两格同画; 返回 = 本格画横线 (鼠标在本格)
  bool hov = false;
  double mx = 0;
  const auto input = [&](bool price) {
    const double clamped = std::clamp(ImPlot::GetPlotMousePos().x, v.lo, v.hi); // 框选端点不出图区
    if (price)
      mx = clamped;
    const bool here = ImPlot::IsPlotHovered();
    if (here) {
      hov = true;
      ImGui::SetKeyOwner(ImGuiKey_MouseWheelY, ImPlot::GetCurrentPlot()->ID);
    }
    if (v.zoom.on()) {
      v.zoom.draw(clamped);
      return false;
    }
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

  ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(2, 2)); // 贴边: 图区让给蜡烛
  ImPlot::PushStyleVar(ImPlotStyleVar_LabelPadding, ImVec2(2, 1));
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotBorderSize, 0.f);
  if (!ImPlot::BeginSubplots(id, 2, 1, size, ImPlotSubplotFlags_NoTitle | ImPlotSubplotFlags_NoMenus | ImPlotSubplotFlags_LinkCols, v.rows)) {
    ImPlot::PopStyleVar(3);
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
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
      ImPlot::TagY(pct(y), c, "%+.2f%%", pct(y));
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
    for (int k = 0; k < 3 && !s.intraday; ++k) {
      const int N = kMaN[k];
      double sum = 0;
      for (int i = 0; i < n; ++i) {
        sum += s.bars[static_cast<size_t>(i)].close;
        if (i >= N)
          sum -= s.bars[static_cast<size_t>(i - N)].close;
        ma[static_cast<size_t>(i)] = sum / N;
      }
      const int m = std::max(0, n - N + 1);
      ImPlot::SetNextLineStyle(kMaCol[k], 1.f);
      ImPlot::PlotLine(kMaName[k], s.x.data() + (n - m), ma.data() + (n - m), m, ImPlotItemFlags_NoFit);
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
    if (input(true)) { // 十字横线: 左标价 / 右标涨跌幅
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
    if (input(false)) { // 十字横线: 左标额
      const double y = ImPlot::GetPlotMousePos().y;
      cross_y(y);
      ImPlot::TagY(y, kCross, false);
    }
    if (!v.zoom.on() && (hov || v.cross) && n > 0) { // 十字竖线落在底轴的时刻
      const size_t i = static_cast<size_t>(nearest(s, ImPlot::GetPlotMousePos().x));
      char when[32];
      fmt_when(when, sizeof(when), s, i);
      ImPlot::TagX(s.x[i], kCross, "%s", when);
    }
    ImPlot::EndPlot();
  }
  ImPlot::EndSubplots();
  ImPlot::PopStyleVar(3);
  v.cross = hov;

  const ImGuiIO &io = ImGui::GetIO();
  if (hov && ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left))
    v.lo = win_lo, v.hi = win_hi, v.zoom.cancel();
  else if (hov && ImGui::IsMouseClicked(ImGuiMouseButton_Left))
    v.zoom.begin(mx);
  if (double lo, hi; v.zoom.end(mx, lo, hi) && hi - lo >= kMinSpan)
    v.lo = lo, v.hi = hi;
  if (wheel > 0 && hov && io.MouseWheel != 0) {
    const double w = std::clamp((v.hi - v.lo) * std::pow(kWheel, io.MouseWheel), kMinSpan, std::max(win_hi - win_lo, wheel));
    v.lo = win_hi - w, v.hi = win_hi;
  }
  if (corner.x >= 0) {
    ImGui::SetCursorScreenPos(ImVec2(corner.x + 4, corner.y + 4));
    button_bar(ranges, nr, cur);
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
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(3, 0));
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
//   g < kSlots → 各日的分钟根 (该日无分钟 → 空), 否则日根; 视野左侧多取 kMaN 末项根 (均线起得来), 再按 g 并根
void k_bars(std::span<const Candle> days, const Source &src, double lo, double hi, float px, PlotBars &s) {
  s = {};
  const int g = lod(hi - lo, px, true);
  const long nd = static_cast<long>(days.size());
  long k0 = std::clamp(static_cast<long>(std::floor((lo - static_cast<double>(kMaN[2]) * g) / kSlots)), 0L, nd);
  const long k1 = std::clamp(static_cast<long>(std::floor(hi / kSlots)) + 1, k0, nd);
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
    const Candle &d = days[static_cast<size_t>(k)];
    const double x0 = static_cast<double>(k) * kSlots;
    if (g >= kSlots) {
      s.push(d, x0 + (kSlots - 1) * 0.5);
      continue;
    }
    if (!src.bars(static_cast<size_t>(k), b))
      continue;
    for (int j = 0; j < kSlots; ++j)
      if (b.has[static_cast<size_t>(j)])
        s.push({b.cell[static_cast<size_t>(j)], d.date, d.ref}, x0 + j);
      else if (b.hole[static_cast<size_t>(j)])
        s.cut.push_back(x0 + j);
  }
  merge(s, g);
}

// 日内日轴 = 行情日及其前 n − 1 个交易日 (升序); 行情日未知 (首轮快照前) → 空
std::vector<misc::Ymd> day_axis(std::span<const misc::Ymd> trading, misc::Ymd date, int n) {
  if (!date)
    return {};
  const auto end = std::lower_bound(trading.begin(), trading.end(), date);
  std::vector<misc::Ymd> days(end - std::min<std::ptrdiff_t>(n - 1, end - trading.begin()), end);
  days.push_back(date);
  return days;
}

// 资金流计入槽 j: 有根, 且首根 (开盘集合竞价并入) / 末根 (收盘集合竞价) 只在 ends 时计
bool flow_slot(const Bars &b, size_t j, bool ends) { return b.has[j] && (ends || (j != 0 && j != static_cast<size_t>(kSlots) - 1)); }

// 资金流占比的分母: 日线末 kFlowRefDays 根 (新浪当日不算) 的日均成交额 [元]; 盘前已定, 开盘起即稳. 无日线 → 0
constexpr size_t kFlowRefDays = 5;
static_assert(kFlowRefDays <= kTailDays);
double flow_ref(const Source &src) {
  const std::span<const Candle> d = src.daily.last(std::min(src.daily.size(), kFlowRefDays));
  double s = 0;
  for (const Candle &c : d)
    s += c.amount;
  return d.empty() ? 0.0 : s / static_cast<double>(d.size());
}

// 日内的根 = 日轴各日的分钟 (源的日序列; 某日无源 → 留空; 缺口记进 cut, guess = 带估值的缺口改收作估值根), x = 第 k 日 · kSlots + 槽;
//   价前复权到末个有根日 (末日真价; Source::adj); 分钟根的前收 = 同日日根的 (同乘); 涨跌基准 = 末个有根日的前收
void intraday(const Source &src, std::span<const misc::Ymd> days, PlotBars &s, bool guess) {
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
      const double x = static_cast<double>(k * kSlots + j);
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
bool coverage(const PriceView &v, const Live *y, char *buf, size_t size) {
  assert(size >= 160);
  const misc::Ymd a = v.lib_last(), f = v.fund_last(), b = v.last();
  const auto at = [&] { return static_cast<size_t>(std::strlen(buf)); };
  std::snprintf(buf, size, "all.bar 至 %02d-%02d", a / 100 % 100, a % 100);
  if (f > a)
    std::snprintf(buf + at(), size - at(), " · bar1d / bar1m 补至 %02d-%02d", f / 100 % 100, f % 100);
  if (b > f)
    std::snprintf(buf + at(), size - at(), " · 新浪归档补至 %02d-%02d", b / 100 % 100, b % 100);
  if (!y || y->date <= b || v.joins(y->prev))
    return false;
  std::snprintf(buf + at(), size - at(), " · 历史落后, 未接当日 %02d-%02d", y->date / 100 % 100, y->date % 100);
  return true;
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

} // namespace

// 个股图的两级键控缓存: 外级 = 标的 + 其源的身份 + 日内日轴 → 内级 = K 线视野 / 图宽
struct StockKey {
  uint32_t id = Ref::kNone;
  SourceKey src;
  std::vector<misc::Ymd> days;
  bool operator==(const StockKey &) const = default;
};
struct KlineKey {
  double lo = 0, hi = 0;
  float px = 0;
  bool operator==(const KlineKey &) const = default;
};
struct StockData {
  Frame f; // 所读的帧 (src 所指随它活)
  Source src;
  PlotBars intra;              // 日内 (未并根)
  std::vector<Candle> days;    // K 线的日根 [k] (= 源的日序列)
  Stage<KlineKey, PlotBars> k; // K 线视野的根 (视野 / 图宽变才重建)
};
struct StockSeries : Stage<StockKey, StockData> {};

namespace {

// 两图: id = 标的的复位键高位, 档 / 日数拼进低位
void plot_intraday(const char *name, const PlotBars &intra, uint64_t id, ChartState &st, const ImVec2 &size) {
  const int nd = static_cast<int>(intra.days.size());
  const double hi = std::max(1, nd) * kSlots - 0.5;
  reset(st.iv, id | static_cast<uint64_t>(st.intraday) << 16 | static_cast<uint64_t>(nd), -0.5, hi);
  PlotBars s = intra;
  merge(s, lod(st.iv.hi - st.iv.lo, size.x, false));
  plot_chart(name, s, -0.5, hi, st.iv, size, kIntraName, kIntras, st.intraday, 0);
}
// K 线档窗口右端 = 最新一日; 不足一档的历史靠右, 左侧留空
void plot_k(const char *name, StockData &c, uint64_t id, ChartState &st, const ImVec2 &size) {
  const double end = static_cast<double>(c.days.size()) * kSlots, lo = end - kKSpan[st.kline] * kSlots - 0.5, hi = end - 0.5;
  reset(st.kv, id | static_cast<uint64_t>(st.kline) << 24 | static_cast<uint64_t>(c.days.size()), lo, hi);
  c.k.update({st.kv.lo, st.kv.hi, size.x}, [&](PlotBars &b) { k_bars(c.days, c.src, st.kv.lo, st.kv.hi, size.x, b); });
  plot_chart(name, c.k.val, lo, hi, st.kv, size, kKName, 4, st.kline, end + 1.0);
}

// 个股行情的图区: 上 日内 (右挂 1/3 宽五档; 上下 6 : 4) / 下 K 线.
//   显式定位 (档位按钮叠在图上, 画完光标不在流式位置)
void charts(const char *name, StockData &c, uint64_t id, ChartState &st, const sina::Quote *book, misc::Ymd date) {
  ImGui::PushID(name);
  const float gap = 4.f;
  const ImVec2 p0 = ImGui::GetCursorScreenPos(), avail = ImGui::GetContentRegionAvail();
  const float bw = std::floor((avail.x - gap) / 3.f), iw = avail.x - bw - gap;
  const float top_h = std::floor((avail.y - gap) * 0.6f);
  plot_intraday("##ichart", c.intra, id, st, ImVec2(iw, top_h));
  ImGui::SetCursorScreenPos(ImVec2(p0.x + iw + gap, p0.y));
  ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(0, 0));
  ImGui::BeginChild("##book", ImVec2(bw, top_h), false);
  render_book(book, date);
  ImGui::EndChild();
  ImGui::PopStyleVar();
  ImGui::SetCursorScreenPos(ImVec2(p0.x, p0.y + top_h + gap));
  plot_k("##kchart", c, id, st, ImVec2(avail.x, avail.y - top_h - gap));
  ImGui::PopID();
}

// 篮子日内叠加的一条 (线): x = 日轴第 k 日 · kSlots + 槽, y = 收对本条在日轴内首日前收 (base) 的涨跌幅 [%] (各条同一零点, 跨日接续);
//   缺口处一点 y = NaN, 线断开; est = 估值点 (缺口的估价, 与 x 逐点; 空 = 无), 挨着估值点的段淡色画. cross = 带现价十字 (只一条时): chg = 当日涨跌幅 [%] (定色), now = 末个有根的槽 x;
//   dots = 线上的成交点 (m 指进 OverlayPick::trades, 缓存键里的 picks 保活);
//   acct = 账户线的读数 (与 x / y 逐点对应, 窗 = 日轴; 非账户空)
struct Overlay {
  size_t pick = 0; // picks 下标
  std::string name;
  ImVec4 col;
  std::vector<double> x, y;
  std::vector<bool> est;
  bool cross = false;
  double chg = 0;
  double now = 0;
  std::vector<TradeDot> dots;
  std::vector<EquityPt> acct;
  std::vector<double> open; // [日轴] 当日开盘处的值 (涨跌幅 = 开盘价, 资金流 = 前一日末累计; NaN = 该日无根): 走势格按日分红绿的基准
  std::vector<bool> flat;   // 24h 补的休市持平点 (与 x 逐点; 该点前一段 = 本标的未开市; hold_line 补, 非 24h 空)
};
constexpr float kDotMin = 2.5f, kDotMax = 4.5f; // 成交点三角的半边长 [px]: 买卖总额 0 → 图内最大 (按平方根)
constexpr float kEstA = 0.35f;                  // 叠加图估值段的 alpha (乘线色)

// 叠加图 0 轴上的净流入柱: 标的在日轴各日的每分钟净流入 (Bars::net, 分钟涨跌法) [元], x 同叠加图;
//   历史日 = 历史分钟根, 当日 = 快照合成的根 (此刻所在根随快照动, 走完即与分钟 K 同值).
//   柱高按像素, 不进 y 贴合: top (首 / 末根集合竞价之外的最大幅度) ↔ 图高 × kNetH, 首末根截在 kNetCap 倍; 半透明, 压在线下
constexpr float kNetH = 0.2f, kNetCap = 1.5f, kNetAlpha = 0.3f;
struct NetBars {
  std::string name;
  std::vector<double> x, v;
  double top = 0;
};
NetBars net_bars(const Source &src, std::string name, std::span<const misc::Ymd> days) {
  NetBars n{std::move(name), {}, {}, 0};
  src.each_day(days, [&](size_t k, size_t, const Bars &b) {
    for (size_t j = 0; j < static_cast<size_t>(kSlots); ++j)
      if (b.has[j]) {
        n.x.push_back(static_cast<double>(k * kSlots + j)), n.v.push_back(b.net[j]);
        if (j != 0 && j != static_cast<size_t>(kSlots) - 1)
          n.top = std::max(n.top, std::abs(b.net[j]));
      }
  });
  return n;
}
constexpr const char *kClockName[kClocks] = {"A股", "美股", "24h"};
// ---- 24h 轴的时段 (见 PlotSessions24): 两市场各一张表, 时刻按市场本地钟 (A 股 = 北京时间, 美股 = 美东时间); 表外 = 休市 ----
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
    {kMktUS, 16 * 60, 17 * 60, "盘后", kExtended, false},
    {kMktUS, 17 * 60, 18 * 60, "期货日休", kBreak, true}, // CME Globex 每日 17:00–18:00 (美东) 停盘: 美期无根
    {kMktUS, 18 * 60, 20 * 60, "盘后", kExtended, false},
};
constexpr uint32_t kShadeA = 40; // 竖条底色的 alpha (色同横条)
constexpr const char *kMktName[kMkts] = {"A股", "美股"};
constexpr Tz kMktTz[kMkts] = {Tz::Beijing, Tz::NewYork}; // [SessionMkt] 时段表的本地钟
// 墙钟 [w0, w1] 碰到的各段: f(段, 墙钟绝对分 a, b, 本地钟 → 北京时间的偏移 sh [分])
template <class F>
void each_span24(double w0, double w1, F &&f) { // 24h: 一周 7 天两市场都当开市
  const auto day = [](double w) { return misc::from_days(std::chrono::sys_days(std::chrono::days(static_cast<long>(std::floor(w / kMinutes))))); };
  for (misc::Ymd d = misc::add_days(day(w0), -1); d <= day(w1); d = misc::add_days(d, 1))
    for (const WallSpan &s : kWallSpans) {
      const int sh = tz_shift(kMktTz[s.m], d);
      const double a = wall_abs(d, s.a + sh), b = wall_abs(d, s.b + sh);
      if (b > w0 && a < w1)
        f(s, a, b, sh);
    }
}
// 时段横条 (日内栏下方; 同 OrderFlow 的事件横条): 两市场各一条, 自 p0 起宽 w 一条高 lane_h, 横轴 = 墙钟 [w0, w1] 线性 (同上方 24h 图);
//   暗底 = 休市, 各段按段色涂满 (无边框), 放得下的段名写在段内, 市场名压在左端; 悬停一段 → 提示市场 · 段名 · 北京时间 (美股另列美东时间)
//   横轴 = 上方图的 [x0, x1] (A 股钟) 经 ck 的显示轴线性铺满 (非交易时段与图一起折叠)
float lane_h() { return std::floor(ImGui::GetFontSize() * kTagScale) + 2.f; }
void session_lanes(const Clock24 &ck, double x0, double x1, ImVec2 p0, float w, const std::array<bool, kMkts> &on) {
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
  const auto hm = [](double t) {
    const int m = static_cast<int>(std::lround(std::fmod(t, kMinutes)));
    char b[8];
    std::snprintf(b, sizeof(b), "%02d:%02d", m / 60 % 24, m % 60);
    return std::string(b);
  };
  for (int m = 0, row = 0; m < kMkts; ++m) {
    if (!on[static_cast<size_t>(m)])
      continue;
    const float y0 = p0.y + static_cast<float>(row++) * h, y1 = y0 + h - 1.f;
    dl->PushClipRect(ImVec2(p0.x, y0), ImVec2(p0.x + w, y1), true);
    dl->AddRectFilled(ImVec2(p0.x, y0), ImVec2(p0.x + w, y1), IM_COL32(0, 0, 0, 90));
    std::string tip = std::string(kMktName[m]) + " · 休市";
    each_span24(w0, w1, [&](const WallSpan &s, double a, double b, int sh) {
      if (s.m != m)
        return;
      const float xa = px(a), xb = std::max(px(b), xa + 1.f);
      dl->AddRectFilled(ImVec2(xa, y0), ImVec2(xb, y1), s.lane);
      if (const ImVec2 ts = font->CalcTextSizeA(fs, FLT_MAX, 0.f, s.name); ts.x + 4.f <= xb - xa)
        dl->AddText(font, fs, ImVec2(0.5f * (xa + xb - ts.x), y0), IM_COL32(255, 255, 255, 200), s.name);
      if (hov && mouse.y >= y0 && mouse.y < y1 && mw >= a && mw < b) {
        tip = std::string(kMktName[m]) + " · " + s.name + "  " + hm(a) + "–" + hm(b);
        if (sh)
          tip += " (美东 " + hm(a - sh) + "–" + hm(b - sh) + ")";
      }
    });
    const ImVec2 ns = font->CalcTextSizeA(fs, FLT_MAX, 0.f, kMktName[m]);
    dl->AddRectFilled(ImVec2(p0.x, y0), ImVec2(p0.x + ns.x + 6.f, y1), IM_COL32(20, 20, 24, 220));
    dl->AddText(font, fs, ImVec2(p0.x + 3.f, y0), ImGui::GetColorU32(ImGuiCol_Text), kMktName[m]);
    dl->PopClipRect();
    if (hov && mouse.y >= y0 && mouse.y < y1)
      ImGui::SetTooltip("%s", tip.c_str());
  }
}
// 叠加图横轴的读数: x → (日, 时刻 hh · 60 + mm); 24h (ck) = 墙钟, 否则 = 日轴第 k 日的槽标号
std::pair<misc::Ymd, int> when_of(double x, const std::vector<misc::Ymd> &days, const Clock24 *ck) {
  if (ck) {
    const double w = std::round(ck->wall(x)), d = std::floor(w / kMinutes);
    return {misc::from_days(std::chrono::sys_days(std::chrono::days(static_cast<long>(d)))), static_cast<int>(w - d * kMinutes)};
  }
  const int s = std::max(0, static_cast<int>(std::lround(x))), k = s / kSlots;
  return {static_cast<size_t>(k) < days.size() ? days[static_cast<size_t>(k)] : 0, slot_label(s % kSlots)};
}

// 叠加图: x 视野 = 档窗口 (不缩放), y 贴合全部线, 0 轴居中 (上下取两侧较大者对称); 刻度区全空 (图框不变), 不画图例:
//   x 只留网格; y 网格约每 kGridPx 一格 (步长 1 / 2 / 2.5 / 5 × 10^e, 0 恰在格上), 每格 y 值 (带单位 unit) 以小字内标在右壁 (格线上方, 顶格放不下 → 下方);
//   线名 (线色小字) 贴各线末点右侧, 不越过刻度字列, 按 y 排开不重叠; 挨着估值点 (Overlay::est) 的段同色淡画 (kEstA), 提示里该点标 "估".
//   带 cross 的线另画现价十字: 过末点的横 / 竖虚线 (当日涨跌色), 右壁标末点涨跌幅 (同 y 口径), 底壁标时刻 (色底黑字).
//   十字光标: 竖线吸附到分钟, 横线随鼠标; 提示 = 时刻 + 光标处 y + 该处各条读数 (高 → 低).
//   悬停联动 (HoverSync): hot = 白粗线画在最上的条 (pick; −1 = 无), near = 图上悬停的条 (pick; −1 = 无).
//   net = 0 轴上的净流入柱 (nullptr = 不画): 左下角小字 "净流入 · 名" + 末根读数, 提示另列光标处的净流入.
//   各线的成交点 (Overlay::dots): 小三角, 净买红 ▲ / 净卖绿 ▼, 大小随买卖总额; 鼠标近一点 (kNearPx 内) → 提示另列该分钟各只的买 / 卖额与股数. 画完返回图区左上角
//   ck = 24h 横轴变换 (nullptr = A 股钟): 竖网格改每 6 小时一条, x 右端接到各线末点 (收盘后的外盘), 读数 / 吸附按墙钟分;
//     竖条底色标出开着的市场 (shade) 的竞价 / 午休 / 美股时段 (PlotSessions24); 图下方另留两市场的时段横条 (session_lanes)
ImVec2 plot_overlay(const std::vector<Overlay> &ls, const std::vector<misc::Ymd> &days, const Clock24 *ck, bool slots, const std::array<bool, kMkts> &shade,
                    const std::array<bool, kMkts> &lane,
                    const ImVec2 &size, const char *unit, int hot, int &near, const NetBars *net = nullptr) {
  near = -1;
  const float rows = static_cast<float>(std::ranges::count(lane, true));
  const float lanes = ck && rows > 0 ? rows * lane_h() + ImGui::GetStyle().ItemSpacing.y : 0.f; // 图下方时段横条 (连同与图的间距) 的高
  const int nd = std::max(1, static_cast<int>(days.size()));
  const double xhi = nd * kSlots - 0.5; // 日轴各日等宽 (24h = 各 24h 天, 见 Clock24 显示轴), 不随此刻滚动
  const Overlay *one = nullptr;         // 带现价十字的线
  double lo = 0, hi = 0;
  for (const Overlay &l : ls) {
    if (l.cross)
      one = &l;
    for (const double y : l.y)
      lo = std::min(lo, y), hi = std::max(hi, y);
  }
  hi = std::max(hi, -lo), lo = -hi;
  const double pad = std::max(hi - lo, 0.2) * 0.04, ylo = lo - pad, yhi = hi + pad;
  const double raw = (yhi - ylo) / std::max(2.0, std::floor(static_cast<double>(size.y / kGridPx))), e = std::floor(std::log10(raw)), m = raw / std::pow(10.0, e);
  const double nice = m <= 1 ? 1 : m <= 2 ? 2
                               : m <= 2.5 ? 2.5
                               : m <= 5   ? 5
                                          : 10,
               step = nice * std::pow(10.0, e);
  const int prec = std::max(0, static_cast<int>(-std::floor(std::log10(step) + 1e-9)) + (nice == 2.5 ? 1 : 0));
  std::vector<double> yt;
  for (double k = std::ceil(ylo / step); k * step <= yhi; ++k)
    yt.push_back(k * step);
  std::vector<double> grid, seps;
  for (int k = 0; k < nd; ++k) {
    if (slots)
      for (int h = 0; h <= 4; ++h)
        grid.push_back(k * kSlots + h * 60 - 0.5);
    if (k)
      seps.push_back(k * kSlots - 0.5);
  }
  if (ck && !slots) // 墙钟每 6 小时 (A 股横轴照槽: 每小时一条)
    for (double w = std::ceil(ck->wall(-0.5) / 360) * 360; w <= ck->wall(xhi); w += 360)
      grid.push_back(ck->axis(w));
  ImVec2 corner(-1, -1);
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(1, 1));
  ImPlot::PushStyleVar(ImPlotStyleVar_LabelPadding, ImVec2(0, 0));
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotBorderSize, 0.f);
  ImVec2 pp, ps; // 图区 (时段横条与它同宽同横轴)
  if (ImPlot::BeginPlot("##overlay", ImVec2(size.x, size.y - lanes), ImPlotFlags_NoMenus | ImPlotFlags_NoBoxSelect | ImPlotFlags_NoLegend | ImPlotFlags_NoMouseText)) {
    ImPlot::SetupAxis(ImAxis_X1, nullptr, ImPlotAxisFlags_NoTickLabels | ImPlotAxisFlags_NoTickMarks);
    ImPlot::SetupAxisLimits(ImAxis_X1, -0.5, xhi, ImPlotCond_Always);
    if (ck)
      ImPlot::SetupAxisScale(ImAxis_X1, Clock24::fwd, Clock24::inv, const_cast<Clock24 *>(ck));
    ImPlot::SetupAxisTicks(ImAxis_X1, grid.data(), static_cast<int>(grid.size()));
    ImPlot::SetupAxis(ImAxis_Y1, nullptr, ImPlotAxisFlags_NoTickLabels | ImPlotAxisFlags_NoTickMarks);
    ImPlot::SetupAxisLimits(ImAxis_Y1, ylo, yhi, ImPlotCond_Always);
    ImPlot::SetupAxisTicks(ImAxis_Y1, yt.data(), static_cast<int>(yt.size()));
    ImPlot::SetupFinish();
    corner = pp = ImPlot::GetPlotPos();
    ps = ImPlot::GetPlotSize();
    if (ck)
      PlotSessions24(*ck, shade);
    if (!seps.empty()) {
      ImPlot::SetNextLineStyle(kRule, 1.f);
      ImPlot::PlotInfLines("##sep", seps.data(), static_cast<int>(seps.size()));
    }
    const double zero = 0;
    ImPlot::SetNextLineStyle(kRule, 1.f);
    ImPlot::PlotInfLines("##ref", &zero, 1, ImPlotInfLinesFlags_Horizontal);
    if (net && net->top > 0 && ImPlot::BeginItem("##net", ImPlotItemFlags_NoLegend)) {
      ImDrawList *dl = ImPlot::GetPlotDrawList();
      const float h = ImPlot::GetPlotSize().y * kNetH, y0 = ImPlot::PlotToPixels(0.0, 0.0).y;
      // 柱宽恒按墙钟一分钟定 (24h 下槽之间夹着午休 / 隔夜, 按 A 股钟 ± 半格会把整段休市涂上): 柱 = 该分钟所在时刻 ± kBody 分
      const auto edge = [&](double x, double d) { return ImPlot::PlotToPixels(ck ? ck->axis(ck->wall(x) + d) : x + d, 0.0).x; };
      for (size_t i = 0; i < net->x.size(); ++i) {
        const float d = std::clamp(static_cast<float>(net->v[i] / net->top) * h, -h * kNetCap, h * kNetCap);
        const float x0 = edge(net->x[i], -kBody), x1 = std::max(edge(net->x[i], kBody), x0 + 1.f);
        const ImVec4 c = net->v[i] >= 0 ? kUp : kDn;
        dl->AddRectFilled(ImVec2(x0, std::min(y0, y0 - d)), ImVec2(x1, std::max(y0, y0 - d)), ImGui::ColorConvertFloat4ToU32(ImVec4(c.x, c.y, c.z, kNetAlpha)));
      }
      ImPlot::EndItem();
    }
    for (size_t i = 0; i < ls.size(); ++i) {
      const Overlay &l = ls[i];
      const size_t n = l.x.size();
      ImGui::PushID(static_cast<int>(i));
      std::vector<double> real; // 有估值点时: 估值点 NaN (实线只连两个真点); 挨着估值点的段先淡色画
      if (std::ranges::find(l.est, true) != l.est.end()) {
        std::vector<double> est(n, kNaN);
        real = l.y;
        for (size_t j = 0; j < n; ++j)
          if (l.est[j]) {
            real[j] = kNaN;
            for (size_t t = j ? j - 1 : 0; t <= std::min(j + 1, n - 1); ++t)
              est[t] = l.y[t];
          }
        ImPlot::SetNextLineStyle(ImVec4(l.col.x, l.col.y, l.col.z, l.col.w * kEstA), 1.5f);
        ImPlot::PlotLine("##e", l.x.data(), est.data(), static_cast<int>(n));
      }
      std::span<const double> lx = l.x, ly = real.empty() ? std::span<const double>(l.y) : std::span<const double>(real);
      std::vector<double> cx, cy, gx, gy; // 24h 有未开市段: 实线在其前断开 (插 NaN), 未开市段另灰色画
      if (std::ranges::find(l.flat, true) != l.flat.end()) {
        for (size_t j = 0; j < n; ++j) {
          if (l.flat[j]) {
            cx.push_back(l.x[j]), cy.push_back(kNaN);
            gx.insert(gx.end(), {l.x[j - 1], l.x[j], l.x[j]}), gy.insert(gy.end(), {l.y[j - 1], l.y[j], kNaN});
          }
          cx.push_back(l.x[j]), cy.push_back(ly[j]);
        }
        ImPlot::SetNextLineStyle(kShut, 1.5f);
        ImPlot::PlotLine("##g", gx.data(), gy.data(), static_cast<int>(gx.size()));
        lx = cx, ly = cy;
      }
      ImPlot::SetNextLineStyle(l.col, 1.5f);
      if (n == 1) // 只一点 (竞价根 / 首根) 连不成线: 画点
        ImPlot::SetNextMarkerStyle(ImPlotMarker_Circle, 3.f, l.col, IMPLOT_AUTO, l.col);
      ImPlot::PlotLine("##l", lx.data(), ly.data(), static_cast<int>(lx.size()));
      ImGui::PopID();
    }
    const int k = near_line(ls.size(), [&](size_t i, double x) {
      const Overlay &l = ls[i];
      return line_at(l.x.size(), x, [&](size_t j) { return ImPlotPoint(l.x[j], l.y[j]); });
    });
    if (k >= 0)
      near = static_cast<int>(ls[static_cast<size_t>(k)].pick);
    for (const Overlay &l : ls)
      if (static_cast<int>(l.pick) == hot) {
        ImPlot::SetNextLineStyle(kHotCol, kHotW);
        ImPlot::PlotLine("##hot", l.x.data(), l.y.data(), static_cast<int>(l.x.size()));
      }
    std::vector<TradeDot> dots;
    for (const Overlay &l : ls)
      dots.insert(dots.end(), l.dots.begin(), l.dots.end());
    const TradeDot *dot = PlotTradeDots(dots, false); // 鼠标近的成交点
    {                                                 // 内标小字 (压在线上方): 横网格涨跌幅贴右内壁; 现价十字; 线名贴线尾, 右缘不过刻度字列
      ImDrawList *dl = ImPlot::GetPlotDrawList();
      ImFont *font = ImGui::GetFont();
      const ImVec2 pos = ImPlot::GetPlotPos(), psz = ImPlot::GetPlotSize();
      const float fs = ImGui::GetFontSize() * kTagScale, top = pos.y, right = pos.x + psz.x - 2.f;
      const ImU32 col = ImGui::ColorConvertFloat4ToU32(kGridTag);
      float tw = 0;
      for (const double v : yt) {
        char buf[16];
        if (v == 0)
          std::snprintf(buf, sizeof(buf), "0%s", unit);
        else
          std::snprintf(buf, sizeof(buf), "%+.*f%s", prec, v, unit);
        const ImVec2 sz = font->CalcTextSizeA(fs, FLT_MAX, 0.f, buf);
        const float y = ImPlot::PlotToPixels(0.0, v).y;
        dl->AddText(font, fs, ImVec2(right - sz.x, y - sz.y >= top ? y - sz.y : y), col, buf);
        tw = std::max(tw, sz.x);
      }
      if (one) {
        char y[24], x[24];
        std::snprintf(y, sizeof(y), "%+.2f%%", one->y.back());
        const auto [dd, mn] = when_of(one->now, days, ck);
        if ((nd > 1 || ck) && dd)
          std::snprintf(x, sizeof(x), "%02d-%02d %02d:%02d", dd / 100 % 100, dd % 100, mn / 60, mn % 60);
        else
          std::snprintf(x, sizeof(x), "%02d:%02d", mn / 60, mn % 60);
        const NowCross c{ImPlot::PlotToPixels(one->x.back(), one->y.back()), ImGui::ColorConvertFloat4ToU32(tint(one->chg, 0)), y, x};
        draw_now_cross(c, kTagScale, right);
        tw = std::max(tw, now_cross_width(c, kTagScale));
      }
      std::vector<EndTag> tags;
      for (const Overlay &l : ls)
        if (!l.x.empty())
          tags.push_back({ImPlot::PlotToPixels(l.x.back(), l.y.back()), ImGui::ColorConvertFloat4ToU32(l.col), l.name});
      draw_end_tags(tags, kTagScale, right - tw - 6.f);
      if (net) {
        const std::string head = "净流入 · " + net->name;
        const ImVec2 hs = font->CalcTextSizeA(fs, FLT_MAX, 0.f, head.c_str());
        const ImVec2 at(pos.x + 4.f, pos.y + psz.y - hs.y - 2.f);
        dl->AddText(font, fs, at, col, head.c_str());
        if (!net->v.empty())
          dl->AddText(font, fs, ImVec2(at.x + hs.x + 6.f, at.y), ImGui::ColorConvertFloat4ToU32(tint(net->v.back(), 0)), money_text(net->v.back(), true).c_str());
      }
    }
    if (ImPlot::IsPlotHovered()) {
      const ImPlotPoint m = ImPlot::GetPlotMousePos();
      // 竖线吸附到分钟: A 股钟 = 最近的槽, 24h = 最近的墙钟分; 各条读数 = 该处及之前的末点 (24h 须在同一分内)
      const double x = ck ? ck->axis(std::round(ck->wall(m.x))) : std::clamp(std::round(m.x), 0.0, nd * kSlots - 1.0);
      ImPlot::SetNextLineStyle(kCrossLine, 1.f);
      ImPlot::PlotInfLines("##cx", &x, 1);
      ImPlot::SetNextLineStyle(kCrossLine, 1.f);
      ImPlot::PlotInfLines("##cy", &m.y, 1, ImPlotInfLinesFlags_Horizontal);
      const auto [dd, mn] = when_of(x, days, ck);
      std::vector<std::pair<size_t, const Overlay *>> at;
      for (const Overlay &l : ls) {
        const auto it = std::upper_bound(l.x.begin(), l.x.end(), x + 1e-9);
        if (it == l.x.begin())
          continue;
        const size_t j = static_cast<size_t>(it - l.x.begin()) - 1;
        if ((ck ? ck->wall(x) - ck->wall(l.x[j]) < 1.0 : l.x[j] == x) && std::isfinite(l.y[j]))
          at.emplace_back(j, &l);
      }
      std::sort(at.begin(), at.end(), [](const auto &a, const auto &b) { return a.second->y[a.first] > b.second->y[b.first]; });
      ImGui::BeginTooltip();
      if (dd)
        ImGui::Text("%02d-%02d %02d:%02d", dd / 100 % 100, dd % 100, mn / 60, mn % 60);
      ImGui::TextDisabled("光标 %+.2f%s", m.y, unit);
      for (const auto &[j, l] : at) {
        const double y = l->y[j];
        ImGui::TextColored(l->col, "%s", l->name.c_str());
        ImGui::SameLine();
        ImGui::TextColored(tint(y, 0), "%+.2f%s", y, unit);
        if (!l->est.empty() && l->est[j]) {
          ImGui::SameLine();
          ImGui::TextDisabled("估 (缺口待补)");
        }
        if (!l->acct.empty()) {
          ImGui::Indent();
          EquityTip(l->acct[j]);
          ImGui::Unindent();
        }
      }
      if (net) { // 光标所在分钟的净流入
        const auto it = std::lower_bound(net->x.begin(), net->x.end(), x);
        if (it != net->x.end() && *it == x) {
          const double v = net->v[static_cast<size_t>(it - net->x.begin())];
          ImGui::TextColored(tint(v, 0), "净流入 · %s %s", net->name.c_str(), money_text(v, true).c_str());
        }
      }
      if (dot) {
        ImGui::Separator();
        TradeTip(*dot->m);
      }
      ImGui::EndTooltip();
    }
    ImPlot::EndPlot();
  }
  ImPlot::PopStyleVar(3);
  if (lanes > 0 && corner.x >= 0) {
    session_lanes(*ck, -0.5, xhi, ImVec2(pp.x, ImGui::GetCursorScreenPos().y), ps.x, lane);
    ImGui::Dummy(ImVec2(size.x, rows * lane_h()));
  }
  return corner;
}

// 篮子图的前置: 价格库用不了 / 未发布 → 画状态, false
bool basket_ready(const QuoteHub &mk) {
  if (mk.now().view)
    return true;
  ImGui::TextWrapped("%s", mk.wait({}).c_str());
  return false;
}

// ---- 状态行 (个股图 / 叠加图同一条): 所画标的当日各路 (新浪 ⇄ 外盘) 各一格 + 历史一路 (价格库) 一格, 同一画法:
//      格 = 字 (当日一路 = 路名 + 末轮快照时刻, 停滞 = 红字; 价格库 = 在做), 在取数 → 字底按进度涂 (有缺 = 警示色); 悬停 = 各取数口的明细;
//      各格宽不随状态变 (时刻在前, 只在忙时出现的价格库在末) ----
struct Chip {
  TaskStatus::Kind kind; // 字色
  std::string text, tip;
  float frac = -1.f;                              // 字底的进度 (< 0 = 不涂)
  TaskStatus::Kind fill = TaskStatus::Kind::Busy; // 字底色
};
// 当日一路的说明 [Route]: 名 / 停滞时 / 取数口的说明.
//   新浪: 缺 = 快照没盯住的分钟 (启动 / 断网 / 停机重启), 有无成交未知: 日内栏按估值淡色画 (个股段中线性 / 段尾持平, 篮子按成员估价), 立即补取, 补到即换真根;
//     停滞时其余批照常, 取到即按断档把这段分钟补回. 待定稿 = 已有图, 等那根分钟 K 不再变后再取一次补成精确.
//   外盘: 1 分钟 K 每分钟一轮 (约 17 小时), 5 ~ 60 分钟 K 每小时一轮, 日 K 每日一轮; 各级全落盘, 分钟按最细的那级插值.
//     停滞恢复后接着记快照, 其间的分钟由下一轮 1 分钟 K 补回; 缺 = 末次没取到的品种
struct RouteDef {
  const char *name, *unit, *stall, *fill;
};
constexpr RouteDef kRouteDefs[kRoutes] = {
    {"新浪", "只", "恢复后自动补回这段分钟", "缺 = 快照没盯住的分钟 (日内栏按估值淡色画, 补到即换真根)"},
    {"外盘", "品种", "恢复后由下一轮 1 分钟 K 补回", "缺 = 末次没取到的品种 (其间的分钟按较粗的级插值)"},
};
std::string sfmt(const char *f, auto... a) {
  char b[512];
  std::snprintf(b, sizeof(b), f, a...);
  return b;
}
std::string hms(int sec) { return sfmt("%02d:%02d:%02d", sec / 3600, sec / 60 % 60, sec % 60); }
// 当日一路 r 的一格
Chip feed_chip(Route r, const FeedStatus &s) {
  const RouteDef &d = kRouteDefs[r];
  const long age = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - s.oldest).count();
  const bool stalled = s.date && age > s.stall;
  Chip c{stalled ? TaskStatus::Kind::Error : TaskStatus::Kind::Muted,
         stalled ? sfmt("%s停滞 %lds", d.name, age) : s.date ? sfmt("%s %s", d.name, hms(s.sec).c_str())
                                                             : sfmt("%s 等待首轮快照…", d.name),
         stalled ? sfmt("%s: 快照已 %ld 秒没取到 (终端有失败日志); %s", d.name, age, d.stall) : s.date ? sfmt("%s: 末轮快照 %s", d.name, hms(s.sec).c_str())
                                                                                                       : ""};
  size_t pending = 0, done = 0, lack = 0;
  for (const FeedPart &p : s.parts) {
    pending += p.pending, done += p.done, lack += p.lack;
    std::string line = sfmt("\n• %s: ", p.name);
    line += p.pending ? sfmt("在取 %zu · 已取 %zu", p.pending, p.done) : p.last ? sfmt("末轮 %s 取完", hms(misc::local_at(p.last).sec).c_str())
                                                                                : std::string("未取");
    if (p.lack)
      line += sfmt(" · 缺 %zu %s", p.lack, d.unit);
    c.tip += line;
  }
  if (s.gaps > s.holes)
    c.tip += sfmt("\n• 待定稿 %zu %s (等分钟 K 不再变后再取一次)", s.gaps - s.holes, d.unit);
  if (s.net_ms > 0)
    c.tip += sfmt("\n• 一请求: 网络 %.0f ms + 等锁 %.0f ms, %d 路并发", s.net_ms, s.lock_ms, s.lanes);
  if (lack)
    c.tip += sfmt("\n• %s", d.fill);
  if (pending)
    c.frac = static_cast<float>(done) / static_cast<float>(done + pending), c.fill = lack ? TaskStatus::Kind::Warn : TaskStatus::Kind::Busy;
  return c;
}
// 历史一路的一格: 价格库用不了 → 警示; 未发布 / 在做 → 在做 (有计数 = 字底进度); 闲 → 无格
std::optional<Chip> lib_chip(const Frame &f) {
  if (!f.lack.empty())
    return Chip{TaskStatus::Kind::Warn, "价格库用不了", f.lack + " (建好即自动接上)"};
  if (f.lib.idle && f.view)
    return std::nullopt;
  return Chip{TaskStatus::Kind::Muted, f.lib.idle ? "价格库待发布…" : f.lib.text(), "价格库在合成历史, 做完自动换上",
              f.lib.total ? static_cast<float>(f.lib.done) / static_cast<float>(f.lib.total) : -1.f};
}
// 一格: 字 (字底按进度涂, 圆角同按钮), 悬停看 tip
void draw_chip(const Chip &c) {
  const ImVec2 p = ImGui::GetCursorScreenPos(), sz = ImGui::CalcTextSize(c.text.c_str());
  if (c.frac >= 0) {
    const ImVec4 k = StatusColor(c.fill);
    const float pad = 2.f;
    ImDrawList *dl = ImGui::GetWindowDrawList();
    dl->AddRectFilled(ImVec2(p.x - pad, p.y), ImVec2(p.x + sz.x + pad, p.y + sz.y), ImGui::GetColorU32(ImVec4(k.x, k.y, k.z, 0.12f)), 2.f);
    dl->AddRectFilled(ImVec2(p.x - pad, p.y), ImVec2(p.x - pad + (sz.x + 2 * pad) * std::clamp(c.frac, 0.f, 1.f), p.y + sz.y), ImGui::GetColorU32(ImVec4(k.x, k.y, k.z, 0.40f)), 2.f);
  }
  ImGui::TextColored(StatusColor(c.kind), "%s", c.text.c_str());
  if (!c.tip.empty() && ImGui::IsItemHovered())
    tip("%s", c.tip.c_str());
}
// 状态行: refs 各条当日所在的路 (各路一次, 按路序) + 价格库; after = 接在上一项行尾
void status_line(const Frame &f, std::span<const Ref> refs, bool after) {
  std::vector<Chip> cs;
  for (int r = 0; r < kRoutes; ++r)
    if (std::ranges::any_of(refs, [&](const Ref &x) { return kRouteOf[x.side] == r; }))
      cs.push_back(feed_chip(static_cast<Route>(r), f.feed[r]));
  if (std::optional<Chip> c = lib_chip(f))
    cs.push_back(std::move(*c));
  for (size_t i = 0; i < cs.size(); ++i) {
    if (after || i > 0)
      ImGui::SameLine(0, 10);
    draw_chip(cs[i]);
  }
}

// 叠加图左上角 (corner; < 0 = 图没起来): bars() 画档位条, 行尾状态行 (refs 各条); hint 非空 → 下一行提示
template <class Tools>
void overlay_tools(const ImVec2 &corner, const char *hint, const Frame &f, std::span<const Ref> refs, const Tools &bars) {
  if (corner.x < 0)
    return;
  ImGui::SetCursorScreenPos(ImVec2(corner.x + 4, corner.y + 4));
  bars();
  status_line(f, refs, true);
  if (hint) {
    ImGui::SetCursorScreenPos(ImVec2(corner.x + 4, corner.y + 4 + ImGui::GetFrameHeightWithSpacing()));
    ImGui::TextDisabled("%s", hint);
  }
}

// ---- 叠加图两种 (OverlayKind): 同一条路 RenderOverlay, 差异只在 kOverlayDefs ----
// 一张叠加图的公共输入: 本帧 (价格库已发布; 账户前复权净资产与回撤 / 外盘 24h 原始根) / 日轴 (各条按日落位, 某条缺的日留空; 当日未接上 → 当日空) / 只一条
struct OverlayCtx {
  const OverlayState &st;
  const Frame &f;
  std::span<const misc::Ymd> days;
  bool one;
};

// 涨跌幅: y = 收对本条在日轴内首日前收的涨跌幅 [%] (收盘线, 缺口的估值照收作估值点, 无估值的缺口处插 NaN 断开); 只一条另带现价十字; 账户线同步算前复权净资产与窗内回撤
bool pct_line(const OverlayCtx &cx, const OverlayPick &p, const Source &src, Overlay &l) {
  PlotBars s;
  intraday(src, cx.days, s, true);
  if (s.bars.empty() || !(s.bars.front().ref > 0))
    return false;
  const double base = s.bars.front().ref;
  l.open.assign(cx.days.size(), kNaN);
  const auto pct = [&](double v) { return (v / base - 1.0) * 100.0; };
  if (cx.one) {
    const Candle &e = s.bars.back();
    l.cross = true;
    l.chg = e.ref > 0 ? (e.close / e.ref - 1.0) * 100.0 : 0.0;
    l.now = s.x.back();
  }
  const Equity *eq = p.ref.is(kAccount) ? cx.f.view->equity.get() : nullptr;
  std::optional<EquityWalk> w = equity_walk(eq, p.hold.get(), eq ? eq->now(p.hold.get(), src.joined ? cx.f.live.get() : nullptr) : 0.0, src.last() ? src.last()->close : 0.0);
  const bool acct = w.has_value();
  if (acct) // 窗首点 = 首日前收
    w->step(s.bars.front().date, base, base);
  for (size_t i = 0, c = 0; i < s.bars.size(); ++i) {
    const bool cut = c < s.cut.size() && s.cut[c] < s.x[i];
    if (cut && i > 0) {
      l.x.push_back(s.cut[c]), l.y.push_back(kNaN), l.est.push_back(false);
      if (acct)
        l.acct.push_back({});
    }
    while (c < s.cut.size() && s.cut[c] < s.x[i])
      ++c;
    const Candle &b = s.bars[i];
    if (const size_t k = static_cast<size_t>(s.x[i]) / kSlots; std::isnan(l.open[k])) // 该日首根: 当日开盘价
      l.open[k] = pct(b.open);
    l.x.push_back(s.x[i]), l.y.push_back(pct(b.close)), l.est.push_back(s.est[i]);
    if (acct)
      l.acct.push_back(w->step(b.date, b.close, b.ref));
  }
  return true;
}
// 累计净流入: 自日轴首日首根起逐槽累计, 跨日接续; y = 累计 / 单位 (占比 = 近 5 日日均成交额 %, 金额 = 亿元); 止于首个缺口 (其后的累计不可知)
bool flow_line(const OverlayCtx &cx, const OverlayPick &, const Source &src, Overlay &l) {
  const double unit = cx.st.flow_unit == 0 ? flow_ref(src) / 100.0 : 1e8;
  if (!(unit > 0))
    return false;
  double net = 0;
  bool cut = false; // 到了首个缺口 (其后的累计不可知)
  l.open.assign(cx.days.size(), kNaN);
  src.each_day(cx.days, [&](size_t k, size_t, const Bars &b) {
    if (!cut)
      l.open[k] = net / unit; // 当日起点 = 前一日末的累计
    for (size_t j = 0; j < static_cast<size_t>(kSlots) && !cut; ++j) {
      cut = b.hole[j];
      if (!cut && flow_slot(b, j, cx.st.flow_ends)) {
        net += b.net[j];
        l.x.push_back(static_cast<double>(k * kSlots + j));
        l.y.push_back(net / unit);
      }
    }
  });
  return !l.x.empty();
}
// ---- 墙钟横轴 (OverlayState::clock = 美股 / 24h): 横轴按墙钟变换 (Clock24; 美股 = 只铺美股常规时段), 线照在 A 股钟上 ----
// 休市 / 隔夜 / 午休处持平到下一点前一分 (Foreign.hpp hold24; est / acct 随源点下标逐点同步)
void hold_line(const Clock24 &ck, Overlay &l) {
  Overlay o = l;
  o.x.clear(), o.y.clear(), o.est.clear(), o.acct.clear(), o.flat.clear();
  size_t prev = SIZE_MAX; // 上一点的源点下标: 同一源点再出 = 补的持平点 (其前一段 = 休市)
  for (const auto &[x, j] : hold24(ck, l.x, l.y)) {
    o.flat.push_back(j == prev || (!l.flat.empty() && l.flat[j])); // 补的持平点 / 源点自带的休市段 (外盘合成分钟的插值跨休市)
    prev = j;
    o.x.push_back(x), o.y.push_back(l.y[j]), o.est.push_back(!l.est.empty() && l.est[j]);
    if (!l.acct.empty())
      o.acct.push_back(l.acct[j]);
  }
  l = std::move(o);
}
// 外盘一条换成原始根 (墙钟自日轴首日的前一交易日 15:00 起到末根; 历史 = 价格库的 24h 收盘序列, 今天 = 外盘近日窗): y 口径同 pct_line (对日轴首日前收)
bool raw_line(const OverlayCtx &cx, const OverlayPick &p, const Clock24 &ck, Overlay &l) {
  const double w0 = ck.wall(-0.5);
  std::vector<double> w, c;
  std::vector<uint8_t> g;
  foreign_points(p.ref.key, cx.f.view->clock.get(), cx.f.foreign.get(), w0 - static_cast<double>(kStaleDays) * kMinutes, HUGE_VAL, w, c, g);
  const auto at = std::ranges::upper_bound(w, w0);
  if (at == w.end())
    return false;
  const size_t j0 = static_cast<size_t>(at - w.begin());
  const double base = c[j0 ? j0 - 1 : 0]; // 日轴起点 (首日前一日 15:00) 的价
  if (!(base > 0))
    return false;
  l.x.clear(), l.y.clear(), l.est.clear(), l.flat.clear();
  l.open.assign(cx.days.size(), kNaN);
  for (size_t j = j0; j < w.size(); ++j) {
    l.flat.push_back(j > j0 && g[j]); // 该点前一段跨休市: 灰画
    const double x = ck.axis(w[j]), y = (c[j] / base - 1.0) * 100.0;
    if (const double k = std::floor((x + 0.5) / kSlots); k >= 0 && k < static_cast<double>(cx.days.size()) && std::isnan(l.open[static_cast<size_t>(k)]))
      l.open[static_cast<size_t>(k)] = j > 0 ? (c[j - 1] / base - 1.0) * 100.0 : y; // 该日起点 (前一日 15:00) 的值
    l.x.push_back(x), l.y.push_back(y), l.est.push_back(false);
  }
  if (cx.one)
    l.cross = true, l.chg = l.y.back(), l.now = l.x.back();
  return true;
}

// 涨跌幅图的横轴开关 (接在档位条后; NAV 主图 / 日内栏 / 右表走势列同一开关): 24h = 横轴按北京时间墙钟 (关 = A 股钟: 一交易日 240 分钟, 隔夜 / 午休不占宽);
//   外盘 = 原始根 (历史取价格库的 24h 收盘序列, 今天取外盘近日窗), A 股各侧休市 / 隔夜 / 午休处持平到下次开盘; 年化 / 夏普 / 区间 / 日末取值照旧按 A 股交易日 (只换画法).
//   日内栏下方两条时段横条 (A股 / 美股): 竞价 (橙) · 连续 / 常规 · 午休 · 盘前盘后 (美股另列美东时间, 夏令时自动早 1 小时);
//   两市场的竖条底色 (默认关, 色同时段横条, 只涂色): A 股 = 开盘 / 收盘集合竞价 · 午休; 美股 = 开盘 / 收盘竞价 · 常规时段 · 期货日休
//   (美东 17:00–18:00, CME 每日停盘, 美期无根)

void intra_tools(OverlayState &st) {
  ImGui::SameLine(0, 8);
  button_bar(kClockName, kClocks, st.clock);
  if (ImGui::IsItemHovered())
    tip("日内横轴按哪个市场的交易时段铺, 其余时段折叠 (默认按此刻所在时段)");
  ImGui::SameLine(0, 8);
  ImGui::TextDisabled("|");
  const std::array<bool, kMkts> lane = OverlayLanes(st);
  for (int m = 0; m < kMkts; ++m) { // 横轴所铺市场的竖条底色各一钮 (日内栏 / NAV 主图同一份; 与横轴三选一分开: 另起 ID)
    if (!lane[static_cast<size_t>(m)])
      continue;
    ImGui::SameLine(0, 4);
    if (toggle_button((std::string(kMktName[m]) + "时段##shade").c_str(), st.shade[m]))
      st.shade[m] = !st.shade[m];
    if (ImGui::IsItemHovered())
      tip("%s时段底色 (视野 ≤ %d 天才画)", kMktName[m], kSessionDays);
  }
}
// 资金流的口径条 (接在档位条后): 占比 / 金额 + 开收盘 (首根 09:31 含开盘竞价 / 末根 15:00 收盘竞价; 图与右表同一开关, 口径见 kPageDefs FLOW)
void flow_tools(OverlayState &st) {
  ImGui::SameLine(0, 8);
  button_bar(kFlowUnitName, 2, st.flow_unit);
  ImGui::SameLine(0, 8);
  if (toggle_button("开收盘", st.flow_ends))
    st.flow_ends = !st.flow_ends;
  if (ImGui::IsItemHovered())
    ImGui::SetTooltip("计入开盘 / 收盘竞价");
}

struct OverlayDef {
  const char *id;
  bool net;                                                                         // 0 轴叠净流入柱
  const char *(*unit)(const OverlayState &);                                        // y 单位
  bool (*line)(const OverlayCtx &, const OverlayPick &, const Source &, Overlay &); // 一条 (false = 不画)
  void (*tools)(OverlayState &);                                                    // 档位条之后的工具 (nullptr = 无)
};
constexpr OverlayDef kOverlayDefs[kOverlays] = {
    {"intraday", true, [](const OverlayState &) { return "%"; }, pct_line, intra_tools},
    {"flow", false, [](const OverlayState &s) { return s.flow_unit == 0 ? "%" : "亿"; }, flow_line, flow_tools},
};
// 一条的线 (叠加图 / 走势格同一核): 本图的线 → 24h (ck 非空) 时外盘换原始根, 再补休市持平; false = 不画
bool path(const OverlayDef &def, const OverlayCtx &cx, const OverlayPick &p, const Source &src, const Clock24 *ck, Overlay &l) {
  // 24h 的外盘只画合成分钟 (不靠 A 股钟上的投影: 日轴的日可以全没投影, 如只看明天 / 周末)
  if (!(ck && p.ref.is(kForeign) ? raw_line(cx, p, *ck, l) : def.line(cx, p, src, l)))
    return false;
  if (ck)
    hold_line(*ck, l);
  return true;
}

} // namespace

// 叠加图的线: 键 = 各条的源 (末项 = 0 轴净流入柱的源) 的身份 + 选中 + 日轴 + 口径 (24h 另 + 外盘的 24h 收盘序列 / 原始根)
struct OverlayKey {
  std::vector<SourceKey> src;
  std::vector<OverlayPick> picks;
  std::vector<misc::Ymd> days;
  int unit = 0;
  bool ends = false;
  int mode = kClockA; // ClockMode
  const ForeignClock *clock = nullptr;
  const ForeignView *raw = nullptr;
  bool operator==(const OverlayKey &) const = default;
};
struct OverlayData {
  Frame f;                   // 所读的帧 (键里各源所指随它活)
  std::optional<Clock24> ck; // 墙钟横轴变换 (涨跌幅图; 按横轴所铺市场折叠, 日轴 + 前后一日)
  std::vector<Overlay> ls;
  NetBars net;
};
struct OverlayCache : Stage<OverlayKey, OverlayData> {};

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

void RenderStockPanel(const QuoteHub &mk, StockState &st, const std::string &title) {
  const Frame &f = mk.now();
  if (st.shown == Ref::kNone) {
    const Ref r{kStock, st.want};
    status_line(f, {&r, 1}, false);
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
  st.series->update({id, src.key(), days}, [&](StockData &d) {
    d = {.f = f, .src = src, .days = k_days(src)};
    intraday(src, days, d.intra, false);
  });
  StockData &c = st.series->val;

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
  const Ref r{kStock, id};
  status_line(f, {&r, 1}, true);
  charts("stock", c, static_cast<uint64_t>(id) << 32, st.chart, f.live ? f.live->quote(id) : nullptr, f.live ? f.live->date : 0);
}

int RenderOverlay(OverlayKind kind, QuoteHub &mk, OverlayState &st, const std::vector<OverlayPick> &picks, int hot) {
  const OverlayDef &def = kOverlayDefs[kind];
  // 涨跌幅图的横轴默认按此刻所在的时段 (A 股 09:15–15:00 → A 股 / 美股开盘竞价至收盘竞价 → 美股 / 都不在 → 24h): 首次用到时定;
  //   选中由无外盘到有外盘: 横轴还在 A 股 → 换成墙钟系 (美股时段 → 美股, 否则 24h), 竖条底色按此刻所在的时段开; 之后照手动
  if (kind == kOverlayIntra) {
    const Wall now = wall_now();
    const double w = wall_abs(now.date, now.i);
    std::array<bool, kMkts> in{}; // [SessionMkt] 此刻在其时段
    each_span24(w, w, [&](const WallSpan &s, double a, double b, int) {
      if (w >= a && w < b && (s.m == kMktA || s.lane == kRegular || s.lane == kAuction))
        in[s.m] = true;
    });
    if (!st.clock_set)
      st.clock = in[kMktA] ? kClockA : in[kMktUS] ? kClockUS
                                                  : kClock24,
      st.clock_set = true;
    const bool fx = std::ranges::any_of(picks, [](const OverlayPick &p) { return p.ref.is(kForeign); });
    if (fx && !st.foreign) {
      if (st.clock == kClockA)
        st.clock = in[kMktUS] ? kClockUS : kClock24;
    }
    st.foreign = fx;
  }
  const Ref all_eq{kBasket, static_cast<uint32_t>(basket_table().at_pool(kBasketBase))};
  const bool one = picks.size() == 1;
  const bool net = def.net && st.clock == kClockA; // 0 轴净流入柱只 A 股横轴画 (资金流只有 A 股有)
  std::vector<Ref> refs;                           // 各条 + 0 轴净流入柱的标的 (只一条 = 它, 否则全A.等) ⇒ 末项即净流入柱的
  for (const OverlayPick &p : picks)
    refs.push_back(p.ref);
  if (net && !one)
    refs.push_back(all_eq);
  for (const Ref &r : refs)
    mk.want(r, true);
  if (!basket_ready(mk))
    return -1;
  const Frame &f = mk.now();
  const bool h24 = OverlayClock24(kind, st);
  std::vector<Source> srcs;
  OverlayKey key{.picks = picks, .days = OverlayDays(kind, mk, st), .unit = st.flow_unit, .ends = st.flow_ends, .mode = h24 ? st.clock : kClockA};
  for (const Ref &r : refs)
    key.src.push_back(srcs.emplace_back(f.of(r)).key());
  if (h24)
    key.clock = f.view->clock.get(), key.raw = f.foreign.get();
  if (!st.cache[kind])
    st.cache[kind] = std::make_shared<OverlayCache>();
  st.cache[kind]->update(key, [&](OverlayData &c) {
    const std::vector<misc::Ymd> &days = key.days;
    c.f = f;
    c.ck.reset();
    if (h24 && !days.empty())
      c.ck.emplace(days, OverlayFold(st));
    const OverlayCtx cx{st, f, days, one};
    c.ls.clear();
    for (size_t i = 0; i < picks.size(); ++i) {
      const OverlayPick &p = picks[i];
      const Source &src = srcs[i];
      if (!src.any())
        continue;
      Overlay l{.pick = i, .name = p.name, .col = ImGui::ColorConvertU32ToFloat4(p.col)};
      if (path(def, cx, p, src, c.ck ? &*c.ck : nullptr, l)) {
        if (p.trades)
          l.dots = TradeDots(*p.trades, days, l.x.size(), [&](size_t j) { return ImPlotPoint(l.x[j], l.y[j]); });
        c.ls.push_back(std::move(l));
      }
    }
    c.net = net ? net_bars(srcs.back(), one ? picks.front().name : basket_table().name(all_eq.key), days) : NetBars{};
  });
  const OverlayData &c = st.cache[kind]->val;
  const std::vector<misc::Ymd> &days = key.days;
  char note[256];
  const bool gap = coverage(*f.view, f.live.get(), note, sizeof(note));
  const std::string wait = mk.wait(refs);
  ImGui::PushID(def.id);
  int near = -1;
  const ImVec2 corner = plot_overlay(c.ls, days, c.ck ? &*c.ck : nullptr, st.clock == kClockA, OverlayShade(st), OverlayLanes(st), ImGui::GetContentRegionAvail(), def.unit(st), hot, near,
                                     net ? &c.net : nullptr);
  overlay_tools(corner, picks.empty() ? "在右表选指数 / 行业 / 概念行或其成分股" : !wait.empty() ? wait.c_str()
                                                                               : gap             ? note
                                                                                                 : nullptr,
                f, refs, [&] {
                  button_bar(kIntraName, kIntras, st.span[kind]);
                  if (def.tools)
                    def.tools(st);
                });
  ImGui::PopID();
  return near;
}

constexpr float kDotTiny = 1.8f; // 主图成交点的圆点半径 [px]
const TradeDot *PlotTradeDots(std::span<const TradeDot> dots, bool tiny) {
  double top = 0;
  for (const TradeDot &d : dots)
    top = std::max(top, d.m->amount[live::kBuy] + d.m->amount[live::kSell]);
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  const ImVec2 mp = ImGui::GetMousePos();
  const bool hov = ImPlot::IsPlotHovered();
  float best = kNearPx;
  const TradeDot *near = nullptr;
  ImPlot::PushPlotClipRect();
  for (const TradeDot &d : dots) {
    const ImVec2 c = ImPlot::PlotToPixels(d.x, d.y);
    const live::Sides<double> &a = d.m->amount;
    const bool buy = a[live::kBuy] >= a[live::kSell];
    const ImU32 col = ImGui::ColorConvertFloat4ToU32(buy ? kUp : kDn);
    const float r = kDotMin + (top > 0 ? (kDotMax - kDotMin) * static_cast<float>(std::sqrt((a[live::kBuy] + a[live::kSell]) / top)) : 0.f), h = r * 0.8f;
    if (tiny)
      dl->AddCircleFilled(c, kDotTiny, col);
    else if (buy)
      dl->AddTriangleFilled(ImVec2(c.x, c.y - r), ImVec2(c.x + r, c.y + h), ImVec2(c.x - r, c.y + h), col);
    else
      dl->AddTriangleFilled(ImVec2(c.x, c.y + r), ImVec2(c.x - r, c.y - h), ImVec2(c.x + r, c.y - h), col);
    if (const float dd = std::hypot(mp.x - c.x, mp.y - c.y); hov && dd < best)
      best = dd, near = &d;
  }
  ImPlot::PopPlotClipRect();
  return near;
}

void TradeTip(const TradeMark &m) {
  const int t0 = slot_label(m.slot) - 1, t1 = slot_label(m.slot + m.span - 1);
  ImGui::Text("成交 %02d-%02d %02d:%02d–%02d:%02d · 买 %s / 卖 %s", m.date / 100 % 100, m.date % 100, t0 / 60, t0 % 60, t1 / 60, t1 % 60,
              money_text(m.amount[live::kBuy]).c_str(), money_text(m.amount[live::kSell]).c_str());
  for (const TradeSec &x : m.secs)
    for (const int side : live::kSides)
      if (const double a = x.amount[side]; a > 0)
        ImGui::TextColored(side > 0 ? kUp : kDn, "%s %s %s %s (%.0f股)", side > 0 ? "买" : "卖", x.code.c_str(), x.name.c_str(), money_text(a).c_str(), x.qty[side]);
}

void EquityTip(const EquityPt &p) {
  ImGui::Text("复权净资产 %s", money_text(p.adj).c_str());
  ImGui::TextColored(p.dd_adj < -0.5 ? kDn : kFlat, "复权回撤 %.2f%% (%s)", 100.0 * p.dd_pct, money_text(p.dd_adj).c_str());
  ImGui::TextColored(p.dd_real < -0.5 ? kDn : kFlat, "真正回撤 %s", money_text(p.dd_real).c_str());
}

std::vector<misc::Ymd> IntraDays(const QuoteHub &mk, int span) {
  const Live *y = mk.now().live.get();
  return day_axis(mk.calendar().days, y ? y->date : 0, span + 1);
}

std::vector<misc::Ymd> OverlayDays(OverlayKind kind, const QuoteHub &mk, const OverlayState &st) {
  if (!OverlayClock24(kind, st) || st.clock == kClockA) // A 股横轴 = A 股交易日
    return IntraDays(mk, st.span[kind]);
  // 24h: 自然日轴 (一周 7 天都当交易日, 时段照画, 无根处持平); 一个 24h 天止于当日 15:00 ⇒ 过了今天 15:00, 末日 = 明天 (今晚的外盘夜盘落在它里头)
  const Wall now = wall_now();
  const misc::Ymd end = now.i >= kCloseMin ? misc::add_days(now.date, 1) : now.date;
  std::vector<misc::Ymd> d;
  for (int k = st.span[kind]; k >= 0; --k)
    d.push_back(misc::add_days(end, -k));
  return d;
}

bool OverlayClock24(OverlayKind kind, const OverlayState &) { return kind == kOverlayIntra; }
Clock24::Fold OverlayFold(const OverlayState &st) { return st.clock == kClockA ? Clock24::Fold::A : st.clock == kClockUS ? Clock24::Fold::US
                                                                                                                         : Clock24::Fold::None; }

std::array<bool, kMkts> OverlayLanes(const OverlayState &st) { return {st.clock != kClockUS, st.clock != kClockA}; }
std::array<bool, kMkts> OverlayShade(const OverlayState &st) {
  const std::array<bool, kMkts> lane = OverlayLanes(st);
  return {lane[kMktA] && st.shade[kMktA], lane[kMktUS] && st.shade[kMktUS]};
}

void PlotSessions24(const Clock24 &ck, const std::array<bool, kMkts> &on) {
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

void SparkFill(Spark &s, OverlayKind kind, const QuoteHub *mk, const OverlayState &st, std::span<const misc::Ymd> days, Ref ref) {
  if (!s.done && mk && mk->now().view && ref.ok() && !days.empty()) {
    s.done = true;
    const Frame &f = mk->now();
    std::optional<Clock24> ck;
    if (OverlayClock24(kind, st))
      ck.emplace(days, OverlayFold(st));
    const auto at = [&](double x) { return ck ? ck->disp(ck->wall(x)) : x; }; // A 股钟 → 走势格横轴 (24h = 显示轴: 各 24h 天等宽, 同叠加图)
    s.wall = ck.has_value();
    s.x0 = at(-0.5), s.x1 = at(static_cast<double>(days.size() * kSlots) - 0.5);
    for (size_t k = 1; k < days.size(); ++k)
      s.seps.push_back(at(static_cast<double>(k * kSlots) - 0.5));
    if (const Source src = f.of(ref); src.any()) {
      Overlay l;
      if (path(kOverlayDefs[kind], {st, f, days, false}, {.ref = ref}, src, ck ? &*ck : nullptr, l)) {
        for (const double x : l.x) {
          s.x.push_back(at(x));
          if (ck)
            s.t.push_back(ck->wall(x));
        }
        s.y = std::move(l.y);
        s.gray.assign(l.flat.begin(), l.flat.end());
        s.base = std::move(l.open);
      }
    }
  }
}

double SparkLast(const Spark &s) {
  for (size_t j = s.y.size(); j-- > 0;)
    if (std::isfinite(s.y[j]))
      return s.y[j];
  return kNaN;
}

void SparkCell(Spark &s, OverlayKind kind, const QuoteHub *mk, const OverlayState &st, std::span<const misc::Ymd> days, Ref ref) {
  SparkFill(s, kind, mk, st, days, ref);
  const ImVec2 size(kSparkCellW, ImGui::GetTextLineHeight());
  if (s.x.empty()) {
    ImGui::Dummy(size);
    return;
  }
  const int i = sparkzero(s.x, s.y, s.x0, s.x1, s.seps, size, s.gray, s.base);
  if (i < 0)
    return;
  // 悬停 (同 Alpha 因子表的迷你图): 提示里放大画整条线 (日界 / 0 轴 / 未开市段灰 / 光标所在点), 标题 = 该点的时刻 + 读数 (同叠加图口径)
  const size_t j = static_cast<size_t>(i);
  misc::Ymd d = 0; // 该点的时刻: 24h = 墙钟, A 股钟 = 日轴第 k 日的槽标号
  int mn = 0;
  if (s.wall) {
    const double w = std::round(s.t[j]), k = std::floor(w / kMinutes);
    d = misc::from_days(std::chrono::sys_days(std::chrono::days(static_cast<long>(k)))), mn = static_cast<int>(w - k * kMinutes);
  } else {
    const int v = std::max(0, static_cast<int>(std::lround(s.x[j]))), k = v / kSlots;
    d = static_cast<size_t>(k) < days.size() ? days[static_cast<size_t>(k)] : 0, mn = slot_label(v % kSlots);
  }
  const char *unit = kOverlayDefs[kind].unit(st);
  ImGui::BeginTooltip();
  ImGui::TextDisabled("%02d-%02d %02d:%02d", d / 100 % 100, d % 100, mn / 60 % 24, mn % 60);
  ImGui::SameLine();
  ImGui::TextColored(tint(s.y[j], 0), "%+.2f%s", s.y[j], unit);
  std::vector<double> tx; // 横轴刻度 = 各日起点 (首日 = 域首, 其后 = 日界), 标日轴上该日
  std::vector<std::string> ts;
  tx.push_back(s.x0);
  tx.insert(tx.end(), s.seps.begin(), s.seps.end());
  for (size_t k = 0; k < tx.size() && k < days.size(); ++k) {
    char b[8];
    std::snprintf(b, sizeof(b), "%02d-%02d", days[k] / 100 % 100, days[k] % 100);
    ts.emplace_back(b);
  }
  tx.resize(ts.size());
  std::vector<const char *> tp;
  for (const std::string &t : ts)
    tp.push_back(t.c_str());
  if (ImPlot::BeginPlot("##spark_tip", ImVec2(420, 200), ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoInputs)) {
    ImPlot::SetupAxes(nullptr, nullptr, 0, ImPlotAxisFlags_AutoFit);
    ImPlot::SetupAxisLimits(ImAxis_X1, s.x0, s.x1, ImPlotCond_Always);
    ImPlot::SetupAxisTicks(ImAxis_X1, tx.data(), static_cast<int>(tx.size()), tp.data());
    ImPlot::SetupAxisFormat(ImAxis_Y1, std::string("%.2f").append(unit[0] == '%' ? "%%" : unit).c_str());
    if (!s.seps.empty()) {
      ImPlot::SetNextLineStyle(kRule, 1.f);
      ImPlot::PlotInfLines("##sep", s.seps.data(), static_cast<int>(s.seps.size()));
    }
    const double zero = 0;
    ImPlot::SetNextLineStyle(kRule, 1.f);
    ImPlot::PlotInfLines("##zero", &zero, 1, ImPlotInfLinesFlags_Horizontal);
    std::vector<double> cy = s.y, gx, gy; // 未开市段: 实线在其前断开, 另灰色画 (同日内栏)
    for (size_t k = 1; k < s.gray.size(); ++k)
      if (s.gray[k])
        gx.insert(gx.end(), {s.x[k - 1], s.x[k], s.x[k]}), gy.insert(gy.end(), {s.y[k - 1], s.y[k], kNaN});
    std::vector<double> cx;
    std::vector<double> yy;
    for (size_t k = 0; k < s.x.size(); ++k) {
      if (!s.gray.empty() && s.gray[k])
        cx.push_back(s.x[k]), yy.push_back(kNaN);
      cx.push_back(s.x[k]), yy.push_back(cy[k]);
    }
    if (!gx.empty()) {
      ImPlot::SetNextLineStyle(kShut, 1.5f);
      ImPlot::PlotLine("##g", gx.data(), gy.data(), static_cast<int>(gx.size()));
    }
    ImPlot::SetNextLineStyle(ImVec4(0.85f, 0.85f, 0.85f, 1.f), 1.5f);
    ImPlot::PlotLine("##l", cx.data(), yy.data(), static_cast<int>(cx.size()));
    ImPlot::SetNextLineStyle(kCrossLine, 1.f);
    ImPlot::PlotInfLines("##cur", &s.x[j], 1);
    ImPlot::SetNextMarkerStyle(ImPlotMarker_Circle, 3.5f, tint(s.y[j], 0), IMPLOT_AUTO, tint(s.y[j], 0));
    ImPlot::PlotScatter("##pt", &s.x[j], &s.y[j], 1);
    const ImVec2 pp = ImPlot::GetPlotPos(), ps = ImPlot::GetPlotSize();
    ImPlot::EndPlot();
    if (kind == kOverlayIntra) { // 图下方同日内栏的时段横条 (横轴同上: 墙钟 = 显示轴, A 股 = A 股钟)
      const Clock24 ck(days, OverlayFold(st));
      const std::array<bool, kMkts> lane = OverlayLanes(st);
      session_lanes(ck, -0.5, static_cast<double>(days.size() * kSlots) - 0.5, ImVec2(pp.x, ImGui::GetCursorScreenPos().y), ps.x, lane);
      ImGui::Dummy(ImVec2(ps.x, static_cast<float>(std::ranges::count(lane, true)) * lane_h()));
    }
  }
  ImGui::EndTooltip();
}

} // namespace GUI::Market