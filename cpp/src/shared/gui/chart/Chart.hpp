#pragma once

// 图的件 (各页的 ImPlot 图同一份): 线尾小字, 虚线, 现价十字, 刻度区定尺, 蜡烛, 图内提示, 图内刻度字, 细框图 / 小号字; 色见 Palette.hpp, 日轴与 x 视野见 DayAxis.hpp

#include "imgui.h"
#include "implot.h"
#include "implot_internal.h" // ImPlotTicker (刻度区定尺 / 图内刻度字)
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/theme/Theme.hpp"

#include <algorithm>
#include <cfloat>
#include <cmath>
#include <initializer_list>
#include <span>
#include <string>
#include <vector>

namespace kit {

// 线尾小字: at = 线末点的像素位置
struct EndTag {
  ImVec2 at;
  ImU32 col;
  std::string text;
};
inline constexpr float kTagGap = 4.0f; // 离末点的间距 (px)
// 小字 (字号 = 字体 × scale) 占的最宽像素, 含两侧间距
float end_tags_width(const std::vector<EndTag> &tags, float scale);
// 当前图内画小字: 按像素 y 排开不重叠 (自上而下推开, 再自下而上收进图底), 贴末点右侧, 右缘不过 right;
//   tick > 0: 末点右侧先画一道长 tick [px] 的短横 (字色, 与线色分开) 标出末点的真 y (不随字推开), 字接在短横后
void draw_end_tags(std::vector<EndTag> &tags, float scale, float right, float tick = 0.0f);

// 一段横 / 竖虚线 [px] (kDashOn 实 / kDashOff 空)
inline constexpr float kDashOn = 4.f, kDashOff = 3.f;
void dash(ImDrawList *dl, ImVec2 a, const ImVec2 &b, ImU32 col);

// 现价十字: 过末点 at [px] 的横 / 竖虚线 (色 col), 右壁标读数 y, 底壁标时刻 x (色底黑字)
struct NowCross {
  ImVec2 at;
  ImU32 col;
  std::string y, x;
};
inline constexpr ImVec2 kCrossPad(2.f, 1.f); // 标签框内边距
// 右壁标签占的宽 (字号 = 字体 × scale)
float now_cross_width(const NowCross &c, float scale);
// 当前图内画十字; 右壁标签右缘 = right
void draw_now_cross(const NowCross &c, float scale, float right);

// 刻度区定尺: 当前图轴 ax 的刻度区至少容下各样板文字的标签框 (同 Tag: 文字 + 两侧 AnnotationPadding). BeginPlot 之后任意处调, 落到下一帧:
//   ImPlot 的刻度区每帧以上帧 LateSize 为底再随刻度 / 标签撑大 ⇒ 刻度 / 标签的写法不超样板时, 换标的、缩放、标签随出随没都不改图框
void pin_axis(ImAxis ax, std::initializer_list<const char *> samples);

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

// 当前图正中的灰字 (等数据 / 选中提示; 只经绘制列表画, 不动光标)
void plot_hint(const char *s);

// 区间条的图: 窄边框 (左右 2 px 同主图, 上下 1 px), x 刻度标签不占轴下一行 (NoTickLabels; 刻度照算, 由 x_ticks_inside 画进图区); 推到 EndPlot 之后再 PopStyleVar (setup 锁定时才读边距)
inline void push_range_style() { ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(2.0f, 1.0f)); }
// 图内刻度字的底衬: 绘图区实际底色 (窗口底 ⊕ PlotBg) 的 kBackdropAlpha 不透明, 刻度字压在线 / 蜡烛上也读得清
inline constexpr float kBackdropAlpha = 0.6f;
ImU32 inside_backdrop();
// 图内一段带底衬的字 (左上角 at)
void inside_text(ImDrawList &dl, ImVec2 at, ImU32 bg, ImU32 col, const char *text, const ImVec2 &size);
// 当前图 X1 的刻度标签画在图区内底边, 贴各刻度线右侧; center = 以刻度线居中 (类目轴: 刻度即类目) (轴设 NoTickLabels 时用; 图内、setup 锁定之后调)
void x_ticks_inside(bool center = false);
// 当前图竖轴 ax 的刻度标签画在图区内, 贴各刻度线上方: Y1 右对齐贴右边, Y2 / Y3 左对齐贴左边 (轴设 NoTickLabels 时用: 不占轴旁一列, 上下各图绘图区同宽;
//   图内、setup 锁定之后调); col = 0 → 轴字色; left = 一律左对齐贴左边 (主图: 左轴标在图内左侧)
void y_ticks_inside(ImAxis ax = ImAxis_Y1, ImU32 col = 0, bool left = false);
// 图的底子 (全部 ImPlot 图; Gui.cpp apply_theme 设为全局缺省): 绘图区比窗口底亮 kPlotTint, 网格淡到 kGridAlpha (数据为主), 图框透明
inline constexpr float kPlotTint = 0.02f, kGridAlpha = 0.12f;
// 细框图 (Alpha→Inspect 各图 / 分层图同一身): 刻度在图外 (轴设 kAxisThin: 无轴名), 绘图区 1px 描边 (kBorderAlpha) + 底再亮一档 (kCardTint), 窄边距.
//   构造 push, 析构 pop, 包住 BeginPlot / EndPlot (子图则包住 BeginSubplots / EndSubplots; setup 锁定时才读边距)
// 刻度 / 标题 / 图例 / 标注小一号 (kThinFont): ImPlot 在 SetupFinish 量并画刻度 (含标题占位), 在 EndPlot 画标题 / 图例 / 标注 → 两处各包小号字
//   (thin_setup 替 SetupFinish, 须在首个 item 前显式调; thin_end 替 EndPlot); 其间的图内自绘文字与悬停提示照常字号
inline constexpr ImPlotAxisFlags kAxisThin = ImPlotAxisFlags_NoLabel;
inline constexpr float kCardTint = 0.035f, kBorderAlpha = 0.25f, kThinFont = 0.8f;
struct ThinPlot {
  ThinPlot() {
    const ImVec4 text = ImGui::GetStyleColorVec4(ImGuiCol_Text);
    ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(2.0f, 1.0f));
    ImPlot::PushStyleVar(ImPlotStyleVar_LabelPadding, ImVec2(2.0f, 1.0f));
    ImPlot::PushStyleVar(ImPlotStyleVar_PlotBorderSize, 1.0f);
    ImPlot::PushStyleColor(ImPlotCol_PlotBg, ImVec4(1, 1, 1, kCardTint));
    ImPlot::PushStyleColor(ImPlotCol_PlotBorder, ImVec4(text.x, text.y, text.z, kBorderAlpha));
  }
  ~ThinPlot() {
    ImPlot::PopStyleColor(2);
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
void thin_setup();
void thin_end();

} // namespace kit
