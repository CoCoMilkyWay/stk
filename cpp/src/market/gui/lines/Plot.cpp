// Market 行情页主图 (NAV 资金曲线 ↔ VAL 估值 / MARGIN 两融 band) + 区间条 — 见 lines/Common.hpp
#include "market/gui/lines/Common.hpp"

#include "imgui.h"
#include "implot.h"
#include "implot_internal.h" // GetItem (主图例显隐 / 线色)
#include "lib/base/text/Format.hpp"
#include "lib/base/time/Date.hpp"    // dash (现价十字时刻) / 日历日运算 (区间档位)
#include "lib/kit/chart/DayAxis.hpp" // range_plot; 经 Chart.hpp: EndTag / NowCross, 经 Palette.hpp: tint
#include "lib/kit/chart/HoverSync.hpp"
#include "lib/kit/chart/Legend.hpp" // 主图例矩阵 (NAV / VAL / MARGIN)
#include "lib/kit/widget/Tip.hpp"
#include "lib/kit/widget/Widget.hpp"
#include "market/quote/base/Foreign.hpp" // 24h 显示: Clock24 / 外盘原始根

#include <algorithm>
#include <array>
#include <cassert>
#include <cfloat>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <tuple>
#include <vector>

namespace market::gui::detail {

namespace {

// 主图横轴 = 日并集轴 (多日横轴 slot_x; 读数只到日): 日界 = kEdge (前收点位所在)
kit::DayAxis day_axis(const std::vector<base::Ymd> &dates) { return {dates, static_cast<double>(kSlots), kEdge}; }

// 主图 y 恒贴合本帧显示的进 fit 的线, 上下各留跨度 × kFitMargin (log 轴按对数跨度)
constexpr double kFitMargin = 0.2;
// 一条 y 轴的贴合范围: 收进 fit 的点 (非有限 / log 轴下 ≤ 0 的略), setup 锁定前设给轴 (ImPlot 自己的 fit 到 EndPlot 才落, 画线时还是上帧的)
struct FitY {
  bool log = false;
  double lo = HUGE_VAL, hi = -HUGE_VAL;
  void add(std::span<const double> ys) {
    for (const double y : ys)
      if (std::isfinite(y) && (!log || y > 0.0))
        lo = std::min(lo, y), hi = std::max(hi, y);
  }
  // 设给 y 轴 ax: 上下留白 (只一个值 → 各留 0.5); 无点 → 不设 (轴照上帧)
  void setup(ImAxis ax) const {
    if (!(lo <= hi))
      return;
    const auto f = [&](double v) { return log ? std::log10(v) : v; };
    const auto g = [&](double t) { return log ? std::pow(10.0, t) : t; };
    const double a = f(lo), b = f(hi), m = a < b ? kFitMargin * (b - a) : 0.5;
    ImPlot::SetupAxisLimits(ax, g(a - m), g(b + m), ImPlotCond_Always);
  }
};
// setup 锁定前查当前图 item label 的显隐 (锁定时 ImPlot 才把 item 的 ID 域压栈, 这里代压); 未建 → def
bool shown_before(const char *label, bool def) {
  ImPlotItemGroup &g = *GImPlot->CurrentItems;
  ImGui::PushOverrideID(g.ID);
  const ImPlotItem *it = g.GetItem(label);
  ImGui::PopID();
  return it ? it->Show : def;
}

// 行的线宽: 强调组 (kGroupDefs::accent) 加粗
float row_width(const LinesRow &r) { return kGroupDefs[r.g].accent ? 2.0f : 1.0f; }

// VAL 线尾刻度的 alpha (band 填色 / 线的见 lines/Common.hpp)
constexpr float kBandTagA = 0.9f;
// VAL 线尾刻度: 价格线末点 × (1 + r) 的点位 (对照 band 线看离各档还差多少); 色 = band_col(u) (涨绿, 跌越多越红)
struct ValMark {
  double r, u;
};
constexpr ValMark kValMarks[] = {{0.10, 0.0}, {-0.05, 0.6}, {-0.10, 0.7}, {-0.20, 0.85}, {-0.30, 1.0}};

// 估值值的显示 (收益率 %, 小数位按 kVal), 不可算 → kNa
void fmt_val(int b, double x, char *buf, size_t n) {
  if (std::isfinite(x))
    std::snprintf(buf, n, "%.*f%%", kVal[b].prec, 100.0 * x);
  else
    std::snprintf(buf, n, "%s", base::kNa);
}

// VAL 绝对估值等值线: 篮子全史倍数 m (= 1 / 收益率) 区间 kContours 等分, y = unit · m (unit = P · v, 见 LinesBand); 很淡的灰, 悬停 kContourHit px 内最近一条高亮
constexpr float kContourHit = 6.0f; // 悬停命中半宽 (px)
const ImVec4 kContourCol(0.6f, 0.6f, 0.6f, 0.22f), kContourHotCol(1.0f, 1.0f, 1.0f, 0.9f);
// 一条等值线 (零拷贝: 按下标回调取点; u 的 NaN 处断开)
struct ContourLine {
  const double *x, *u;
  double m;
};
ImPlotPoint contour_pt(int i, void *p) {
  const ContourLine &l = *static_cast<const ContourLine *>(p);
  return {l.x[i], l.u[i] * l.m};
}

// 主图左上角 (对仗日内栏): 区间档位条贴绘图区左上 (内缩 kBarPad), 图例矩阵接在其下 (lg_origin)
constexpr float kBarPad = 4.0f;
ImVec2 lg_origin() {
  const ImVec2 p = ImPlot::GetPlotPos();
  return ImVec2(p.x + kBarPad, p.y + 2.f * kBarPad + ImGui::GetTextLineHeight());
}
// d 往前推 m 个月 (落到不存在的日 → 该月末日)
base::Ymd months_before(base::Ymd d, int m) {
  namespace ch = std::chrono;
  ch::year_month_day y{base::to_days(d)};
  y -= ch::months{m};
  if (!y.ok())
    y = y.year() / y.month() / ch::last;
  return base::from_days(ch::sys_days{y});
}
// 档 s (kSpanDefs) 的区间起点 (dates 非空): 推到的那日之后的首个交易日 (起点前收 = 那日及之前的末个交易日); 日轴不够长 → 0, 至多末日
int span_d0(const std::vector<base::Ymd> &dates, const SpanDef &s) {
  const base::Ymd from = months_before(base::add_days(dates.back(), -s.days), s.months);
  return static_cast<int>(std::min(base::upper(dates, from), dates.size() - 1));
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
// 档位条 (10 年 / 年 / 月 / 周, 大 → 小) + 余日: 各钮写当前区间按档分解的长度 (10 年档写年数), 余日写在条后; 0 照写 (淡); 区间正是某档的一份 → 该钮按下; 点 = 视野换成该档的一份
void span_bar(LinesRange &rg, const std::vector<base::Ymd> &dates) {
  const int D = static_cast<int>(dates.size());
  const SpanLen len = D > 0 && rg.bar.d0 < rg.bar.d1 ? span_len(dates, rg.bar.d0, rg.bar.d1) : SpanLen{};
  const int n[kSpanIds] = {len.days / 7, len.months % 12, len.months % 120 / 12, len.months / 120}; // [SpanId] 份数
  ImGui::BeginDisabled(D == 0);
  for (int i = kSpanIds - 1; i >= 0; --i) {
    const SpanDef &s = kSpanDefs[i];
    if (i != kSpanIds - 1)
      ImGui::SameLine(0, 2);
    const int d0 = D > 0 ? span_d0(dates, s) : 0;
    const std::string label = base::strf("%d%s###span%d", n[i] * s.step, s.unit, i);
    if (kit::toggle_btn(label.c_str(), D > 0 && rg.bar.d0 == d0 && rg.bar.d1 == D, n[i] == 0))
      rg.uncover(d0, D, lines_edge);
    if (D > 0 && ImGui::IsItemHovered())
      kit::tip("点 = %s: %s ~ %s", s.name, base::dash(dates[d0]).c_str(), base::dash(dates.back()).c_str());
  }
  ImGui::EndDisabled();
  ImGui::SameLine(0, 4);
  if (len.days % 7)
    ImGui::Text("%d日", len.days % 7);
  else
    ImGui::TextDisabled("0日");
}

// n 点线 (pt(i) = 第 i 点, x 升序) 视野内末点; 无 (或不可算) → false
template <class Pt>
bool end_point(const ImPlotRect &lim, size_t n, const Pt &pt, ImPlotPoint &p) {
  const auto r = std::views::iota(size_t{0}, n);
  const size_t e = static_cast<size_t>(std::ranges::partition_point(r, [&](size_t i) { return pt(i).x <= lim.X.Max; }) - r.begin());
  if (e == 0)
    return false;
  p = pt(e - 1);
  return p.x >= lim.X.Min && std::isfinite(p.y);
}
template <class Pt>
void push_tag(std::vector<kit::EndTag> &tags, const ImPlotRect &lim, size_t n, const Pt &pt, ImU32 col, std::string text) {
  ImPlotPoint p;
  if (end_point(lim, n, pt, p))
    tags.push_back({ImPlot::PlotToPixels(p), col, std::move(text)});
}

ImPlotPoint slice_pt(const LinesSlice &s, size_t i) { return {s.x(i), s.y(i)}; }
// 线的日末视图点 (PlotLineG; p = Line, 共 e.size() 点): 0 = 起点 (前收), i = 活跃日 f + i − 1 的末点 (x = 该日末根)
ImPlotPoint day_end_pt(int i, void *p) {
  const Line &c = *static_cast<const Line *>(p);
  return i == 0 ? ImPlotPoint(c.x[0], c.y[0]) : ImPlotPoint(slot_x(static_cast<size_t>(c.f + i - 1), kLastSlot), c.e[static_cast<size_t>(i)]);
}
void push_tag(std::vector<kit::EndTag> &tags, const ImPlotRect &lim, const LinesSlice &s, ImU32 col, std::string text) {
  push_tag(tags, lim, s.size(), [&](size_t i) { return slice_pt(s, i); }, col, std::move(text));
}
// 线尾小字右缘 (图区右壁内 2 px)
float tags_right() { return ImPlot::GetPlotPos().x + ImPlot::GetPlotSize().x - 2.0f; }
constexpr float kTagRoom = 6.0f;  // NAV 主图右端留给线尾小字的宽 [小字字号的倍数] (固定: 各线此刻的末点锚在同一像素列)
constexpr float kEndTick = 6.0f;  // NAV 线尾短横长 (px): 标出各线末点的真 y (分钟线压成日宽时末列是一道竖条, 看不出现价)
constexpr float kMarkTick = 6.0f; // 刻度的短横长 (px)
// 刻度占的像素宽 (短横 + 字; 无 → 0)
float marks_width(const std::vector<kit::EndTag> &marks) { return marks.empty() ? 0.0f : kit::end_tags_width(marks, kTagScale) + kMarkTick; }
// 刻度: 真 y 处短横贴点右侧 (同线尾小字, 出界则左移进 right 内), 字左对齐接在短横后, 按像素 y 排开不重叠
void draw_marks(std::vector<kit::EndTag> &marks, float right) {
  if (marks.empty())
    return;
  std::sort(marks.begin(), marks.end(), [](const kit::EndTag &a, const kit::EndTag &b) { return a.at.y < b.at.y; });
  ImFont *font = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * kTagScale;
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  float y = -FLT_MAX;
  for (const kit::EndTag &m : marks) {
    const ImVec2 size = font->CalcTextSizeA(fs, FLT_MAX, 0.0f, m.text.c_str());
    const float x0 = std::min(m.at.x + kit::kTagGap, right - marks_width(marks) + kit::kTagGap), x1 = x0 + kMarkTick; // 短横 [x0, x1); 字左缘 = x1 + kTagGap
    dl->AddLine(ImVec2(x0, m.at.y), ImVec2(x1, m.at.y), m.col);
    y = std::max(m.at.y, y + fs);
    dl->AddText(font, fs, ImVec2(x1 + kit::kTagGap, y - 0.5f * size.y), m.col, m.text.c_str());
  }
  ImPlot::PopPlotClipRect();
}

// 主图一帧的公共件 (NAV / VAL 同一份): 绘图区宽 + 小字筛选视野 + 线尾小字 + 线尾刻度 (VAL) + 显示的线 (只一条 → 现价十字)
struct PlotFrame {
  PlotMemo &memo;
  float w = 1.0f; // 绘图区宽 (px; setup 锁定前就要 = 上帧的, 首帧取图宽)
  ImPlotRect lim; // 本帧轴范围 (setup 锁定后填)
  std::vector<kit::EndTag> tags;
  std::vector<kit::EndTag> marks;
  std::vector<const LinesSlice *> lines;
  uint64_t view = 0;                  // 视图 gen (切片的身份随它)
  const quote::Clock24 *ck = nullptr; // 24h 横轴变换 (nullptr = A 股钟)
  const quote::Frame &f;              // 本帧 (24h 下外盘行画其源的原始根)
  double now = quote::kNaN;           // 24h 且区间含末日: 此刻的墙钟 (各线末点持平到此刻, 右端锚在此); NaN = 不延
  // 图例项 label 显示 → 该项 (Color = 实际线色), 否则 nullptr
  const ImPlotItem *item(const char *label) const {
    const ImPlotItem *it = ImPlot::GetItem(label);
    assert(it);
    return it->Show ? it : nullptr;
  }
};

} // namespace

// ---- 切片画线: 按像素列抽稀 (每列留 首 / 低 / 高 / 末, 与逐点画逐像素一致; 分钟线全史数十万点), 一列至多 4 点的段即原样;
//      x 段 = 切片全段 (视野恒含整段; 抽好的点即 y 轴贴合所收的点); 一列 ≥ 一日 → 只扫各日 首 / 低 / 高 / 末 (Line::lod; 各列极值不变, 区间变时不再扫全部分钟点).
//      抽好的点按 label 留到下帧, 键 (视图, 切片, 图宽, 此刻) 同 → 复用; 隐着的线不抽;
//      24h (PlotFrame::ck): 像素列按墙钟分 (横轴变换后列宽才匀); 线 = Line24 的两个来处 (同日内栏): 外盘行 raw24 (切片起点起, 同切片口径: 价 / base) 再抽稀 ⇄
//      其余 抽稀后 hold24 (只在源里相邻处补持平); 该标的不交易的段 (gray24) 只淡灰画, 彩线让开 (live24); 区间含末日 = 各线末点持平到此刻 (PlotFrame::now) ----
struct ThinKey {
  uint64_t view = 0;
  const LinesSlice *s = nullptr;
  float w = 0;
  double now = 0; // 末点持平到的此刻 (按秒取整; 变了重抽)
  bool operator==(const ThinKey &) const = default;
};
struct Thinned : base::Stage<ThinKey, Path24> {
  int frame = 0; // 末次画到的帧
};
struct PlotMemo {
  std::map<std::string, Thinned> thin;       // [item label] 抽稀后画出的两种段 (本帧没画到的丢)
  ImRect nav_box;                            // 上帧 NAV 图例矩阵 (悬停找线避开)
  kit::LgHover band_hl[std::size(kValSets)]; // [ValSetId] 上帧 VAL / MARGIN 图例矩阵
  float w = 0.0f;                            // 上帧绘图区宽 (px; 0 = 未画过)
  float room = 0.0f;                         // 上帧量的 x 右端留白 (px): 线尾小字 / 刻度 + 十字标签
};

namespace {

// n 点 (px / py, x 升序) 在 [x0, x1] 上抽稀进 ox / oy; src = 抽好的点各是源的第几点
template <class PX, class PY>
void thin(size_t n, const PX &px, const PY &py, double x0, double x1, float w, const quote::Clock24 *ck, std::vector<double> &ox, std::vector<double> &oy, std::vector<size_t> &src) {
  ox.clear(), oy.clear(), src.clear();
  const auto key = [&](double x) { return ck ? ck->wall(x) : x; };
  const auto r = std::views::iota(size_t{0}, n);
  size_t i = static_cast<size_t>(std::ranges::partition_point(r, [&](size_t k) { return px(k) < x0; }) - r.begin());
  size_t e = static_cast<size_t>(std::ranges::partition_point(r, [&](size_t k) { return px(k) <= x1; }) - r.begin());
  i = i > 0 ? i - 1 : 0, e = std::min(e + 1, n);
  const double k0 = key(x0), k1 = key(x1), bw = k1 > k0 ? (k1 - k0) / static_cast<double>(w) : 0.0;
  while (i < e) {
    size_t j = i + 1, lo = i, hi = i;
    if (bw > 0)
      for (const double b = std::floor((key(px(i)) - k0) / bw); j < e && std::floor((key(px(j)) - k0) / bw) == b; ++j) {
        if (py(j) < py(lo))
          lo = j;
        if (py(j) > py(hi))
          hi = j;
      }
    std::array<size_t, 4> k{i, lo, hi, j - 1};
    std::sort(k.begin(), k.end());
    for (size_t q = 0; q < k.size(); ++q)
      if (q == 0 || k[q] != k[q - 1])
        ox.push_back(px(k[q])), oy.push_back(py(k[q])), src.push_back(k[q]);
    i = j;
  }
}
// 切片 s 抽稀成 item label 的两种段 (setup 锁定前后都可调); ref = 该线的行情键 (24h 下外盘行改取原始根; 无键 = 照切片)
const Path24 &thin_path(const PlotFrame &pf, const char *label, const LinesSlice &s, quote::Ref ref) {
  const double x0 = s.size() ? s.x(0) : 0.0, x1 = s.size() ? s.x(s.size() - 1) : 0.0;
  const float pw = std::max(1.0f, pf.w);
  Thinned &th = pf.memo.thin[label];
  const double now = std::isfinite(pf.now) ? std::floor(pf.now * 60.0) / 60.0 : 0.0;
  th.update({pf.view, &s, pw, now}, [&](Path24 &t) {
    t = {};
    std::vector<double> x, y; // 抽稀点
    std::vector<size_t> src;
    const double live = now > 0 ? now : quote::kNaN;
    if (pf.ck && ref.is(quote::kForeign) && s.size() > 0) { // 灰段取原始根 (不抽稀), 彩段取抽稀点
      quote::Line24 r = quote::raw24(*pf.ck, pf.f.of(ref), pf.ck->wall(s.x(0)), live);
      for (double &v : r.y)
        v /= s.base;
      const double e = r.size() ? std::max(x1, r.x.back()) : x1;
      thin(r.size(), [&](size_t k) { return r.x[k]; }, [&](size_t k) { return r.y[k]; }, x0, e, pw, pf.ck, x, y, src);
      std::vector<uint8_t> g; // [抽稀点] 该点前一段不交易
      for (size_t j = 0; j < src.size(); ++j)
        g.push_back(j > 0 ? r.gray[src[j]] : 0);
      market::quote::gray24(r.x, r.y, r.gray, x0, e, t.gx, t.gy);
      market::quote::live24(x, y, g, t.cx, t.cy);
      return;
    }
    std::vector<size_t> at;                                                                                           // 扫的点 (切片下标); 空 = 全扫
    if (const std::vector<uint32_t> &lod = s.c.c->lod; !lod.empty() && x1 - x0 >= static_cast<double>(kSlots) * pw) { // 一列 ≥ 一日: 只扫起点 + 各日 首 / 低 / 高 / 末 (Line::lod) + 尾
      at.push_back(0);
      for (auto it = std::ranges::upper_bound(lod, static_cast<uint32_t>(s.j0)); it != lod.end() && *it < s.j1; ++it)
        at.push_back(*it - s.j0);
      for (size_t j = std::max(s.c.c->x.size(), s.j0 + 1); j < s.j1; ++j)
        at.push_back(j - s.j0);
    }
    const auto pk = [&](size_t k) { return at.empty() ? k : at[k]; };
    thin(at.empty() ? s.size() : at.size(), [&](size_t k) { return s.x(pk(k)); }, [&](size_t k) { return s.y(pk(k)); }, x0, x1, pw, pf.ck, x, y, src);
    for (size_t &k : src)
      k = pk(k);
    std::vector<uint8_t> g; // [抽稀点] 挨着估值点的段灰画 (同日内栏)
    if (s.c.guessed()) {
      g.assign(x.size(), 0);
      for (size_t j = 1; j < x.size(); ++j)
        if (s.est(src[j]) || s.est(src[j - 1]))
          g[j] = quote::kGrayHold;
    }
    if (!pf.ck) {
      if (g.empty())
        t.cx = std::move(x), t.cy = std::move(y);
      else
        t = split24(x, y, g);
      return;
    }
    const quote::Line24 h = quote::hold24(*pf.ck, x, y, g, src, live);
    t = split24(h.x, h.y, h.gray);
  });
  th.frame = ImGui::GetFrameCount();
  return th.val;
}
// 切片 s 画成 item label (col, 宽 w, flags; thin_path → plot_path24)
const Path24 *plot_slice(const PlotFrame &pf, const char *label, const LinesSlice &s, const ImVec4 &col, float w, ImPlotItemFlags flags = 0, quote::Ref ref = {}) {
  const Path24 &p = thin_path(pf, label, s, ref);
  plot_path24(label, p, col, w, flags);
  return &p;
}
// 画出的线 (彩段 + 灰段) 的末端 = 两者里 x 最大的有限点; 无 → false
bool drawn_end(const Path24 &t, ImPlotPoint &e) {
  bool got = false;
  const auto take = [&](const std::vector<double> &x, const std::vector<double> &y) {
    for (size_t j = x.size(); j-- > 0;)
      if (std::isfinite(x[j]) && std::isfinite(y[j])) {
        if (!got || x[j] > e.x)
          e = {x[j], y[j]}, got = true;
        return;
      }
  };
  take(t.cx, t.cy);
  take(t.gx, t.gy);
  return got;
}
// 本帧没画到的 label 的抽稀点丢掉
void thin_prune(PlotMemo &m) {
  std::erase_if(m.thin, [](const auto &kv) { return kv.second.frame != ImGui::GetFrameCount(); });
}
// 横轴 x 所在的日 (截到日轴内; dates 非空)
base::Ymd date_at(const std::vector<base::Ymd> &dates, double x) { return dates[static_cast<size_t>(std::clamp(day_at(x), 0L, static_cast<long>(dates.size()) - 1))]; }
// 现价十字 (同日内栏): 只显示一条线时, 其视野内末点; 读数 = 区间涨跌 (切片起点 = 1), 时刻 = 该点所在日. 无 → false
bool now_cross(const PlotFrame &pf, const std::vector<base::Ymd> &dates, kit::NowCross &c) {
  if (pf.lines.size() != 1)
    return false;
  const LinesSlice &s = *pf.lines.front();
  ImPlotPoint p;
  if (!end_point(pf.lim, s.size(), [&](size_t i) { return slice_pt(s, i); }, p))
    return false;
  char y[24];
  std::snprintf(y, sizeof(y), "%+.2f%%", 100.0 * (p.y - 1.0));
  c = {ImPlot::PlotToPixels(p), ImGui::ColorConvertFloat4ToU32(kit::tint(p.y, 1.0)), y, base::dash(date_at(dates, p.x))};
  return true;
}

// ---- NAV 主图例 (legend): 行 = 选中行 (名 = 线色), 列 = 净 | 夏普 | 毛 | 夏普 | 年换手 (因子 / 策略行的两条 = 有冲击 / 无冲击;
//      年化 / 夏普按线随区间, 年换手按行); 线格 = 开关 + 区间年化; 默认折起只留年换手 (ui.nav_lg_open; 点行头仍切整行), 展开才列净 / 毛与夏普;
//      悬停一行 = 联动 (ui.hover), 名格另出行的悬停提示; 返回矩阵框 ----
struct NavRow {
  const LinesRow *row;
  const LinesSlice *s[kPairLines];
  ImVec4 col[kPairLines];
  std::string lb[kPairLines]; // 各线 item label (须有可显示的名, 同 val_item; ###线 ID 定 ID)
};
ImRect nav_legend(TabLinesState &ui, const std::vector<NavRow> &rows) {
  static constexpr kit::LgCol kCols[] = {{kPairDefs[kTrade].name, kTrade, true}, {"夏普", -1, true}, {kPairDefs[kIdeal].name, kIdeal, true}, {"夏普", -1, true}, {"年换手"}};
  std::vector<kit::LgRow> lr;
  std::vector<kit::LgCell> cells;
  for (const NavRow &r : rows) {
    lr.push_back({r.row->cn.c_str(), ImGui::ColorConvertFloat4ToU32(r.col[kTrade])});
    for (int l = 0; l < kPairLines; ++l) {
      cells.push_back({base::fin("%+.1f%%", r.s[l]->ann), 0, {r.col[l], r.col[l]}});
      cells.push_back({base::fin("%+.2f", r.s[l]->sharpe)});
    }
    cells.push_back({base::fin("%.1f倍", r.row->line[kTrade]->turn)});
  }
  const kit::LgHover h = kit::legend("##nav_lg", lg_origin(), kCols, lr, cells, [&](int i, int l) {
    ImPlotItem *it = ImPlot::GetItem(rows[static_cast<size_t>(i)].lb[l].c_str()); // 本帧刚 Plot 过, 必在池里
    assert(it);
    return it; }, &ui.nav_lg_open);
  if (h.fold && ui.nav_lg_open)
    kit::tip("折起: 只留年换手");
  else if (h.fold)
    kit::tip("展开: 各线区间年化 (%s / %s) 与夏普", kPairDefs[kTrade].name, kPairDefs[kIdeal].name);
  else if (h.on && h.r < 0)
    kit::tip("%s线 区间年化", kPairDefs[h.t].name);
  else if (h.on && h.t < 0)
    row_tip(*rows[static_cast<size_t>(h.r)].row);
  if (h.row >= 0)
    ui.hover.plot = rows[static_cast<size_t>(h.row)].row->id;
  return h.box;
}

// NAV 主图显示的一条线: 行 + 切片 + 画出的段 (悬停找线) + 色 / 读数名
struct NavLine {
  const LinesRow *row;
  const LinesSlice *s;
  const Path24 *path;
  ImVec4 col;
  std::string name;
};
// 切片 s 在 x 处及之前的末点; 无 → s.size()
size_t slice_asof(const LinesSlice &s, double x) {
  const auto r = std::views::iota(size_t{0}, s.size());
  const size_t e = static_cast<size_t>(std::ranges::partition_point(r, [&](size_t i) { return s.x(i) <= x + 1e-9; }) - r.begin());
  return e == 0 ? s.size() : e - 1;
}
// 十字光标 (同日内栏): 竖线在 x (cross_x 吸附到分钟), 横线随鼠标;
//   提示 = 时刻 + 光标处区间涨跌 + 显示的各线该处 (及之前) 末点的区间涨跌 (高 → 低); 账户线 (首条) 另列区间盈亏 + 读数 (equity_tip);
//   dot = 鼠标近的成交点 (另列该档成交; nullptr = 无)
void nav_cross(const LinesDerived &d, const LinesView &v, const quote::Clock24 *ck, double x, const std::vector<NavLine> &on, const std::optional<std::string> &hot, const TradeDot *dot) {
  const std::vector<base::Ymd> &dates = d.dates();
  const ImPlotPoint m = ImPlot::GetPlotMousePos();
  ImPlot::SetNextLineStyle(kCrossLine, 1.0f);
  ImPlot::PlotInfLines("##nav_cx", &x, 1, ImPlotItemFlags_NoFit | ImPlotItemFlags_NoLegend);
  ImPlot::SetNextLineStyle(kCrossLine, 1.0f);
  ImPlot::PlotInfLines("##nav_cy", &m.y, 1, ImPlotInfLinesFlags(ImPlotInfLinesFlags_Horizontal) | ImPlotItemFlags_NoFit | ImPlotItemFlags_NoLegend);
  std::vector<std::pair<size_t, const NavLine *>> at;
  for (const NavLine &l : on)
    if (const size_t j = slice_asof(*l.s, x); j < l.s->size() && std::isfinite(l.s->y(j)))
      at.emplace_back(j, &l);
  std::sort(at.begin(), at.end(), [](const auto &a, const auto &b) { return a.second->s->y(a.first) > b.second->s->y(b.first); });
  const auto [dd, mn] = when_of(x, dates, ck);
  bool account = false; // 已列账户读数
  const auto account_tip = [&] {
    if (account || v.account.empty())
      return;
    const LinesSlice &as = v.slice[static_cast<size_t>(d.account())][kIdeal]; // 账户读数按理想线切片点
    const size_t i = slice_asof(as, x);
    if (i == as.size())
      return;
    assert(i < v.account.size());
    account = true;
    const double pnl = v.account[i].pnl - v.account[0].pnl;
    ImGui::SameLine();
    ImGui::TextDisabled("盈亏");
    ImGui::SameLine(0, 4);
    ImGui::TextColored(kit::tint(pnl, 0.0), "%s", base::money(pnl, true).c_str());
    ImGui::Indent();
    equity_tip(v.account[i]);
    ImGui::Unindent();
  };
  ImGui::BeginTooltip();
  if (dd)
    ImGui::TextUnformatted(ymd_hm(dd, mn).c_str());
  ImGui::TextDisabled("光标 %+.2f%%", 100.0 * (m.y - 1.0));
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->ChannelsSplit(2); // 0 = hot 行底色, 1 = 字
  dl->ChannelsSetCurrent(1);
  for (const auto &[j, l] : at) {
    const double y = l->s->y(j) - 1.0;
    ImGui::BeginGroup();
    ImGui::TextColored(l->col, "%s", l->name.c_str());
    ImGui::SameLine();
    ImGui::TextColored(kit::tint(y, 0.0), "%+.2f%%", 100.0 * y);
    if (l->row->ref.is(quote::kAccount))
      account_tip();
    ImGui::EndGroup();
    if (l->row->id != hot)
      continue;
    const float r = ImGui::GetWindowPos().x + ImGui::GetWindowWidth() - ImGui::GetStyle().WindowPadding.x; // 底色铺到 tooltip 右缘
    dl->ChannelsSetCurrent(0);
    dl->AddRectFilled(ImGui::GetItemRectMin(), ImVec2(std::max(r, ImGui::GetItemRectMax().x), ImGui::GetItemRectMax().y), ImGui::GetColorU32(ImGuiCol_HeaderHovered));
    dl->ChannelsSetCurrent(1);
  }
  dl->ChannelsMerge();
  if (dot) {
    ImGui::Separator();
    trade_tip(*dot->m);
  }
  ImGui::EndTooltip();
}

// 行 r 的日内形已有结论 (无行情键恒是; 本帧 f 的 Frame::covers): 未到时其线只有日线, 主图等它到了一次画成分钟线
bool minute_ready(const quote::Frame &f, const LinesRow &r) { return !r.ref.ok() || f.covers(r.ref, true); }

// NAV 主图画的行: 选中行 (pick: 画层序, 见 picks; 策略在最上层) 里日内形已有结论的 (minute_ready; 本帧 f)
std::vector<NavRow> nav_rows(const LinesDerived &d, const LinesView &v, const std::vector<int> &pick, const quote::Frame &f) {
  std::vector<NavRow> rows;
  for (const int i : pick)
    if (const LinesRow &row = d.row(i); minute_ready(f, row)) {
      NavRow x{&row, {}, {}, {}};
      for (int l = 0; l < kPairLines; ++l) {
        x.s[l] = &v.slice[static_cast<size_t>(i)][l];
        x.col[l] = row_color(d, i, l);
        x.lb[l] = row.cn + " " + pair_name(row, l) + "###" + line_id(row, l);
      }
      rows.push_back(std::move(x));
    }
  return rows;
}
// NAV 行 x 的线 l 本帧显示: 行刚选中 (ui.reveal) = 默认 (理想列显, 可成交列隐), 否则照 item 现状 (未建 = 显); setup 锁定前调
bool nav_shown(const TabLinesState &ui, const NavRow &x, int l) { return ui.reveal.contains(line_id(*x.row, l)) ? l != kTrade : shown_before(x.lb[l].c_str(), true); }

// ---- NAV 主图: 画 rows (nav_rows) 的两条线 + 图例矩阵 (最上层, nav_legend);
//      日内形未到的行 (minute_ready) 整行不画、不进图例, 到了一次画成分钟线;
//      行刚选中 → ui.reveal 强制回默认显隐一次 (理想列显, 可成交列隐);
//      悬停联动 (ui.hover): 显示的线里鼠标处最近的一条 → 其行 (鼠标在图例矩阵上不算), hot 行显示的线原宽白线画在最上, 图上悬停时其十字竖线处的读数点另标白圆点;
//      账户线上叠成交点 (trades: 30 分钟一档, 红 / 绿小圆点; 空 = 不叠);
//      十字光标 (nav_cross, 同日内栏; 鼠标在图例矩阵上不算): 各线读数 (hot 行底色亮) + 账户线的区间盈亏 / 前复权净资产 / 回撤 + 鼠标近的成交点 ----
void plot_nav(TabLinesState &ui, const LinesDerived &d, const LinesView &v, const std::vector<NavRow> &rows, PlotFrame &pf, const quote::Trades *trades) {
  ImRect &box = pf.memo.nav_box; // 上帧图例矩阵 (悬停找线避开)
  std::vector<NavLine> on;       // 显示的线
  for (const NavRow &x : rows)
    for (int l = 0; l < kPairLines; ++l) {
      const char *lb = x.lb[l].c_str();
      const bool shown = nav_shown(ui, x, l);
      if (ui.reveal.erase(line_id(*x.row, l)))
        ImPlot::HideNextItem(l == kTrade, ImPlotCond_Always);
      static const Path24 kNone; // 隐着的线不抽稀, 只登记 item (图例开关)
      const Path24 *th = &kNone;
      if (shown)
        th = plot_slice(pf, lb, *x.s[l], x.col[l], row_width(*x.row), 0, x.row->ref);
      else
        plot_path24(lb, kNone, x.col[l], row_width(*x.row));
      if (pf.item(lb)) {
        const ImU32 col = ImGui::ColorConvertFloat4ToU32(x.col[l]);
        std::string tag = x.row->tag + pair_tag(*x.row, l);
        if (ImPlotPoint e; std::isfinite(pf.now) && drawn_end(*th, e)) // 末点持平到此刻: 小字跟画出的末端 (锚在此刻那列), 不跟末笔成交
          pf.tags.push_back({ImPlot::PlotToPixels(e), col, std::move(tag)});
        else
          push_tag(pf.tags, pf.lim, *x.s[l], col, std::move(tag));
        pf.lines.push_back(x.s[l]);
        on.push_back({x.row, x.s[l], th, x.col[l], x.row->cn + pair_tag(*x.row, l)});
      }
    }
  const bool hover = ImPlot::IsPlotHovered() && !box.Contains(ImGui::GetMousePos());
  const int k = hover ? kit::near_path(on.size(), [&](size_t j) { return on[j].path->cx.size(); }, [&](size_t j, size_t i) { return ImPlotPoint(on[j].path->cx[i], on[j].path->cy[i]); }) : -1; // 显示的线 (抽稀后的彩段) 里离鼠标最近的
  if (k >= 0)
    ui.hover.plot = on[static_cast<size_t>(k)].row->id;
  const std::optional<std::string> &hot = ui.hover.hot();
  const bool cross = hover && !on.empty();
  const double cx = cross ? cross_x(ImPlot::GetPlotMousePos().x, d.dates().size(), pf.ck) : 0.0; // 十字竖线
  std::vector<ImPlotPoint> hot_pts;                                                              // hot 行显示的线在十字竖线处的读数点
  for (size_t j = 0; j < on.size(); ++j)
    if (on[j].row->id == hot) {
      char id[24];
      std::snprintf(id, sizeof(id), "##pf_hot%zu", j);
      plot_path24(id, *on[j].path, kit::kHotCol, row_width(*on[j].row), ImPlotItemFlags_NoLegend | ImPlotItemFlags_NoFit); // 同一份抽稀点
      if (const size_t i = cross ? slice_asof(*on[j].s, cx) : on[j].s->size(); i < on[j].s->size())
        hot_pts.push_back(slice_pt(*on[j].s, i));
    }
  std::vector<TradeDot> dots;
  const TradeDot *dot = nullptr; // 鼠标近的成交点
  if (const auto a = std::ranges::find_if(on, [](const NavLine &x) { return x.row->ref.is(quote::kAccount); }); trades && a != on.end()) {
    dots = trade_dots(*trades, d.dates(), a->s->size(), [&](size_t i) { return slice_pt(*a->s, i); });
    dot = plot_trade_dots(dots, true);
  }
  for (const ImPlotPoint &p : hot_pts)
    kit::hot_dot(p);
  if (cross)
    nav_cross(d, v, pf.ck, cx, on, hot, dot);
  box = nav_legend(ui, rows);
}

// ---- VAL / MARGIN 主图例 (legend; 对仗 Inspect 期限结构图例): 行 = 口集 vs 的口 (EP / BP / SP / CP / DY | 融资 / 融券),
//      列 = 当前收益率 (占比) | 当前倍数 (两融 = 余额) | N 年分位 | Band (两融 = 占比线 + Band, 两口单选) | 等值线 (两融无);
//      分位按低绿 → 高红着色; Band 色块 = band 渐变 (下 → 上); 悬停格 / 头 → 对应线高亮 (下帧) ----
enum ValLgCol : int { kLgBand,
                      kLgContour };
constexpr float kHiScale = 2.0f; // 图例悬停高亮: 线宽倍数 (等值线改用 kContourHotA)
constexpr float kContourHotA = 0.6f;
// 开关列 c 口 b 的 item label (Band / 等值线). 须有可显示的名: ImPlot 对无名 item 每帧强制 Show = true, 开关不住; 图本身 NoLegend, 名不显示
std::string val_item(int c, int b) {
  return std::string(kVal[b].name) + (c == kLgBand ? " Band###pf_band" : " 等值线###pf_contour") + std::to_string(b);
}

// 返回悬停 (r = 口集内第几口, t = ValLgCol) + 框 (悬停等值线避开)
kit::LgHover val_legend(const LinesView &v, int years, const ValSet &vs) {
  char yrs[24];
  std::snprintf(yrs, sizeof(yrs), "%d年分位", years);
  const bool mg = vs.margin();
  const kit::LgCol val_cols[] = {{"当前"}, {"倍数"}, {yrs}, {"Band", kLgBand}, {"等值线", kLgContour}};
  const kit::LgCol mg_cols[] = {{"当前"}, {"余额"}, {yrs}, {"Band", kLgBand}};
  const std::span<const kit::LgCol> cols = mg ? std::span<const kit::LgCol>(mg_cols) : std::span<const kit::LgCol>(val_cols);
  const ImU32 c_text = ImGui::GetColorU32(ImGuiCol_Text), c_dis = ImGui::GetColorU32(ImGuiCol_TextDisabled);
  const ImVec4 contour(kContourCol.x, kContourCol.y, kContourCol.z, 0.8f);
  std::vector<kit::LgRow> lr;
  std::vector<kit::LgCell> cells;
  for (int b = vs.lo; b < vs.hi; ++b) {
    const LinesBand &bd = v.band[b];
    char a[24] = "-", m[24] = "-", p[16] = "-";
    if (bd.ok) {
      fmt_val(b, bd.now, a, sizeof(a));
      if (mg && std::isfinite(bd.bal))
        std::snprintf(m, sizeof(m), "%s", yi_text(bd.bal).c_str());
      else if (!mg && bd.now > 0.0)
        std::snprintf(m, sizeof(m), "%s %.2f", kVal[b].inv, 1.0 / bd.now);
      std::snprintf(p, sizeof(p), "%3.0f%%", bd.pct);
    }
    const ImU32 ink = bd.ok ? c_text : c_dis;
    lr.push_back({kVal[b].name, c_text});
    cells.push_back({a, ink});
    cells.push_back({m, ink});
    cells.push_back({p, bd.ok ? ImGui::ColorConvertFloat4ToU32(kit::band_col(bd.pct / 100.0, 1.0f)) : c_dis});
    cells.push_back({{}, 0, {kit::band_col(0.0, 1.0f), kit::band_col(1.0, 1.0f)}});
    if (!mg)
      cells.push_back({{}, 0, {contour, contour}});
  }
  const kit::LgHover h = kit::legend(mg ? "##pf_margin_lg" : "##pf_val_lg", lg_origin(), cols, lr, cells, [&](int r, int c) {
    ImPlotItem *it = ImPlot::GetItem(val_item(c, vs.lo + r).c_str()); // 本帧刚 Plot 过, 必在池里
    assert(it);
    return it;
  });
  if (h.on && h.r >= 0 && h.t >= 0) {
    const int b = vs.lo + h.r;
    const std::vector<double> &lv = v.band[b].levels;
    if (h.t == kLgBand && mg)
      kit::tip("%s余额占比 + %d 年分位 Band", kVal[b].name, years);
    else if (h.t == kLgBand)
      kit::tip("%s %d 年分位 Band", kVal[b].name, years);
    else if (!lv.empty())
      kit::tip("%s 等值线: %s %.2f ~ %.2f 倍", kVal[b].name, kVal[b].inv, lv.front(), lv.back());
    else
      kit::tip("%s 等值线: 不可算", kVal[b].name);
  }
  return h;
}

// VAL 悬停等值线: 鼠标 x 处 (相邻两点插值) 各开着的口里离鼠标最近的一档, kContourHit px 内 → 高亮 (最上层) + 提示数据; 鼠标在图例矩阵上不算
void hover_contour(const LinesDerived &d, const LinesView &v, const bool *on, const ImRect &legend) {
  const double *bx = v.band_x.data();
  const size_t n = v.band_x.size();
  if (!ImPlot::IsPlotHovered() || legend.Contains(ImGui::GetMousePos()))
    return;
  const ImPlotPoint mp = ImPlot::GetPlotMousePos();
  const size_t j = static_cast<size_t>(std::upper_bound(bx, bx + n, mp.x) - bx);
  if (j == 0 || j >= n)
    return;
  const double t = (mp.x - bx[j - 1]) / (bx[j] - bx[j - 1]);
  const auto lerp = [&](double a, double c) { return a + (c - a) * t; };
  const float my = ImGui::GetMousePos().y;
  int hb = -1;
  double m = 0.0, hu = 0.0;
  float best = kContourHit;
  for (int b = 0; b < kPoolVals; ++b) {
    const std::vector<double> &u = v.band[b].unit;
    if (!on[b] || !std::isfinite(u[j - 1]) || !std::isfinite(u[j]))
      continue;
    const double uu = lerp(u[j - 1], u[j]);
    for (const double lv : v.band[b].levels)
      if (const float dy = std::abs(ImPlot::PlotToPixels(mp.x, uu * lv).y - my); dy < best)
        best = dy, hb = b, m = lv, hu = uu;
  }
  if (hb < 0)
    return;
  const double px = lerp(v.band_p[j - 1], v.band_p[j]), now = px / hu;
  ContourLine l{bx, v.band[hb].unit.data(), m};
  ImPlot::SetNextLineStyle(kContourHotCol, 1.5f);
  ImPlot::PlotLineG("##pf_contour_hot", contour_pt, &l, static_cast<int>(n), ImPlotItemFlags_NoFit | ImPlotItemFlags_NoLegend);
  const ValMeta &vm = kVal[hb];
  char y_line[24], y_now[24];
  fmt_val(hb, 1.0 / m, y_line, sizeof(y_line));
  fmt_val(hb, 1.0 / now, y_now, sizeof(y_now));
  kit::tip("%s 等值线: %s = %.2f 倍 (%s %s)\n"
           "• %s: 线上点位 %.3f, 指数 %.3f (%s %.2f 倍, %s %s)\n"
           "• 指数到该线 %+.1f%%",
           vm.name, vm.inv, m, vm.name, y_line, base::dash(date_at(d.dates(), bx[t < 0.5 ? j - 1 : j])).c_str(), hu * m, px, vm.inv, now, vm.name, y_now, 100.0 * (m / now - 1.0));
}

// VAL 等值线 (口集 vs 各口; 每档一条, 同口共一个 item, 首次默认关; 无档也登记): on[b] = 该口开着; hl = 上帧图例矩阵 (悬停的口高亮)
void plot_contours(const LinesView &v, const ValSet &vs, const kit::LgHover &hl, bool (&on)[kPoolVals]) {
  const double *bx = v.band_x.data();
  const int bn = static_cast<int>(v.band_x.size());
  for (int b = vs.lo; b < vs.hi; ++b) {
    const std::string lbs = val_item(kLgContour, b);
    const char *lb = lbs.c_str();
    const ImVec4 col(kContourCol.x, kContourCol.y, kContourCol.z, hl.at(b - vs.lo, kLgContour) ? kContourHotA : kContourCol.w);
    ImPlot::HideNextItem(true, ImPlotCond_Once);
    if (v.band[b].levels.empty())
      ImPlot::PlotLineG(lb, contour_pt, nullptr, 0, ImPlotItemFlags_NoFit);
    for (const double m : v.band[b].levels) {
      ContourLine l{bx, v.band[b].unit.data(), m};
      ImPlot::SetNextLineStyle(col, 1.0f);
      ImPlot::PlotLineG(lb, contour_pt, &l, bn, ImPlotItemFlags_NoFit);
    }
    const ImPlotItem *it = ImPlot::GetItem(lb);
    assert(it);
    on[b] = it->Show;
  }
}

// ---- VAL / MARGIN 主图 (同一件, 差异只在口集 set): 标的各口滚动 band (日末点; 填色 + valroll::kBandQ 条线共一个 item, 一键开关; 首次默认只开 ValSet::show)
//      + 标的理想线 (有分钟价则画到分钟) + 图例矩阵 (最上层) + 横向框选; 标的日内形未到 (minute_ready) 整图不画, 到了一次画成;
//      估值口集 (VAL): band 在价格空间; 价格线压顶 (常显, 线尾刻度 + 现价十字) + 各口绝对估值等值线 (悬停高亮);
//      两融口集 (MARGIN): 两轴 (余额不随价格走, 不换算成价格) — 右轴 Y2 = 价格背景淡线 (log 开关作用于它), 左轴 Y1 = 各口占比线 + 其 band (占比空间, 与 band 共一个 item),
//        两口单选 (主图例 Band 列切; ui.margin_on 记着); 线尾小字另加占比 (视野内末个可算点);
//      价格线 / 占比线 / 开着的 band 线各进各轴的 fit, band 填色 (到图顶 / 底) / 等值线不进 ----
constexpr float kMarginPxA = 0.35f;             // MARGIN 背景价格线的 alpha
constexpr const char *kBandPx = "##pf_band_px"; // 价格线的 item label (无名: 恒显示)
// 本帧进 fit 的线收进 y ([0] = Y1, [1] = Y2): 价格线 (VAL → Y1 / MARGIN → Y2) + 开着的口的 band 档线 (+ MARGIN 占比线; Y1); setup 锁定前调
void band_fit(const PlotFrame &pf, const LinesView &v, int pin, const ValSet &vs, FitY (&y)[2]) {
  y[vs.margin() ? 1 : 0].add(thin_path(pf, kBandPx, v.slice[static_cast<size_t>(pin)][kIdeal], {}).cy);
  for (int b = vs.lo; b < vs.hi; ++b)
    if (shown_before(val_item(kLgBand, b).c_str(), b == vs.show)) {
      for (const std::vector<double> &l : v.band[b].lines.y)
        y[0].add(l);
      if (vs.margin())
        y[0].add(v.band[b].ratio);
    }
}
void plot_band(TabLinesState &ui, const LinesDerived &d, const LinesView &v, int pin, PlotFrame &pf, ValSetId set) {
  kit::LgHover &hl = pf.memo.band_hl[set];
  const ValSet &vs = kValSets[set];
  const bool mg = vs.margin();
  const LinesSlice &sl = v.slice[static_cast<size_t>(pin)][kIdeal];
  const double *bx = v.band_x.data();
  const int bn = static_cast<int>(v.band_x.size());
  const auto band_item = [](int b) { // 本帧刚 Plot 过, 必在池里 (池会扩容: 用时现取)
    ImPlotItem *it = ImPlot::GetItem(val_item(kLgBand, b).c_str());
    assert(it);
    return it;
  };
  const auto price = [&] { // 价格线: VAL = 主线 (Y1), MARGIN = 背景淡线 (Y2)
    ImVec4 c = row_color(d, pin, kTrade);
    if (mg)
      c.w = kMarginPxA, ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
    plot_slice(pf, kBandPx, sl, c, mg ? 1.0f : 2.0f);
    if (pf.item(kBandPx)) {
      push_tag(pf.tags, pf.lim, sl, ImGui::ColorConvertFloat4ToU32(c), d.row(pin).tag);
      if (!mg) { // 现价十字 + 线尾刻度
        pf.lines.push_back(&sl);
        ImPlotPoint p;
        if (end_point(pf.lim, sl.size(), [&](size_t i) { return slice_pt(sl, i); }, p))
          for (const ValMark &m : kValMarks) {
            char t[16];
            std::snprintf(t, sizeof(t), "%+.0f%%", 100.0 * m.r);
            pf.marks.push_back({ImPlot::PlotToPixels(p.x, p.y * (1.0 + m.r)), ImGui::ColorConvertFloat4ToU32(kit::band_col(m.u, kBandTagA)), t});
          }
      }
    }
    if (mg)
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
  };
  if (mg)
    price();
  const ImVec4 ink = ImGui::GetStyleColorVec4(ImGuiCol_Text);
  for (int b = vs.lo; b < vs.hi; ++b) {
    const LinesBand &bd = v.band[b];
    const std::string lbs = val_item(kLgBand, b);
    const char *lb = lbs.c_str();
    const float hw = hl.at(b - vs.lo, kLgBand) ? kHiScale : 1.0f;
    if (b != vs.show)
      ImPlot::HideNextItem(true, ImPlotCond_Once);
    plot_band_lines(lb, bd.lines, bx, hw);
    if (!mg)
      continue;
    ImPlot::SetNextLineStyle(ink, 1.5f * hw);
    ImPlot::PlotLine(lb, bx, bd.ratio.data(), bn, ImPlotLineFlags_SkipNaN);
    if (!band_item(b)->Show)
      continue;
    for (size_t i = static_cast<size_t>(bn); i-- > 0;)
      if (bx[i] <= pf.lim.X.Max && std::isfinite(bd.ratio[i])) {
        if (bx[i] >= pf.lim.X.Min)
          pf.tags.push_back({ImPlot::PlotToPixels(bx[i], bd.ratio[i]), ImGui::ColorConvertFloat4ToU32(ink), std::string(kVal[b].name) + "占比"});
        break;
      }
  }
  if (!mg) {
    bool on[kPoolVals] = {};
    plot_contours(v, vs, hl, on);
    price();
    hover_contour(d, v, on, hl.box);
  }
  hl = val_legend(v, ui.band_years, vs);
  if (mg) { // 两口单选: 图例刚点开另一口 → 换到它 (原口隐); 都关 → −1
    int pick = -1;
    for (int b = vs.lo; b < vs.hi; ++b)
      if (band_item(b)->Show && (pick < 0 || pick == ui.margin_on))
        pick = b;
    for (int b = vs.lo; b < vs.hi; ++b)
      band_item(b)->Show = b == pick;
    ui.margin_on = pick;
  }
}

} // namespace

void plot_band_lines(const char *lb, const BandLines &bd, const double *x, float hw) {
  for (const auto &[i0, i1] : bd.segs) {
    const int n = i1 - i0;
    const double *xs = x + i0;
    for (int c = 0; c <= rule::valroll::kBandQ; ++c) {
      ImPlot::SetNextFillStyle(kit::band_col(static_cast<double>(c) / rule::valroll::kBandQ, 1.0f), kBandFillA);
      if (c == 0)
        ImPlot::PlotShaded(lb, xs, bd.y[0].data() + i0, n, -HUGE_VAL, ImPlotItemFlags_NoFit);
      else if (c == rule::valroll::kBandQ)
        ImPlot::PlotShaded(lb, xs, bd.y[rule::valroll::kBandQ - 1].data() + i0, n, HUGE_VAL, ImPlotItemFlags_NoFit);
      else
        ImPlot::PlotShaded(lb, xs, bd.y[c - 1].data() + i0, bd.y[c].data() + i0, n, ImPlotItemFlags_NoFit);
    }
  }
  for (int j = 0; j < rule::valroll::kBandQ; ++j) {
    ImPlot::SetNextLineStyle(kit::band_col((j + 0.5) / rule::valroll::kBandQ, kBandLineA), (j == rule::valroll::kBandQ / 2 ? 1.5f : 1.0f) * hw);
    ImPlot::PlotLine(lb, x, bd.y[j].data(), static_cast<int>(bd.size()), ImPlotLineFlags_SkipNaN);
  }
}

void settle_lines_range(LinesRange &range, const std::vector<base::Ymd> &dates) {
  if (const size_t D = dates.size(); D > 0) {
    const kit::DayAxis ax = day_axis(dates);
    range.settle({day_edge(0), day_edge(D), day_edge(0), day_edge(D), kSlots, kSlots, kEdge, &ax});
  }
}

LinesRange default_lines_range(int page, const std::vector<base::Ymd> &dates) {
  const int D = static_cast<int>(dates.size());
  const SpanId s = kPageDefs[page].span;
  LinesRange o;
  o.uncover(D > 0 && s != kSpanAll ? span_d0(dates, kSpanDefs[s]) : 0, D, lines_edge);
  return o;
}

// ---- 主图: NAV (plot_nav) ↔ VAL / MARGIN (plot_band; MARGIN = 左轴占比 + 右轴价格) 同一框: 贴边 (窄内边距, 不标轴名); y 恒贴合本帧显示的线 + 留白 (FitY, 各轴各留);
//      x = 区间 (交互 = 区间的视野 (LinesRange), 吸附到整日: 框选 / 平移 / 钉右端滚轮缩放 (一格 = 左端走到所见日 / 周 / 月 / 年刻度的相邻一个) / 双击回全段, 图例矩阵上不起框选;
//      帧首落定, 见 settle_lines_range); x 右端留出线尾小字 / 刻度 / 十字标签; 两轴范围都在画线前定 (当帧即对);
//      左上角 = 区间档位条 (span_bar) + 其下图例矩阵 ----
void render_lines_plot(const LinesCtx &c, const ImVec2 &size) {
  TabLinesState &ui = c.ui;
  const LinesDerived &d = c.d;
  const std::vector<base::Ymd> &dates = d.dates();
  const LinesView &v = c.v;
  const int page = c.page, pin = c.pin;
  const app::MarketHub &mk = c.mk;
  const quote::Frame &fr = mk.now();
  const quote::Trades *trades = ui.trades && c.account ? c.account->trades[quote::kBinDay].get() : nullptr;
  const ValSetId vals = c.pd.vals();
  const bool nav = c.pd.nav(), mg = vals == kSetMargin;
  LinesRange &range = ui.range[page];
  const kit::DayRange rg = range.bar;                             // 视图所切的区间
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(2, 2)); // 贴边: 图区让给线
  ImPlot::PushStyleVar(ImPlotStyleVar_LabelPadding, ImVec2(2, 1));
  const std::vector<int> pick = nav ? picks(ui, page, d) : pin >= 0 ? std::vector<int>{pin}
                                                                    : std::vector<int>{}; // 主图画的行
  std::vector<quote::Ref> waits;                                                          // 在等日内形的行情键
  for (const int i : pick)
    if (const LinesRow &r = d.row(i); !minute_ready(fr, r))
      waits.push_back(r.ref);
  const bool wait = !waits.empty(); // 有线在等日内形
  if (ImPlot::BeginPlot(nav ? "##portfolio" : mg ? "##pf_margin"
                                                 : "##pf_val",
                        size, ImPlotFlags_NoLegend | ImPlotFlags_NoBoxSelect | ImPlotFlags_NoMenus)) {
    constexpr ImPlotAxisFlags kLock = ImPlotAxisFlags_Lock;                           // 轴范围只由本帧设 (ImPlot 自带的拖动 / 滚轮不起)
    ImPlot::SetupAxes(nullptr, nullptr, kLock, kLock | ImPlotAxisFlags_NoTickLabels); // 左轴刻度字标在图内左侧 (不占轴旁一列: 图区左缘不随刻度字宽变)
    kit::DayAxis ax = day_axis(dates);
    kit::setup_day_axis(ax);
    const quote::Clock24 *ck = nav ? ui.clock.of(dates, kClockDefs[ui.overlay.clock].fold) : nullptr; // NAV: 横轴按墙钟变换 (与日内栏同一开关)
    if (ck)
      ImPlot::SetupAxisScale(ImAxis_X1, quote::Clock24::fwd, quote::Clock24::inv, const_cast<quote::Clock24 *>(ck));
    const ImAxis px = mg ? ImAxis_Y2 : ImAxis_Y1; // 价格 / 净值所在的 y 轴 (log 开关作用于它)
    if (mg) {                                     // 左轴 = 占比 (%, 按在画的口的小数位), 右轴 = 价格
      char f[16];
      std::snprintf(f, sizeof(f), "%%.%df%%%%", ui.margin_on >= 0 ? kVal[ui.margin_on].prec : 2);
      ImPlot::SetupAxisFormat(ImAxis_Y1, f);
      ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_AuxDefault | kLock);
    }
    if (ui.log_y)
      ImPlot::SetupAxisScale(px, ImPlotScale_Log10);
    if (!ui.plot)
      ui.plot = std::make_shared<PlotMemo>();
    PlotFrame pf{.memo = *ui.plot, .w = ui.plot->w > 0.0f ? ui.plot->w : size.x, .view = ui.view.gen, .ck = ck, .f = fr};
    if (ck && rg.d1 == static_cast<int>(dates.size()))
      pf.now = quote::wall_live();
    const std::vector<NavRow> rows = nav ? nav_rows(d, v, pick, fr) : std::vector<NavRow>{};
    // 轴范围 (setup 锁定前定, 本帧画线即按它):
    //   x = 区间, 右端再扩一段: 区间末点 (24h 且含末日 = 此刻) 右侧留出线尾小字 / 刻度 + 十字标签的宽度 (上帧量的 memo.room), 按显示轴 (墙钟折叠后) 算像素;
    //   y = 本帧显示的进 fit 的线 (NAV 各线 / band_fit) + 留白, 各轴各留
    if (rg.d1 > rg.d0) {
      const double x0 = slot_x(static_cast<size_t>(rg.d0), 0), x1 = std::isfinite(pf.now) ? ck->axis(pf.now) : slot_x(static_cast<size_t>(rg.d1), 0);
      const float tw = pf.memo.room, W = pf.w;
      double xr = x1;
      if (W > 2.0f * tw && ck) {
        const double u0 = ck->disp(ck->wall(x0)), u1 = ck->disp(ck->wall(x1));
        xr = ck->axis(ck->undisp(u1 + (u1 - u0) * tw / (W - tw)));
      } else if (W > 2.0f * tw) {
        xr = x1 + (x1 - x0) * tw / (W - tw);
      }
      ImPlot::SetupAxisLimits(ImAxis_X1, x0, xr, ImPlotCond_Always);
    }
    FitY fy[2] = {{.log = ui.log_y && !mg}, {.log = ui.log_y}}; // [Y1, Y2]
    for (const NavRow &x : rows)
      for (int l = 0; l < kPairLines; ++l)
        if (nav_shown(ui, x, l))
          fy[0].add(thin_path(pf, x.lb[l].c_str(), *x.s[l], x.row->ref).cy);
    if (!nav && pin >= 0 && !wait)
      band_fit(pf, v, pin, kValSets[vals], fy);
    fy[0].setup(ImAxis_Y1);
    if (mg)
      fy[1].setup(ImAxis_Y2);
    pf.lim = ImPlot::GetPlotLimits(); // 锁 setup
    pf.memo.w = ImPlot::GetPlotSize().x;
    if (ck) // 24h: 开着的时段的竞价 / 休 / 常规段竖条底色 (视野够窄才画), 压在线下
      plot_sessions24(*ck, overlay_shade(ui.overlay));
    if (nav)
      plot_nav(ui, d, v, rows, pf, trades);
    else if (pin >= 0 && !wait)
      plot_band(ui, d, v, pin, pf, vals);
    range.track(!(nav ? pf.memo.nav_box : pf.memo.band_hl[vals].box).Contains(ImGui::GetMousePos()));
    if (wait)
      kit::plot_hint(mk.wait(waits).c_str());
    thin_prune(pf.memo);
    kit::NowCross cross{};
    const bool crossed = now_cross(pf, dates, cross);
    const float cw = crossed ? kit::now_cross_width(cross, kTagScale) + kit::kTagGap : 0.0f; // 十字右壁标签占的宽 (小字 / 刻度让开)
    // 下帧 x 右端的留白: NAV 留固定像素宽 kTagRoom + 线尾短横 (不随标签 / 缩放变 ⇒ 各线末点锚在同一像素列); VAL / MARGIN 按标签 / 刻度取宽者; 再加十字标签
    pf.memo.room = nav || !pf.tags.empty() ? (nav ? ImGui::GetFontSize() * kTagScale * kTagRoom + kEndTick + kit::kTagGap : std::max(kit::end_tags_width(pf.tags, kTagScale), marks_width(pf.marks))) + cw : 0.0f;
    kit::y_ticks_inside(ImAxis_Y1, 0, true);
    kit::draw_end_tags(pf.tags, kTagScale, tags_right() - cw, nav ? kEndTick : 0.0f);
    draw_marks(pf.marks, tags_right() - cw);
    if (crossed)
      kit::draw_now_cross(cross, kTagScale, tags_right());
    const ImVec2 corner = ImPlot::GetPlotPos();
    ImPlot::EndPlot();
    const ImVec2 next = ImGui::GetCursorScreenPos(); // 档位条叠在图上 (图之后提交, 抢得到悬停), 画完光标回图下
    ImGui::SetCursorScreenPos(ImVec2(corner.x + kBarPad, corner.y + kBarPad));
    span_bar(range, dates);
    ImGui::SetCursorScreenPos(next);
  }
  ImPlot::PopStyleVar(2);
}

// ---- 区间条 (range_bar): 底线 = 全段组合 (有冲击) / VAL 标的理想线 (价格指数 / 后复权收盘), 只画日末视图; 主图的视野交互同改它 (任意日) ----
void render_lines_range(const LinesCtx &c, const ImVec2 &size) {
  const LinesDerived &d = c.d;
  const int pin = c.pin;
  const bool nav = c.pd.nav();
  const Line none;
  const Line &rc = nav ? *d.row(d.group[kGroupStrat][0]).line[kTrade] : pin >= 0 ? *d.row(pin).line[kIdeal]
                                                                                 : none;
  kit::range_plot("##pf_range", c.ui.range[c.page], d.dates(), static_cast<double>(kSlots), lines_edge, size, c.ui.log_y, [&] {
    ImPlot::SetNextLineStyle(nav || pin < 0 ? kit::kStratCol : row_color(d, pin, kTrade), 1.0f);
    ImPlot::PlotLineG("##pf_range_line", day_end_pt, const_cast<Line *>(&rc), static_cast<int>(rc.e.size()));
  });
}

} // namespace market::gui::detail