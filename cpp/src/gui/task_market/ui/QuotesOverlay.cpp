// 行情图的叠加图两种 (涨跌幅 = NAV 日内栏 / 累计净流入 = FLOW 页; 同一入口 RenderOverlay, 差异只在 kOverlayDefs) + 线上的成交点 — 见 QuotesPanel.hpp
#include "gui/task_market/ui/QuotesCommon.hpp"
#include "gui/util/Chart.hpp" // kUp / kDn / tint / button_bar / EndTag / NowCross
#include "gui/util/HoverSync.hpp"
#include "gui/util/Stage.hpp"
#include "gui/util/Tip.hpp"
#include "shared/Basket.hpp" // 0 轴净流入柱的默认标的 (全A.等)

#include "imgui.h"
#include "implot.h"
#include "implot_internal.h"

#include <algorithm>
#include <cassert>
#include <cfloat>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Market {

namespace {

constexpr const char *kFlowUnitName[] = {"占比", "金额"};
constexpr ImVec4 kGridTag(0.62f, 0.62f, 0.62f, 0.8f); // 叠加图横网格的内标小字
constexpr float kGridPx = 28.f;                       // 叠加图横网格约每格像素
constexpr float kDotMin = 2.5f, kDotMax = 4.5f;       // 成交点三角的半边长 [px]: 买卖总额 0 → 图内最大 (按平方根)
constexpr float kEstA = 0.35f;                        // 叠加图估值段的 alpha (乘线色)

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
ImVec2 plot_overlay(const std::vector<Overlay> &ls, const std::vector<misc::Ymd> &days, const Clock24 *ck, bool slots, const MktSet &shade, const MktSet &lane,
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
      const int n = static_cast<int>(l.x.size());
      ImGui::PushID(static_cast<int>(i));
      if (!l.ey.empty()) {
        ImPlot::SetNextLineStyle(ImVec4(l.col.x, l.col.y, l.col.z, l.col.w * kEstA), 1.5f);
        ImPlot::PlotLine("##e", l.x.data(), l.ey.data(), n);
      }
      ImPlot::SetNextLineStyle(l.col, 1.5f);
      if (n == 1) // 只一点 (竞价根 / 首根) 连不成线: 画点
        ImPlot::SetNextMarkerStyle(ImPlotMarker_Circle, 3.f, l.col, IMPLOT_AUTO, l.col);
      ImPlot::PlotLine("##l", l.cx.data(), l.cy.data(), static_cast<int>(l.cx.size()));
      if (!l.gx.empty()) {
        ImPlot::SetNextLineStyle(kShut, 1.5f);
        ImPlot::PlotLine("##g", l.gx.data(), l.gy.data(), static_cast<int>(l.gx.size()));
      }
      ImGui::PopID();
    }
    const int k = near_path(ls.size(), [&](size_t i) { return ls[i].x.size(); }, [&](size_t i, size_t j) { return ImPlotPoint(ls[i].x[j], ls[i].y[j]); }); // 像素距离: 吸附灵敏度不随缩放变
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
        char y[24];
        std::snprintf(y, sizeof(y), "%+.2f%%", one->y.back());
        const auto [dd, mn] = when_of(one->now, days, ck);
        const std::string x = (nd > 1 || ck) && dd ? md_hm(dd, mn) : hm(mn); // 只一日: 只标时刻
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
        ImGui::TextUnformatted(md_hm(dd, mn).c_str());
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

// 叠加图首行 (图上方单列一行, 首行字号 BarFont + 紧凑按钮): bars() 画各按钮 / 下拉, 行尾状态行
template <class Tools>
void overlay_head(const Frame &f, const Tools &bars) {
  BarFont font;
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(4, 1));
  bars();
  status_line(f, true);
  ImGui::PopStyleVar();
}
// 图内左上角 (corner; < 0 = 图没起来) 的提示 (hint 非空): 只经绘制列表画字, 不动光标 (不撑大窗口)
void overlay_hint(const ImVec2 &corner, const char *hint) {
  if (corner.x < 0 || !hint)
    return;
  ImGui::GetWindowDrawList()->AddText(ImVec2(corner.x + 4, corner.y + 4), ImGui::GetColorU32(ImGuiCol_TextDisabled), hint);
}

// 涨跌幅: y = 收对本条在日轴内首日前收的涨跌幅 [%] (收盘线, 缺口的估值照收作估值点, 无估值的缺口处插 NaN 断开); 只一条另带现价十字; 账户线同步算前复权净资产与窗内回撤
bool pct_line(const OverlayCtx &cx, const OverlayPick &p, const Source &src, Overlay &l) {
  PlotBars s;
  intra_bars(src, cx.ax.days, s, true);
  if (s.bars.empty() || !(s.bars.front().ref > 0))
    return false;
  const double base = s.bars.front().ref;
  l.open.assign(cx.ax.days.size(), kNaN);
  const auto pct = [&](double v) { return (v / base - 1.0) * 100.0; };
  if (cx.one) {
    const Candle &e = s.bars.back();
    l.cross = true;
    l.chg = e.ref > 0 ? (e.close / e.ref - 1.0) * 100.0 : 0.0;
    l.now = s.x.back();
  }
  const Equity *eq = p.ref.is(kAccount) ? cx.f.view->extra.account.get() : nullptr;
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
  const double unit = cx.ax.unit == 0 ? flow_ref(src) / 100.0 : 1e8;
  if (!(unit > 0))
    return false;
  double net = 0;
  bool cut = false; // 到了首个缺口 (其后的累计不可知)
  l.open.assign(cx.ax.days.size(), kNaN);
  src.each_day(cx.ax.days, [&](size_t k, size_t, const Bars &b) {
    if (!cut)
      l.open[k] = net / unit; // 当日起点 = 前一日末的累计
    for (size_t j = 0; j < static_cast<size_t>(kSlots) && !cut; ++j) {
      cut = b.hole[j];
      if (!cut && flow_slot(b, j, cx.ax.ends)) {
        net += b.net[j];
        l.x.push_back(static_cast<double>(k * kSlots + j));
        l.y.push_back(net / unit);
      }
    }
  });
  return !l.x.empty();
}
// ---- 墙钟横轴 (涨跌幅图, OverlayAxis::wall): 横轴按墙钟变换 (Clock24; 按日内横轴折叠), 线照在 A 股钟上 ----
// 本图的线 → 24h: 休市 / 隔夜 / 午休处持平到下一点前一分 (Foreign.hpp hold24; est / acct 随源点下标逐点同步)
void hold_line(const Clock24 &ck, Overlay &l) {
  Line24 h = hold24(ck, l.x, l.y, {}, {}, wall_live());
  std::vector<bool> est;
  std::vector<EquityPt> acct;
  for (const size_t j : h.src) {
    est.push_back(!l.est.empty() && l.est[j]);
    if (!l.acct.empty())
      acct.push_back(l.acct[j]);
  }
  l.x = std::move(h.x), l.y = std::move(h.y), l.gray = std::move(h.gray), l.est = std::move(est), l.acct = std::move(acct);
}
// 外盘一条 → 24h: 源的原始根 (Foreign.hpp raw24; 墙钟自日轴起点 = 首日前一日 15:00 起到末根): y 口径同 pct_line (对日轴起点的价)
bool raw_line(const OverlayCtx &cx, const Source &src, const Clock24 &ck, Overlay &l) {
  const Line24 r = raw24(ck, src, ck.wall(-0.5), wall_live());
  if (r.size() == 0 || !(r.y.front() > 0))
    return false;
  const double base = r.y.front();
  l.open.assign(cx.ax.days.size(), kNaN);
  for (size_t j = 0; j < r.size(); ++j) {
    const double y = (r.y[j] / base - 1.0) * 100.0;
    if (const double k = std::floor((r.x[j] + 0.5) / kSlots); k >= 0 && k < static_cast<double>(cx.ax.days.size()) && std::isnan(l.open[static_cast<size_t>(k)]))
      l.open[static_cast<size_t>(k)] = j > 0 ? l.y.back() : y; // 该日起点 (前一点) 的值
    l.x.push_back(r.x[j]), l.y.push_back(y);
  }
  l.gray = r.gray;
  if (cx.one)
    l.cross = true, l.chg = l.y.back(), l.now = l.x.back();
  return true;
}

// ---- 叠加图首行 (图上方单列一行, 不压图): 单选 = 一排紧凑按钮 (日数 / 横轴), 多选 = 下拉逐项勾 (时段), 资金流单位 = 下拉单选 ----
// 下拉单选: 预览 = 头 + 选中项 (宽按最长项定, 不随选中跳); 改了 → true
bool combo1(const char *id, const char *head, const char *const names[], int n, int &cur) {
  float w = 0;
  for (int i = 0; i < n; ++i)
    w = std::max(w, ImGui::CalcTextSize((std::string(head) + " " + names[i]).c_str()).x);
  ImGui::SetNextItemWidth(w + ImGui::GetFrameHeight() + 2.f * ImGui::GetStyle().FramePadding.x);
  bool changed = false;
  if (ImGui::BeginCombo(id, (std::string(head) + " " + names[cur]).c_str())) {
    for (int i = 0; i < n; ++i)
      if (ImGui::Selectable(names[i], i == cur))
        changed = cur != i, cur = i;
    ImGui::EndCombo();
  }
  return changed;
}

// 涨跌幅图的工具 (接在日数按钮后; NAV 主图 / 日内栏 / 右表走势列同一份): 横轴 = 单选按钮 (墙钟按该套的交易时段铺, 其余折叠; 默认按此刻所在时段, 选中由无到有外盘自动换墙钟系);
//   时段 = 多选表: 横条 (日内栏下方; 选中各条所属的市场恒有, 余可另开) / 底色 (竖条, 只在有横条的市场; 视野 ≤ kSessionDays 天才画)
void intra_tools(OverlayState &st) {
  ImGui::SameLine(0, 8);
  ImGui::BeginGroup();
  ImGui::PushID("##clock");
  button_bar(kClockDefs, st.clock);
  ImGui::PopID();
  ImGui::EndGroup();
  if (ImGui::IsItemHovered())
    tip("日内横轴按哪套交易时段铺, 其余时段折叠 (默认按此刻所在时段)");
  ImGui::SameLine(0, 6);
  const MktSet lane = OverlayLanes(st);
  std::string pv = "时段";
  for (int m = 0; m < kMkts; ++m)
    if (lane[static_cast<size_t>(m)])
      pv += std::string(" ") + kMktDefs[m].name;
  ImGui::SetNextItemWidth(ImGui::CalcTextSize(pv.c_str()).x + ImGui::GetFrameHeight() + 2.f * ImGui::GetStyle().FramePadding.x);
  if (ImGui::BeginCombo("##lanes", pv.c_str(), ImGuiComboFlags_HeightLarge)) {
    if (ImGui::BeginTable("##lane_tab", 3, ImGuiTableFlags_SizingFixedFit)) {
      ImGui::TableSetupColumn("市场");
      ImGui::TableSetupColumn("横条");
      ImGui::TableSetupColumn("底色");
      ImGui::TableHeadersRow();
      for (int m = 0; m < kMkts; ++m) {
        ImGui::PushID(m);
        const size_t i = static_cast<size_t>(m);
        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::TextUnformatted(kMktDefs[m].name);
        ImGui::TableNextColumn();
        bool on = lane[i];
        ImGui::BeginDisabled(st.picked[i]); // 选中各条所属的市场恒有
        if (ImGui::Checkbox("##lane", &on))
          st.lane[i] = on;
        ImGui::EndDisabled();
        ImGui::TableNextColumn();
        ImGui::BeginDisabled(!lane[i]);
        ImGui::Checkbox("##shade", &st.shade[i]);
        ImGui::EndDisabled();
        ImGui::PopID();
      }
      ImGui::EndTable();
    }
    ImGui::EndCombo();
  }
  if (ImGui::IsItemHovered())
    tip("时段横条 (选中各条所属的市场恒有, 余可另开) / 竖条底色 (视野 ≤ %d 天才画)", kSessionDays);
}
// 资金流的工具 (接在日数按钮后): 单位 = 单选 占比 / 金额; 开收盘 = 计入首根 09:31 (含开盘竞价) / 末根 15:00 (收盘竞价) (图与右表同一开关, 口径见 kPageDefs FLOW)
void flow_tools(OverlayState &st) {
  ImGui::SameLine(0, 6);
  combo1("##unit", "单位", kFlowUnitName, 2, st.flow_unit);
  ImGui::SameLine(0, 6);
  ImGui::Checkbox("开收盘", &st.flow_ends);
  if (ImGui::IsItemHovered())
    ImGui::SetTooltip("计入开盘 / 收盘竞价");
}

// 叠加图表 [OverlayKind]: 两种的一切差异 (y 单位随口径, 见 OverlayAxis::suffix)
struct OverlayDef {
  const char *id;
  bool net;                                                                         // 0 轴叠净流入柱
  bool (*line)(const OverlayCtx &, const OverlayPick &, const Source &, Overlay &); // 一条 (false = 不画)
  void (*tools)(OverlayState &);                                                    // 档位条之后的工具
};
constexpr OverlayDef kOverlayDefs[kOverlays] = {
    {"intraday", true, pct_line, intra_tools},
    {"flow", false, flow_line, flow_tools},
};
// 一条的画法的段 (Overlay::ry / ey / gx / gy; 叠加图建线时一次定)
void segs(Overlay &l) {
  const size_t n = l.x.size();
  if (std::ranges::find(l.est, true) != l.est.end()) {
    l.ry = l.y, l.ey.assign(n, kNaN);
    for (size_t j = 0; j < n; ++j)
      if (l.est[j]) {
        l.ry[j] = kNaN;
        for (size_t t = j ? j - 1 : 0; t <= std::min(j + 1, n - 1); ++t)
          l.ey[t] = l.y[t];
      }
  }
  gray24(l.x, l.y, l.gray, -HUGE_VAL, HUGE_VAL, l.gx, l.gy);
  live24(l.x, l.ry.empty() ? l.y : l.ry, l.gray, l.cx, l.cy);
}

} // namespace

// 一条的线 (叠加图 / 走势格同一核): A 股钟 = 本图的线; 墙钟 (ck 非空) = Line24 的两个来处: 外盘 raw_line (源的原始根) ⇄ 其余 本图的线 + hold_line; false = 不画
//   (外盘只画合成分钟: 其日挂本所的轴, 日轴的日可以全无其根, 如只看明天 / 周末)
bool overlay_path(const OverlayCtx &cx, const OverlayPick &p, const Source &src, const Clock24 *ck, Overlay &l) {
  if (src.ref.is(kForeign)) // 外盘的分钟挂本所的轴: 只在墙钟上画原始根 (资金流无外盘)
    return ck && raw_line(cx, src, *ck, l);
  if (!kOverlayDefs[cx.ax.kind].line(cx, p, src, l))
    return false;
  if (ck)
    hold_line(*ck, l);
  return true;
}

// 叠加图的线: 键 = 口径 + 各条的源 (末项 = 0 轴净流入柱的源; 持着所读的存储) + 选中
struct OverlayKey {
  OverlayAxis ax;
  std::vector<Source> src;
  std::vector<OverlayPick> picks;
  bool operator==(const OverlayKey &) const = default;
};
struct OverlayData {
  std::optional<Clock24> ck; // 墙钟横轴变换 (涨跌幅图; 按横轴所铺市场折叠, 日轴 + 前后一日)
  std::vector<Overlay> ls;
  NetBars net;
};
struct OverlayCache : Stage<OverlayKey, OverlayData> {};

int RenderOverlay(OverlayKind kind, QuoteHub &mk, OverlayState &st, const std::vector<OverlayPick> &picks, int hot) {
  const OverlayDef &def = kOverlayDefs[kind];
  // 涨跌幅图的横轴默认按此刻所在的时段 (A 股 09:15–15:00 → A 股 / 美股开盘竞价至收盘竞价 → 美股 / 都不在 → 24h): 首次用到时定;
  //   选中由无外盘到有外盘: 横轴还在 A 股 → 换成墙钟系 (美股时段 → 美股, 否则 24h), 竖条底色按此刻所在的时段开; 之后照手动
  if (kind == kOverlayIntra) {
    const MktSet in = mkts_now();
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
    st.picked.fill(false);
    for (const OverlayPick &p : picks)
      if (const int m = MktOf(p.ref); m >= 0)
        st.picked[static_cast<size_t>(m)] = true;
  }
  const OverlayAxis ax = OverlayAxisOf(kind, mk, st);
  const Ref all_eq{kBasket, static_cast<uint32_t>(basket_table().at_pool(kBasketBase))};
  const bool one = picks.size() == 1;
  const bool net = def.net && ax.clock == kClockA; // 0 轴净流入柱只 A 股横轴画 (资金流只有 A 股有)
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
  OverlayKey key{.ax = ax, .picks = picks};
  for (const Ref &r : refs)
    key.src.push_back(f.of(r));
  const std::vector<Source> &srcs = key.src;
  if (!st.cache[kind])
    st.cache[kind] = std::make_shared<OverlayCache>();
  st.cache[kind]->update(key, [&](OverlayData &c) {
    c.ck.reset();
    if (ax.wall() && !ax.days.empty())
      c.ck.emplace(ax.days, ax.fold());
    const OverlayCtx cx{f, ax, one};
    c.ls.clear();
    for (size_t i = 0; i < picks.size(); ++i) {
      const OverlayPick &p = picks[i];
      Overlay l{.pick = i, .name = p.name, .col = ImGui::ColorConvertU32ToFloat4(p.col)};
      if (overlay_path(cx, p, srcs[i], c.ck ? &*c.ck : nullptr, l)) {
        if (p.trades)
          l.dots = TradeDots(*p.trades, ax.days, l.x.size(), [&](size_t j) { return ImPlotPoint(l.x[j], l.y[j]); });
        segs(l);
        c.ls.push_back(std::move(l));
      }
    }
    c.net = net ? net_bars(srcs.back(), one ? picks.front().name : basket_table().name(all_eq.key), ax.days) : NetBars{};
  });
  const OverlayData &c = st.cache[kind]->val;
  char note[256];
  const bool gap = coverage(*f.view, f.live.get(), note, sizeof(note));
  const std::string wait = mk.wait(refs);
  ImGui::PushID(def.id);
  overlay_head(f, [&] {
    ImGui::PushID("##span");
    button_bar(kIntraSpans, st.span[kind]);
    ImGui::PopID();
    def.tools(st);
  });
  int near = -1;
  const ImVec2 corner = plot_overlay(c.ls, ax.days, c.ck ? &*c.ck : nullptr, ax.clock == kClockA, OverlayShade(st), OverlayLanes(st), ImGui::GetContentRegionAvail(), ax.suffix(), hot, near,
                                     net ? &c.net : nullptr);
  overlay_hint(corner, picks.empty() ? "在右表选指数 / 行业 / 概念行或其成分股" : !wait.empty() ? wait.c_str()
                                                                              : gap             ? note
                                                                                                : nullptr);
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
  ImGui::Text("成交 %s–%s · 买 %s / 卖 %s", md_hm(m.date, slot_label(m.slot) - 1).c_str(), hm(slot_label(m.slot + m.span - 1)).c_str(),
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

OverlayAxis OverlayAxisOf(OverlayKind kind, const QuoteHub &mk, const OverlayState &st) {
  OverlayAxis a{.kind = kind};
  if (a.wall())
    a.clock = st.clock;
  else
    a.unit = st.flow_unit, a.ends = st.flow_ends;
  if (a.clock == kClockA) { // A 股横轴 = A 股交易日
    a.days = IntraDays(mk, st.span[kind]);
    return a;
  }
  // 美股 / 24h: 自然日轴 (一周 7 天都当交易日, 时段照画, 无根处持平); 一个 24h 天止于当日 15:00 ⇒ 过了今天 15:00, 末日 = 明天 (今晚的外盘夜盘落在它里头)
  const Wall now = wall_now();
  const misc::Ymd end = now.i >= kCloseMin ? misc::add_days(now.date, 1) : now.date;
  for (int k = kIntraSpans[st.span[kind]].days; k-- > 0;)
    a.days.push_back(misc::add_days(end, -k));
  return a;
}

} // namespace GUI::Market
