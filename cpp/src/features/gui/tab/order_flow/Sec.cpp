// Features → OrderFlow 页: 图1 —— 秒级热力图 / 盘口 + 右侧深度图
#include "features/gui/tab/order_flow/Common.hpp"
#include "shared/app/SharedData.hpp"

#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/chart/TodAxis.hpp"
#include "shared/gui/widget/Tip.hpp"

namespace features::gui::detail {

// ============================================================================
// 买卖两侧绘制属性 (下标 = OrderFlow::Side): 图1 一档价线 / 图1右 累计曲线
// ============================================================================

struct SideStyle {
  const char *best, *cum;
  ImVec4 best_col, cum_col;
};
const app::OrderFlow::PerSide<SideStyle> kSideStyle = {{
    {"买一", "买Σ", ImVec4(0.3f, 0.8f, 0.3f, 0.7f), ImVec4(0.3f, 0.9f, 0.3f, 0.9f)},
    {"卖一", "卖Σ", ImVec4(0.8f, 0.3f, 0.3f, 0.7f), ImVec4(0.95f, 0.35f, 0.35f, 0.9f)},
}};
constexpr app::OrderFlow::Side kSides[] = {app::OrderFlow::kBid, app::OrderFlow::kAsk};

// ============================================================================
// Depth Panel Renderer (图1右: 锚点秒纵向深度图, 全簿 = 热力图截面)
//   Y = 价格, 每帧同步图1视野 (严格对齐), 刻度显示相对基准价百分比
//   逐价位净额密堆横条 (像素空间, 100W cap; hover 高亮 + 数值) 与
//   买卖累计曲线 (X 轴, 万元) 解耦, 各自看各自细节;
//   竞价交叉簿三态: 纯买 / 纯卖 / 重合区 (过渡色带), 预撮合参考价横线
// ============================================================================

void render_depth_panel(app::OrderFlow::UI::SecView &v, const app::OrderFlow::Sec &sc, size_t row) {
  assert(row < sc.size());
  const size_t t = static_cast<size_t>(sc.x[row]);
  const double ref = sc.ref[row];

  // 截面缓存: (件代, 锚点秒) 变了才重建
  const bool rebuilt = v.profile.update({sc.gen, t}, [&](app::OrderFlow::Profile &p) { p.build(sc, t); });
  const app::OrderFlow::Profile &prof = v.profile.val;
  if (prof.price.empty()) {
    ImGui::TextDisabled("锚点处无盘口");
    return;
  }

  // 基准价 (Y 轴百分比 / 横线): 竞价交叉秒 = 预撮合参考价, 其余 = 中间价
  double mark = ref > 0.0 ? ref : sc.mid[row];

  if (ImPlot::BeginPlot("##DepthProfile", ImVec2(-1, -1), ImPlotFlags_NoLegend)) {
    const ImPlotCond cond = rebuilt ? ImPlotCond_Always : ImPlotCond_Once;
    // Y 与图1 视野每帧同步 (价格严格对齐, Lock 不可单独缩放); 刻度显示相对基准价百分比
    ImPlot::SetupAxes(nullptr, nullptr, 0, ImPlotAxisFlags_Opposite | ImPlotAxisFlags_Lock);
    ImPlot::SetupAxisLimits(ImAxis_X1, 0.0, std::max(prof.cum_max * 1.05, 1.0), cond);
    if (v.y0 < v.y1)
      ImPlot::SetupAxisLimits(ImAxis_Y1, v.y0, v.y1, ImPlotCond_Always);
    else
      ImPlot::SetupAxisLimits(ImAxis_Y1, sc.y_lo, sc.y_hi, cond);
    ImPlot::SetupAxisFormat(ImAxis_Y1, depth_percent_formatter, &mark);

    ImPlot::PushPlotClipRect();
    ImDrawList *draw_list = ImPlot::GetPlotDrawList();
    const ImPlotRect limits = ImPlot::GetPlotLimits();

    // 重合区带 (竞价交叉: 买卖价位在 [edge[Ask], edge[Bid]] 混排) — 过渡色打底
    const auto &edge = prof.edge;
    if (edge[app::OrderFlow::kAsk] > 0 && edge[app::OrderFlow::kBid] > 0 && edge[app::OrderFlow::kAsk] < edge[app::OrderFlow::kBid]) {
      const ImVec2 p0 = ImPlot::PlotToPixels(limits.X.Min, edge[app::OrderFlow::kBid]);
      const ImVec2 p1 = ImPlot::PlotToPixels(limits.X.Max, edge[app::OrderFlow::kAsk]);
      draw_list->AddRectFilled(p0, p1, IM_COL32(230, 180, 60, 40));
    }

    // 逐价位净额横条: 密堆矩形 (价位高 = 1 tick, 相邻价位无缝), 像素空间自左向右,
    // 100W cap 满宽 —— 与 X 轴 (累计曲线) 解耦, 缩放曲线不影响柱子
    const ImVec2 plot_pos = ImPlot::GetPlotPos();
    const float plot_w = ImPlot::GetPlotSize().x;
    constexpr double kHalfTick = app::orderflow::kTickSize * 0.5;

    // Hover: 鼠标价格落在哪个价位 (价升序二分)
    int hovered = -1;
    if (ImPlot::IsPlotHovered()) {
      const double mp = ImPlot::GetPlotMousePos().y;
      const auto it = std::lower_bound(prof.price.begin(), prof.price.end(), mp - kHalfTick);
      if (it != prof.price.end() && std::abs(*it - mp) <= kHalfTick)
        hovered = static_cast<int>(it - prof.price.begin());
    }

    for (size_t i = 0; i < prof.price.size(); ++i) {
      const double p = prof.price[i];
      if (p + kHalfTick < limits.Y.Min || p - kHalfTick > limits.Y.Max)
        continue;
      const double a = prof.amount[i];
      const float ratio = std::min(1.0f, static_cast<float>(std::abs(a)) / kDepthBarMaxAmount);
      const bool hover = static_cast<int>(i) == hovered;
      const ImU32 col = a > 0 ? IM_COL32(60, 200, 60, hover ? 230 : 140)
                              : IM_COL32(220, 70, 70, hover ? 230 : 140);
      const ImVec2 r0(plot_pos.x, ImPlot::PlotToPixels(0.0, p + kHalfTick).y);
      const ImVec2 r1(plot_pos.x + ratio * plot_w, ImPlot::PlotToPixels(0.0, p - kHalfTick).y);
      draw_list->AddRectFilled(r0, r1, col);
      if (hover)
        draw_list->AddRect(r0, r1, IM_COL32(255, 255, 255, 255));
    }

    // 角标信息 (图内左上角; 图外不放文本, 保证与图1 plot 区域像素级对齐)
    {
      char buf[64], time_buf[16];
      kit::kTodSec.text(static_cast<double>(t), time_buf, sizeof(time_buf));
      const float lh = ImGui::GetTextLineHeight();
      const ImVec2 tp(plot_pos.x + 6.0f, plot_pos.y + 4.0f);
      std::snprintf(buf, sizeof(buf), "%s %s", base::dash(sc.date).c_str(), time_buf);
      draw_list->AddText(tp, IM_COL32(255, 255, 255, 210), buf);
      if (ref > 0.0) { // 竞价交叉秒: 预撮合三元组
        std::snprintf(buf, sizeof(buf), "预撮合 %.2f元", ref);
        draw_list->AddText(ImVec2(tp.x, tp.y + lh), IM_COL32(255, 190, 50, 255), buf);
        std::snprintf(buf, sizeof(buf), "匹配%.0f万 失衡%+.0f万", sc.matched[row] * kToWan, sc.imbalance[row] * kToWan);
        draw_list->AddText(ImVec2(tp.x, tp.y + 2.0f * lh), IM_COL32(255, 190, 50, 255), buf);
      } else {
        std::snprintf(buf, sizeof(buf), "中间价 %.2f元", sc.mid[row]);
        draw_list->AddText(ImVec2(tp.x, tp.y + lh), IM_COL32(255, 255, 0, 255), buf);
      }
    }
    ImPlot::PopPlotClipRect();

    if (hovered >= 0) {
      const double p = prof.price[static_cast<size_t>(hovered)];
      const double a = prof.amount[static_cast<size_t>(hovered)];
      kit::tip("%.2f元 (%+.2f%%)\n%s %.1f万", p, (p / mark - 1.0) * 100.0, a > 0 ? "买" : "卖", std::abs(a) * kToWan);
    }

    // 累计曲线: 买自最高买价向下, 卖自最低卖价向上 (交叉簿两线在重合区交叠)
    for (const app::OrderFlow::Side s : kSides) {
      const app::OrderFlow::Profile::Curve &c = prof.cum[s];
      if (c.x.empty())
        continue;
      ImPlot::SetNextLineStyle(kSideStyle[s].cum_col, 2.0f);
      ImPlot::PlotLine(kSideStyle[s].cum, c.x.data(), c.y.data(), static_cast<int>(c.x.size()));
    }

    // 参考价 / 中间价横线 (标注绝对价, 轴刻度已是百分比)
    const ImVec4 mark_col = ref > 0.0 ? ImVec4(1.0f, 0.75f, 0.2f, 1.0f) : ImVec4(1.0f, 1.0f, 1.0f, 0.7f);
    ImPlot::SetNextLineStyle(mark_col, ref > 0.0 ? 2.0f : 1.0f);
    ImPlot::PlotInfLines("##mark", &mark, 1, ImPlotInfLinesFlags_Horizontal);
    ImPlot::Annotation(limits.X.Max, mark, mark_col, ImVec2(-5, -5), true, "%.2f", mark);

    ImPlot::EndPlot();
  }
}

// ============================================================================
// Heatmap (图1 底层): 价位价升序 → Y 视野二分取价位区间; 价位内矩形 t 升序 → X 视野二分起画.
//   hover = 鼠标价 ± 1 tick 内的价位里, 覆盖鼠标秒且矩形价区间含鼠标价的着色矩形
// ============================================================================

void plot_heat(const app::OrderFlow::Sec &sc, const std::vector<uint32_t> &color) {
  using Heat = app::OrderFlow::Sec::Heat;
  constexpr double kTick = app::orderflow::kTickSize;
  ImPlot::PushPlotClipRect();
  ImDrawList *draw_list = ImPlot::GetPlotDrawList();
  const ImPlotRect limits = ImPlot::GetPlotLimits();

  const size_t t_min = static_cast<size_t>(std::max(0.0, limits.X.Min));
  const auto [l0, l1] = sc.heat.span(limits.Y.Min - kTick, limits.Y.Max + kTick);
  for (size_t li = l0; li < l1; ++li) {
    const Heat::Level &l = sc.heat.levels[li];
    auto it = std::upper_bound(l.rects.begin(), l.rects.end(), t_min, [](size_t v, const Heat::Rect &r) { return v < r.t1; });
    for (; it != l.rects.end() && it->t0 <= limits.X.Max; ++it) {
      const uint32_t col = color[l.off + static_cast<size_t>(it - l.rects.begin())];
      if (col == 0)
        continue;
      const auto [y0, y1] = Heat::rect_y(l.price, it->amount);
      draw_list->AddRectFilled(ImPlot::PlotToPixels(it->t0, y1), ImPlot::PlotToPixels(it->t1, y0), col);
    }
  }

  const Heat::Level *hl = nullptr;
  const Heat::Rect *hr = nullptr;
  if (ImPlot::IsPlotHovered()) {
    const ImPlotPoint mp = ImPlot::GetPlotMousePos();
    const size_t t = static_cast<size_t>(std::max(0.0, mp.x));
    const auto [h0, h1] = sc.heat.span(mp.y - kTick, mp.y + kTick);
    for (size_t li = h0; li < h1 && !hr; ++li) {
      const Heat::Level &l = sc.heat.levels[li];
      const Heat::Rect *r = l.at(t);
      if (!r || color[l.off + static_cast<size_t>(r - l.rects.data())] == 0)
        continue;
      const auto [y0, y1] = Heat::rect_y(l.price, r->amount);
      if (mp.y >= y0 && mp.y <= y1) {
        hl = &l;
        hr = r;
      }
    }
  }
  if (hr) {
    const auto [y0, y1] = Heat::rect_y(hl->price, hr->amount);
    const ImVec2 p_min = ImPlot::PlotToPixels(hr->t0, y1), p_max = ImPlot::PlotToPixels(hr->t1, y0);
    draw_list->AddRectFilled(p_min, p_max, color[hl->off + static_cast<size_t>(hr - hl->rects.data())] | IM_COL32_A_MASK);
    draw_list->AddRect(p_min, p_max, IM_COL32(255, 255, 255, 255), 0.0f, 0, 2.0f);
  }
  ImPlot::PopPlotClipRect();

  if (hr) {
    char t0[16], t1[16];
    kit::kTodSec.text(hr->t0, t0, sizeof(t0));
    kit::kTodSec.text(hr->t1, t1, sizeof(t1)); // 开区间右界 → 边界时刻
    kit::tip("%.2f万元\n价格: %.2f\n%s - %s", hr->amount * kToWan, hl->price, t0, t1);
  }
}

// ============================================================================
// L_sec Plot Renderer (图1: 现件)
// ============================================================================

void render_sec_plot(state::SharedData &data, const app::Preview &pv, app::OrderFlow::UI::SecView &v, const app::OrderFlow::Sec *sec) {
  if (!sec) {
    ImGui::TextDisabled("等盘口回放…");
    return;
  }
  const app::OrderFlow::Sec &sc = *sec;
  const app::OrderFlow::Overlay &ov = sc.feature; // 现件实际渲染的列 (换列在途时与旧件数据配对)
  if (sc.x.empty() && ov.size() == 0) {
    ImGui::TextDisabled("该 (日, 资产) 无逐笔");
    return;
  }
  static std::vector<FeatureCat> cats; // GUI 单线程, 帧内复用
  collect_feature_cats(data.feature, pv, ov.refs, cats);

  // 新件 (gen 变了) → 重置视图 + 热力图阈值回到当日自动初值 (之后尊重用户拖动)
  const bool fresh = v.shown != sc.gen;
  v.shown = sc.gen;
  if (fresh)
    v.log_thr = sc.auto_log_thr;

  if (ImPlot::BeginPlot("##SecPrice", ImVec2(-1, -1))) {
    const ImPlotCond cond = fresh ? ImPlotCond_Always : ImPlotCond_Once;

    ImPlot::SetupAxes(nullptr, nullptr, 0, 0);
    // X 是固定域 (全天交易秒), 只在首帧设一次 → 换资产/换日不动视野 (双击才复位)
    ImPlot::SetupAxisLimits(ImAxis_X1, 0.0, static_cast<double>(app::orderflow::kSecCap), ImPlotCond_Once);
    ImPlot::SetupAxisLimits(ImAxis_Y1, sc.y_lo, sc.y_hi, cond);
    kit::kTodSec.fmt(ImAxis_X1); // 交易秒 → HH:MM:SS (缩放自适应; 锚点 / 角标同一写法)
    setup_price_axis();

    // 特征 overlay 的右轴 (按 Cat2 分流; price 类直接借主图 Y1, 不开轴)
    setup_overlay_axes(ov, cats);

    // 当前 Y 视野快照 → 右侧深度面板每帧同步 (两图价格轴严格对齐)
    {
      const ImPlotRect lr = ImPlot::GetPlotLimits();
      v.y0 = lr.Y.Min;
      v.y1 = lr.Y.Max;
    }

    // ------------------------------------------------------------------------
    // Heatmap (GUI 侧着色缓存: 件代 + 阈值变了才重建)
    // ------------------------------------------------------------------------
    if (v.heat_on && sc.heat.n_rects > 0) {
      v.heat.update({sc.gen, v.log_thr}, [&](app::OrderFlow::HeatColor &h) { h.build(sc, v.log_thr); });
      plot_heat(sc, v.heat.val.color);
    }

    // ------------------------------------------------------------------------
    // 盘口线: best bid / ask + spread 填充 + mid
    // ------------------------------------------------------------------------
    if (sc.size() > 0) {
      // 盘口线全部 NoFit: 双击 fit 只认下方手动 FitPoint (= 初始视野口径),
      // 竞价段预撮合 mid 摸涨跌停不会撑大 fit
      const int n = static_cast<int>(sc.size());
      for (const app::OrderFlow::Side s : kSides) {
        ImPlot::PushStyleColor(ImPlotCol_Line, kSideStyle[s].best_col);
        ImPlot::PlotStairs(kSideStyle[s].best, sc.x.data(), sc.best[s].data(), n, ImPlotItemFlags_NoFit);
        ImPlot::PopStyleColor();
      }

      ImPlot::PushStyleColor(ImPlotCol_Fill, ImVec4(1.0f, 1.0f, 0.0f, 0.6f));
      ImPlot::PlotShaded("价差", sc.x.data(), sc.best[app::OrderFlow::kBid].data(), sc.best[app::OrderFlow::kAsk].data(), n,
                         ImPlotItemFlags_NoFit);
      ImPlot::PopStyleColor();

      ImPlot::PushStyleColor(ImPlotCol_Line, ImVec4(1.0f, 1.0f, 1.0f, 0.9f));
      ImPlot::PlotStairs("中间价", sc.x.data(), sc.mid.data(), n, ImPlotItemFlags_NoFit);
      ImPlot::PopStyleColor();

      // 双击复位 = 新资产初始渲染的口径 (X 全天 + Y 带 margin); 否则 ImPlot 默认
      // fit 会贴紧数据边缘, 与初始视图不一致且难操作. 必须在有 item 之后 (SetupLock 已发生)
      if (ImPlot::FitThisFrame()) {
        ImPlot::FitPointX(0.0);
        ImPlot::FitPointX(static_cast<double>(app::orderflow::kSecCap));
        ImPlot::FitPointY(sc.y_lo);
        ImPlot::FitPointY(sc.y_hi);
      }
    }

    // ------------------------------------------------------------------------
    // 特征 overlay (多选 + 尾挂 vwap; 轴按 Cat2 分流, legend = 中文名 (cat2) 库 层)
    // ------------------------------------------------------------------------
    plot_overlay(data.feature, ov, cats);

    // ------------------------------------------------------------------------
    // Anchor: 锚在秒级时间 (跨日/换资产稳定); DragLineX + 双击, 落点吸附有效秒
    // ------------------------------------------------------------------------
    if (sc.size() > 0) {
      const auto snap = [&](double gx) { return static_cast<size_t>(sc.x[sc.row_at(gx)]); };
      if (v.anchor == SIZE_MAX)
        v.anchor = static_cast<size_t>(sc.x.back()); // 首次: 默认末个有效秒 (收盘)

      double anchor_x = static_cast<double>(v.anchor);
      const bool drag_changed = ImPlot::DragLineX(0, &anchor_x, kit::kCursor, 2.0f);
      const bool drag_active = ImGui::IsItemActive();
      if (drag_changed) // 拖动中跟手 (原样), 释放时吸附有效秒
        v.anchor = drag_active ? static_cast<size_t>(std::clamp(anchor_x, 0.0, static_cast<double>(app::orderflow::kSecCap - 1)))
                               : snap(anchor_x);

      if (ImPlot::IsPlotHovered() && ImGui::IsMouseDoubleClicked(0))
        v.anchor = snap(ImPlot::GetPlotMousePos().x);

      // 当日该秒无数据 → 就近吸附取值 (锚点本身不动)
      const size_t row = sc.row_at(static_cast<double>(v.anchor));
      char time_buf[16];
      kit::kTodSec.text(sc.x[row], time_buf, sizeof(time_buf));
      ImPlot::Annotation(sc.x[row], sc.mid[row], kit::kCursor, ImVec2(5, -15), false, "%s", time_buf);
    }

    ImPlot::EndPlot();
  }
}

} // namespace features::gui::detail
