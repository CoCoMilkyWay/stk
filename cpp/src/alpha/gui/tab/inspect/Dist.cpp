// Alpha → Inspect 页: 左下 —— rIC / alpha 分布 + 日内逐时刻 rIC
#include "alpha/gui/tab/inspect/Common.hpp"

#include "lib/math/distribution/PdfFit.hpp"
#include "shared/gui/chart/Chart.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/chart/TodAxis.hpp"
#include "shared/gui/widget/Tip.hpp"

namespace alpha::gui::detail {

struct DistView {
  const char *title, *x_label, *series_label;
  const math::distribution::AggPdf &pdf;
  const std::vector<float> &series; // 时序 (行序)
  double mean;
  double x_half = 0.0;
  const AlphaDist *bands = nullptr; // 非空 = 分组 (边界 / 组占比 / 组均)
};
void plot_dist(const DistView &v, const ImVec2 &size) {
  const ImGuiID key = ImHashData(v.pdf.y.data(), v.pdf.y.size() * sizeof(float), ImHashStr(v.title));
  layers::fit_on_change(v.title, key, {ImAxis_Y1});
  kit::ThinPlot tp;
  if (!ImPlot::BeginPlot(v.title, size, ImPlotFlags_NoMenus))
    return;
  layers::CompactLegend cl;
  const math::distribution::AggPdf &p = v.pdf;
  const int np = static_cast<int>(p.n_pts);
  ImPlot::SetupAxes(nullptr, nullptr, kit::kAxisThin, kit::kAxisThin);
  {
    double half = v.x_half;
    if (half <= 0.0 && np > 0)
      half = std::max(std::abs(static_cast<double>(p.x[0])), std::abs(static_cast<double>(p.x[static_cast<size_t>(np) - 1])));
    layers::follow_centered(ImAxis_X1, half > 0.0 ? half : 1.0); // 无 PDF / 退化在 0 点 → 单位半宽占位
  }
  ImPlot::SetupLegend(ImPlotLocation_NorthWest, ImPlotLegendFlags_None);
  kit::thin_setup();
  const char *const kPdf = "PDF", *const kFit = "PDF 光滑拟合", *const kMean = "mean", *const kBands = "分组 G1~G20";
  const ImVec4 col_pdf(0.4f, 0.7f, 1.0f, 1.0f), col_fit(1.0f, 0.4f, 0.7f, 0.9f), col_mean(1.0f, 0.75f, 0.3f, 1.0f), col_ser(0.6f, 0.6f, 0.6f, 0.3f);
  const auto legend = [](const char *id, const ImVec4 &c) {
    ImPlot::SetNextLineStyle(c);
    ImPlot::PlotDummy(id);
  };
  legend(kPdf, col_pdf);
  legend(kFit, col_fit);
  legend(kMean, col_mean);
  legend(v.series_label, col_ser);
  if (v.bands)
    legend(kBands, layers::group_color(K - 1));
  if (np > 3) {
    const float *px = p.x.data(), *py = p.y.data();
    const int ns = static_cast<int>(v.series.size());
    const auto [s_lo, s_hi] = std::minmax_element(v.series.begin(), v.series.end());
    const float amp = ns >= 2 ? std::max(std::abs(*s_lo), std::abs(*s_hi)) : 0.f;
    if (amp > 0.f) {
      const ImPlotRect lim = ImPlot::GetPlotLimits();
      const double y_mid = 0.5 * (lim.Y.Min + lim.Y.Max), y_half = 0.5 * lim.Y.Size();
      static std::vector<float> tx, ty;
      tx.resize(static_cast<size_t>(ns)), ty.resize(static_cast<size_t>(ns));
      for (int i = 0; i < ns; ++i) {
        tx[static_cast<size_t>(i)] = static_cast<float>(lim.X.Min + lim.X.Size() * i / (ns - 1));
        ty[static_cast<size_t>(i)] = static_cast<float>(y_mid + y_half * v.series[static_cast<size_t>(i)] / amp);
      }
      ImPlot::SetNextLineStyle(col_ser, 1.0f);
      ImPlot::PlotLine(v.series_label, tx.data(), ty.data(), ns, ImPlotItemFlags_NoFit);
    }
    ImPlot::SetNextFillStyle(col_pdf, 0.35f);
    ImPlot::PlotShaded(kPdf, px, py, np, 0.0);
    if (v.bands) {
      const auto y_at = [&](float x) { // PDF 线性插值
        const int j = std::clamp(static_cast<int>(std::lower_bound(px, px + np, x) - px), 1, np - 1);
        const float t = std::clamp((x - px[j - 1]) / (px[j] - px[j - 1]), 0.f, 1.f);
        return py[j - 1] + t * (py[j] - py[j - 1]);
      };
      static std::vector<float> sx, sy;
      for (int k = 0; k < K; ++k) {
        const float lo = std::max(px[0], k ? v.bands->bound[k - 1] : px[0]), hi = std::min(px[np - 1], k + 1 < K ? v.bands->bound[k] : px[np - 1]);
        if (!(hi > lo))
          continue;
        sx.assign(1, lo), sy.assign(1, y_at(lo));
        for (int i = 0; i < np; ++i)
          if (px[i] > lo && px[i] < hi)
            sx.push_back(px[i]), sy.push_back(py[i]);
        sx.push_back(hi), sy.push_back(y_at(hi));
        ImPlot::SetNextFillStyle(layers::group_color(k), 0.6f);
        ImPlot::PlotShaded(kBands, sx.data(), sy.data(), static_cast<int>(sx.size()), 0.0);
      }
    }
    ImPlot::SetNextLineStyle(col_pdf, 2.0f);
    ImPlot::PlotLine(kPdf, px, py, np);
    static std::vector<float> fit;
    math::distribution::smooth_fit(p, fit);
    ImPlot::SetNextLineStyle(col_fit, 1.5f);
    ImPlot::PlotLine(kFit, px, fit.data(), np);
  }
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##zero", &zero, 1);
  ImPlot::SetNextLineStyle(col_mean, 1.5f);
  ImPlot::PlotInfLines(kMean, &v.mean, 1);
  if (np > 3 && ImPlot::IsPlotHovered()) {
    const float x = static_cast<float>(ImPlot::GetPlotMousePos().x);
    const int i = std::clamp(static_cast<int>(std::lower_bound(p.x.data(), p.x.data() + np, x) - p.x.data()), 0, np - 1);
    if (!v.bands) {
      kit::tip("%s %+.4g  density %.3f", v.x_label, x, p.y[static_cast<size_t>(i)]);
    } else {
      const AlphaDist &b = *v.bands;
      const int k = static_cast<int>(std::upper_bound(b.bound, b.bound + K - 1, x) - b.bound);
      kit::tip("%s %+.4g  density %.3f\nG%d  [%+.4g, %+.4g]  占全体 %.1f%%  组均 %+.4g", v.x_label, x, p.y[static_cast<size_t>(i)], k + 1,
               k ? b.bound[k - 1] : b.lo, k + 1 < K ? b.bound[k] : b.hi, 100.f * b.share[k], b.gmean[k]);
    }
  }
  kit::thin_end();
}

// 左下左半: rIC 分布 — 逐行 rank IC 当随机变量 (与顶部 stat 同一组样本); x 默认 ±0.5, 0 居中: 换持有期 / 因子时分布位置可直接比
void plot_ic(const app::InspectResult &res, const HoldDer &d, int hi, const ImVec2 &size) {
  plot_dist({"rIC 分布###ic", "IC", "rIC(t)", res.ic_agg[hi], d.ic_series, res.by_hold[static_cast<size_t>(hi)].ric.mean, 0.5, nullptr}, size);
}

// 左下右半: 因子分布 — 池内有效格的 alpha; PDF 截 0.4% ~ 99.6% → x 半宽贴 PDF 两端 max |alpha| 即按主体缩放 (0 居中); 时序 = 逐行截面均值; 组边界竖切分组
void plot_alpha(const app::InspectResult &res, const ImVec2 &size) {
  const AlphaDist &a = res.alpha_dist;
  plot_dist({"因子分布###alpha", "alpha", "alpha(t)", a.pdf, a.series, a.mean, 0.0, &a}, size);
}

// 交易时段 (lib/rule/AClock.hpp) 的底色 [段]; 0 = 不涂 (连续竞价)
constexpr ImU32 kPhaseBg[rule::aclock::kPhaseCount] = {IM_COL32(255, 170, 60, 36), IM_COL32(255, 170, 60, 16), 0, IM_COL32(0, 0, 0, 90), 0, IM_COL32(255, 170, 60, 36)};
// 右下左半: 日内 rIC — 当前 Hold 全部开仓行的逐行 rIC 按行号沿全部交易日取均值 (HoldDer::tod_ic, 只计 ok 行; 无样本的行不画);
//   择时口径的调仓时刻那一柱高亮: 手点钉住的 kColPin (黄) ⇄ 自动 (日内 rIC 最高) kColTop; 钉住时日内 rIC 最高的那柱另描 kColTop 边 (解钉回到哪).
//   悬停: 光标竖线吸附到最近一行的行末 (调仓时点), 该柱提亮 = 单击会钉到的行.
//   横轴 = 日内轴 kTodMin (09:15–15:00, 午休压成一点): 底色分段画出交易时段 (kPhaseBg), 段界竖线, 放得下的段名标在上沿;
//   一行一柱, 右缘 = 行末时刻 (调仓时点), 宽 = 该行覆盖的分钟 (L_1min 1 分钟; 至少 1 px), 封顶横轴视野的 1 / kTodBars (粗层 / 日层只占行末一截).
//   TS 口径另叠 G20 / G1 各行的平均占用率 (Y2 %, 刻度在左沿; 均匀 = 5%; 点在柱中, 午休断开): 时序分位的端组随日内时刻挤满 / 挤空; 行少时画节点圆点 (日层 = 收盘建仓一点).
//   无图例 (上沿留给段名), 悬停报所在时段 + 最近一行的读数.
//   pick (择时口径): 单击 (不拖) 柱中最近且有值的行 → 返回该行 (调用方钉 / 解钉); pin = 当前 Hold 钉住的行 (−1 = 无). 返回 −1 = 本帧没点
int tod_step(const float *tod, int S, int r, int dir) {
  for (r += dir; r >= 0 && r < S; r += dir)
    if (!std::isnan(tod[r]))
      return r;
  return -1;
}

int plot_tod(const HoldDer &d, const ResDer &occ, bool pick, int pin, const ImVec2 &size) {
  const int S = static_cast<int>(d.tod_ic.size());
  assert(S >= 1 && pin < S);
  const bool has_occ = !occ.occ_top.empty();
  assert(!has_occ || (occ.occ_top.size() == static_cast<size_t>(S) && occ.occ_bot.size() == static_cast<size_t>(S)));
  const char *title = "日内 rIC###tod";
  layers::fit_on_change(title, ImHashData(d.tod_ic.data(), sizeof(float) * d.tod_ic.size(), ImHashData(occ.occ_top.data(), sizeof(float) * occ.occ_top.size())),
                        {ImAxis_Y1, ImAxis_Y2});
  kit::ThinPlot tp;
  if (!ImPlot::BeginPlot(title, size, ImPlotFlags_NoMenus | ImPlotFlags_NoLegend))
    return -1;
  int picked = -1;
  const factor::Geo g = factor::geo_of(S);
  std::vector<kit::TodSpan> rs(static_cast<size_t>(S));
  for (int s = 0; s < S; ++s)
    rs[static_cast<size_t>(s)] = kit::kTodMin.span(g, s, s);
  constexpr double kPad = 15.0, kFitPad = 0.12; // 两端留白 (分钟) / y 贴合上下留白 (占跨度): 日层只一柱也不贴边
  const double x_lo = -kPad, x_hi = kit::kTodMin.hi() + kPad;
  const auto fit_y = [](double lo, double hi) { // 当前 y 轴贴 [lo, hi] 并上下留白 (FitThisFrame 内调)
    const double m = (hi > lo ? hi - lo : 1e-3) * kFitPad;
    ImPlot::FitPointY(lo - m);
    ImPlot::FitPointY(hi + m);
  };
  ImPlot::SetupAxes(nullptr, nullptr, kit::kAxisThin, kit::kAxisThin);
  kit::kTodMin.marks(ImAxis_X1);
  ImPlot::SetupAxisLimitsConstraints(ImAxis_X1, x_lo, x_hi);
  layers::follow_limits(ImAxis_X1, x_lo, x_hi);
  if (has_occ)
    ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_AuxDefault | kit::kAxisThin);
  kit::thin_setup();
  const ImVec2 pp = ImPlot::GetPlotPos(), ps = ImPlot::GetPlotSize();
  { // 时段底色 + 段界 + 段名 (段宽放得下才标)
    ImDrawList *dl = ImPlot::GetPlotDrawList();
    const ImU32 c_text = ImGui::GetColorU32(ImGuiCol_TextDisabled);
    ImPlot::PushPlotClipRect();
    for (int p = 0; p < rule::aclock::kPhaseCount; ++p) {
      const auto ph = static_cast<rule::aclock::Phase>(p);
      const char *name = rule::aclock::kPhaseNames[p];
      const float xa = ImPlot::PlotToPixels(kit::kTodMin.x(rule::aclock::begin_of(ph)), 0.0).x, xb = ImPlot::PlotToPixels(kit::kTodMin.x(rule::aclock::end_of(ph)), 0.0).x;
      if (kPhaseBg[p])
        dl->AddRectFilled(ImVec2(xa, pp.y), ImVec2(xb, pp.y + ps.y), kPhaseBg[p]);
      if (p > 0)
        dl->AddLine(ImVec2(xa, pp.y), ImVec2(xa, pp.y + ps.y), IM_COL32(255, 255, 255, 40));
      if (const ImVec2 ts = ImGui::CalcTextSize(name); ts.x + 4.f <= xb - xa)
        dl->AddText(ImVec2(0.5f * (xa + xb - ts.x), pp.y + 2.f), c_text, name);
    }
    ImPlot::PopPlotClipRect();
  }
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(ImVec4(0.5f, 0.5f, 0.5f, 0.6f), 1.f);
  ImPlot::PlotInfLines("##tod_zero", &zero, 1, ImPlotInfLinesFlags_Horizontal);
  const double cap = ImPlot::GetPlotLimits().X.Size() / kTodBars;             // 柱宽封顶 = 横轴视野的 1 / kTodBars
  std::vector<double> bw(static_cast<size_t>(S)), xm(static_cast<size_t>(S)); // 各行柱宽 / 柱中 (轴上)
  for (size_t s = 0; s < static_cast<size_t>(S); ++s)
    bw[s] = std::min(rs[s].b - rs[s].a, cap), xm[s] = rs[s].b - 0.5 * bw[s];
  size_t hot = static_cast<size_t>(S); // 柱中离光标最近的行 (光标吸附到它); S = 不在图上
  if (ImPlot::IsPlotHovered()) {
    const double mx = ImPlot::GetPlotMousePos().x;
    hot = 0;
    for (size_t s = 1; s < static_cast<size_t>(S); ++s)
      if (std::abs(xm[s] - mx) < std::abs(xm[hot] - mx))
        hot = s;
  }
  int peak = -1; // 日内 rIC 最高的行
  for (size_t s = 0; s < static_cast<size_t>(S); ++s)
    if (!std::isnan(d.tod_ic[s]) && (peak < 0 || d.tod_ic[s] > d.tod_ic[static_cast<size_t>(peak)]))
      peak = static_cast<int>(s);
  const ImVec4 bar_col(layers::kColLS.x, layers::kColLS.y, layers::kColLS.z, 0.6f);
  ImPlot::SetNextFillStyle(bar_col);
  if (ImPlot::BeginItem("rIC", ImPlotItemFlags_None, ImPlotCol_Fill)) {
    if (ImPlot::FitThisFrame()) { // 双击复位 / 数据变: x 回整个交易时段 (不贴柱), y 贴柱 (含 0)
      ImPlot::FitPointX(x_lo);
      ImPlot::FitPointX(x_hi);
      double lo = 0.0, hi = 0.0;
      for (const float v : d.tod_ic)
        if (!std::isnan(v))
          lo = std::min(lo, static_cast<double>(v)), hi = std::max(hi, static_cast<double>(v));
      fit_y(lo, hi);
    }
    ImDrawList *dl = ImPlot::GetPlotDrawList();
    const ImU32 c = ImGui::GetColorU32(bar_col), c_row = ImGui::GetColorU32(layers::kColTop), c_pin = ImGui::GetColorU32(kColPin), c_hot = IM_COL32(255, 255, 255, 230);
    for (size_t s = 0; s < static_cast<size_t>(S); ++s) {
      if (std::isnan(d.tod_ic[s]))
        continue;
      const int r = static_cast<int>(s);
      const ImVec2 p0 = ImPlot::PlotToPixels(rs[s].b - bw[s], d.tod_ic[s]), p1 = ImPlot::PlotToPixels(rs[s].b, 0.0);
      const ImVec2 a(std::min(p0.x, p1.x - 1.f), std::min(p0.y, p1.y)), b(p1.x, std::max(p0.y, p1.y));
      dl->AddRectFilled(a, b, r == pin ? c_pin : pin < 0 && r == d.tod_row ? c_row
                                             : s == hot                    ? c_hot
                                                                           : c);
      if (pin >= 0 && r == peak && r != pin)
        dl->AddRect(ImVec2(a.x - 1.f, a.y - 1.f), ImVec2(b.x + 1.f, b.y + 1.f), c_row, 0.f, 0, 1.5f);
    }
    ImPlot::EndItem();
  }
  if (hot < static_cast<size_t>(S)) { // 光标: 吸附到最近一行的行末 (调仓时点)
    const float x = ImPlot::PlotToPixels(rs[hot].b, 0.0).x;
    ImPlot::PushPlotClipRect();
    ImPlot::GetPlotDrawList()->AddLine(ImVec2(x, pp.y), ImVec2(x, pp.y + ps.y), IM_COL32(255, 255, 255, 150), 1.f);
    ImPlot::PopPlotClipRect();
  }
  if (has_occ) {              // 占用线: 点在柱中; 行间隔着休市 (行首晚于上一行末) 插 NaN 断开
    constexpr int kDots = 17; // 行数不多于它 (≥ 15min 层, 日层只一点) 另画节点圆点
    const double nan = std::numeric_limits<double>::quiet_NaN();
    std::vector<double> lx, lt, lb;
    for (size_t s = 0; s < static_cast<size_t>(S); ++s) {
      if (s && rs[s].a > rs[s - 1].b)
        lx.push_back(nan), lt.push_back(nan), lb.push_back(nan);
      lx.push_back(xm[s]), lt.push_back(100.0 * occ.occ_top[s]), lb.push_back(100.0 * occ.occ_bot[s]);
    }
    const auto line = [&](const char *name, const ImVec4 &col, const std::vector<double> &ys) {
      ImPlot::SetNextLineStyle(col, 1.f);
      if (S <= kDots)
        ImPlot::SetNextMarkerStyle(ImPlotMarker_Circle, 3.f, col, IMPLOT_AUTO, col);
      ImPlot::PlotLine(name, lx.data(), ys.data(), static_cast<int>(lx.size()));
    };
    ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
    if (ImPlot::FitThisFrame()) { // 占用率 (含 0) 同样上下留白
      double hi = 0.0;
      for (const std::vector<double> *v : {&lt, &lb})
        for (const double y : *v)
          if (!std::isnan(y))
            hi = std::max(hi, y);
      fit_y(0.0, hi);
    }
    line("G20 占用", layers::kColTop, lt);
    line("G1 占用", layers::kColBottom, lb);
    ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
  }
  if (hot < static_cast<size_t>(S)) {
    const double mx = ImPlot::GetPlotMousePos().x;
    const size_t r = hot;
    char tm[16], t0[16], t1[16];
    kit::kTodMin.text(mx, tm, sizeof(tm));
    kit::kTodMin.name(g.begin_clock(static_cast<int>(r)), t0, sizeof(t0));
    kit::kTodMin.name(g.end_clock(static_cast<int>(r)), t1, sizeof(t1));
    const rule::aclock::Phase ph = rule::aclock::phase_of(kit::kTodMin.clock(mx));
    ImGui::BeginTooltip();
    ImGui::TextDisabled("%s  %s", tm, ph < rule::aclock::kPhaseCount ? rule::aclock::kPhaseNames[ph] : "休市");
    if (std::isnan(d.tod_ic[r]))
      ImGui::Text("行 %s–%s  rIC 无样本", t0, t1);
    else
      ImGui::Text("行 %s–%s  rIC %+.4f", t0, t1, d.tod_ic[r]);
    if (static_cast<int>(r) == pin)
      ImGui::TextColored(kColPin, "调仓时刻 (手点; 其余各图只在此刻调仓)");
    else if (pin < 0 && static_cast<int>(r) == d.tod_row)
      ImGui::TextColored(layers::kColTop, "调仓时刻 (自动 = 日内 rIC 最高; 其余各图只在此刻调仓)");
    else if (pin >= 0 && static_cast<int>(r) == peak)
      ImGui::TextColored(layers::kColTop, "日内 rIC 最高 (解钉回到这一行)");
    if (pick && !std::isnan(d.tod_ic[r]))
      ImGui::TextDisabled(static_cast<int>(r) == pin ? "单击 = 解钉, 回日内 rIC 最高的一行 (自动重算)" : "单击 = 钉为调仓时刻 (自动重算)");
    if (has_occ) {
      ImGui::TextColored(layers::kColTop, "G20 占用 %.1f%%", 100.0 * occ.occ_top[r]);
      ImGui::SameLine();
      ImGui::TextColored(layers::kColBottom, "G1 占用 %.1f%%", 100.0 * occ.occ_bot[r]);
    }
    ImGui::EndTooltip();
    const ImGuiIO &io = ImGui::GetIO();
    if (pick && !std::isnan(d.tod_ic[r]) && ImGui::IsMouseReleased(ImGuiMouseButton_Left) && io.MouseClickedLastCount[ImGuiMouseButton_Left] == 1 &&
        io.MouseDragMaxDistanceSqr[ImGuiMouseButton_Left] < io.MouseDragThreshold * io.MouseDragThreshold) // 单击不拖 (左键拖 = 框选缩放)
      picked = static_cast<int>(r);
  }
  kit::thin_end();
  return picked;
}

} // namespace alpha::gui::detail
