// Alpha → Inspect 页: 右上 —— 资产轴 + 选中资产的分钟 K 线
#include "alpha/gui/tab/inspect/Common.hpp"

#include "shared/gui/chart/Chart.hpp"
#include "shared/gui/chart/DayAxis.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Tip.hpp"

namespace alpha::gui::detail {

// ============================================================================
// 右上: 资产轴 + 选中资产的分钟 K 线 (因子具体怎么交易的)
// ============================================================================

// 资产轴 (右上的头行条, 单行高): 一资产一格 x ∈ [i, i+1), 格色 = R 组色 (不足 1px 补到 1px); 定死全部资产, 不缩放 / 平移 / 框选.
// 光标 = 选中格中线 (pos < 0 = 选中资产当日无值, 不画); 按下即选中所指格, 按住拖动连续换 (ui.ax_scrub, 出条也跟随); 悬停报该格资产.
// 返回 pos 是否变 (调用方按 by_day.val.gid[pos] 换资产)
bool plot_asset_axis(TabInspectState &ui, const FactorViewContext &ctx, int &pos, const ImVec2 &size) {
  const DayDer &ax = ui.by_day.val;
  const int n = static_cast<int>(ax.order.size());
  bool changed = false;
  kit::ThinPlot tp;
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(0.f, 0.f)); // SetupFinish 才读, 包到 EndPlot
  if (!ImPlot::BeginPlot("##assets", size, ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoMouseText | ImPlotFlags_NoBoxSelect)) {
    ImPlot::PopStyleVar();
    return false;
  }
  ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_NoDecorations | ImPlotAxisFlags_Lock, ImPlotAxisFlags_NoDecorations | ImPlotAxisFlags_Lock);
  ImPlot::SetupAxisLimits(ImAxis_X1, 0, std::max(1, n), ImPlotCond_Always);
  ImPlot::SetupAxisLimits(ImAxis_Y1, 0, 1, ImPlotCond_Always);
  kit::thin_setup();
  {
    ImPlot::PushPlotClipRect();
    ImDrawList *dl = ImPlot::GetPlotDrawList();
    const ImPlotRect lim = ImPlot::GetPlotLimits();
    const int i0 = std::clamp(static_cast<int>(std::floor(lim.X.Min)), 0, n), i1 = std::clamp(static_cast<int>(std::ceil(lim.X.Max)), 0, n);
    const float y0 = ImPlot::PlotToPixels(0.0, 1.0).y, y1 = ImPlot::PlotToPixels(0.0, 0.0).y;
    for (int i = i0; i < i1; ++i) {
      const float xa = ImPlot::PlotToPixels(static_cast<double>(i), 0.0).x, xb = ImPlot::PlotToPixels(static_cast<double>(i) + 1.0, 0.0).x;
      dl->AddRectFilled(ImVec2(xa, y0), ImVec2(std::max(xb, xa + 1.f), y1), r_color(ax.r[static_cast<size_t>(i)]));
    }
    ImPlot::PopPlotClipRect();
  }
  if (pos >= 0 && pos < n) {
    double cx = pos + 0.5;
    ImPlot::DragLineX(0, &cx, kit::kCursor, 2.f, ImPlotDragToolFlags_NoFit | ImPlotDragToolFlags_NoInputs);
  }
  if (n > 0 && ImPlot::IsPlotHovered()) {
    if (ImGui::IsMouseClicked(0))
      ui.ax_scrub = true;
    const int i = std::clamp(static_cast<int>(std::floor(ImPlot::GetPlotMousePos().x)), 0, n - 1);
    char name[96];
    asset_label(ctx, ax.gid[static_cast<size_t>(i)], name, sizeof(name));
    kit::tip("#%d/%d  %s  R %.3f (G%d)\n按下选中, 按住拖动连续换", i + 1, n, name, ax.r[static_cast<size_t>(i)],
             r_group(ax.r[static_cast<size_t>(i)]) + 1);
  }
  if (!ImGui::IsMouseDown(0))
    ui.ax_scrub = false;
  if (n > 0 && ui.ax_scrub) { // 按住期间跟随鼠标 (出条也跟, 夹到两端)
    const int i = std::clamp(static_cast<int>(std::floor(ImPlot::GetPlotMousePos().x)), 0, n - 1);
    if (i != pos) {
      changed = true;
      pos = i;
    }
  }
  kit::thin_end();
  ImPlot::PopStyleVar();
  return changed;
}

// 滚动重锚指数线: line[t] = EMA_L(P)_{t−L} · exp(EMA_S(log(I_t / EMA_L(I)_{t−L}))). P = 选中资产 close (后复权) 前值填充到逐行格 (无成交行持平), I = 流里的
void derive_ref(const app::KlineStream &ks, int seg_rows, int T, size_t pub_days, size_t pub_pts, RefLine &r) {
  const size_t seg = static_cast<size_t>(seg_rows), L = static_cast<size_t>(kRefDays) * seg;
  assert(pub_days * seg <= static_cast<size_t>(T)); // 只按 pub word 读前缀, 不碰 vector 元数据 (worker 在 push_back)
  r.line.assign(static_cast<size_t>(T), 0.f);
  r.t0 = r.t1 = 0;
  if (pub_pts == 0)
    return;
  const double *idx = ks.index.data();
  const size_t tf = static_cast<size_t>(ks.x[0]), te = pub_days * seg;
  assert(tf < te);
  if (tf + L >= te)
    return; // 已发布前缀还不够 L 分钟
  r.t0 = static_cast<int>(tf + L), r.t1 = static_cast<int>(te);
  const double aL = 2.0 / (static_cast<double>(L) + 1), aS = 2.0 / (kRefSmooth + 1);
  std::vector<double> ema_i(te), ema_p(te);
  ema_i[0] = idx[0];
  for (size_t t = 1; t < te; ++t) {
    assert(idx[t] > 0.0);
    ema_i[t] = aL * idx[t] + (1.0 - aL) * ema_i[t - 1];
  }
  size_t k = 0;
  double p = ks.close[0];
  for (size_t t = tf; t < te; ++t) { // 个股 close 前值填充 + EMA_L
    while (k < pub_pts && static_cast<size_t>(ks.x[k]) <= t)
      p = ks.close[k++];
    ema_p[t] = t == tf ? p : aL * p + (1.0 - aL) * ema_p[t - 1];
  }
  double sd = 0.0;
  for (size_t t = L; t < te; ++t) { // 指数偏移从 t = L 起平滑 (不依赖个股), 线从 t0 起
    const double dev = std::log(idx[t] / ema_i[t - L]);
    sd = t == L ? dev : aS * dev + (1.0 - aS) * sd;
    if (t >= tf + L)
      r.line[t] = static_cast<float>(ema_p[t - L] * std::exp(sd));
  }
}

// K 线 (右上的下图): 选中资产沿全部交易日的分钟 OHLC, 画 KlineService 已发布前缀 (gen 配对; 换代在途照画空图, 轴不撤). 每根色 = 前一行 R(t−1)
// 组色 (ui.by_asset; 灰 = 无值): R(t) 在第 t 根收尾才可知, 这根走出来时持的是 R(t−1) 那组. 实心, 自绘 (ImPlot 一个 item 只能一色).
// 价 (bar_at): 流里的后复权 ÷ 末个已发布日的乘子 = 前复权 (末日 = 原价); 超额口径另 × I(末根) / I (开盘价 ÷ 上一行的 I, 高低收 ÷ 本行的 I, 高低再夹住实体:
// 实体 = 该根的相对池收益, 末根 = 前复权价), I = 流里的池等权逐行指数 (KlineStream::index).
// 视野: x 域 = 日数 × seg (全段历史, 不按个股上市区间), 换结果即复位到全段, 换资产保留 zoom, 双击 fit 贴全段; y 在换代 / 前缀增长 / 图例开关 / 换口径
// 时按**当前 x 窗口内**的已发布蜡烛 + 显示中的指数线重定 (plot_changed: 键 + 图例显隐), 之后不打扰.
// 光标 = 与左上图共享的 cursor_day (锚在交易日边界 x = day × seg): 同色 DragLineX 吸附整日, 双击落点, 拖哪边另一边同步; 光标日 [day−1, day]
// 染淡色竖带. 绝对口径叠加 池等权指数 I (x = t, 与蜡烛同格): 每帧按视野内个股首根蜡烛重锚; 再叠加滚动重锚指数线 (derive_ref, 键变才重算); 超额口径不叠 (按定义恒平).
// 两条指数线不参与双击 fit (NoFit), 只在显示时进上面的 y 贴合. 累计 rIC ic_cum [T] 走右轴 Y2 (x = t), 右轴每帧贴合当前 x 窗口内这段.
// 悬停报最近一根的时刻 / OHLC (所画口径) + 原价 / 持仓 R(t−1) / 池等权本根收益 / 两条指数线 / 个股相对滚动重锚线的偏移 / 累计 rIC
void plot_kline(TabInspectState &ui, const app::InspectResult &res, const app::KlineStream &ks, int &cursor_day, const char *title, const ImVec2 &size) {
  const HoldDer &d = ui.by_hold.val;
  const AssetDer &cr = ui.by_asset.val;
  const auto held = [](const std::vector<float> &r, size_t t) { return t >= 1 && t <= r.size() ? r[t - 1] : -1.f; }; // 第 t 根的持仓秩 R(t−1)
  const std::vector<base::Ymd> &dates = res.dates;
  const std::vector<float> &ic_cum = d.ic_cum;
  const uint64_t kgen = ui.by_asset.gen;
  const base::PrefixPub::Prefix pre = ks.prefix(kgen); // 未就绪 = 计数归零 (数组正在重建)
  const bool ready = pre.ready, excess = !ui.absolute;
  const size_t pub_days = pre.days, pub_pts = pre.pts;
  const int S = factor_level(res.lv).seg, days = res.scope.days, T = res.scope.T;
  assert(ic_cum.size() == static_cast<size_t>(T));
  const double x_dom = std::max(1, days) * static_cast<double>(S) * (1.0 + layers::kCursorPad);
  const double *xs = ks.x.data(), *ix = ks.index.data();
  const int n = static_cast<int>(pub_pts), te = static_cast<int>(pub_days) * S; // 已发布: 蜡烛 [0, n) / 指数行 [0, te)
  const auto ix_before = [&](size_t t) { return t > 0 ? ix[t - 1] : 1.0; };     // 行 t 之前的指数点位 (起点前 = 1)
  const double fwd = pub_days > 0 ? 1.0 / ks.adj[pub_days - 1] : 1.0, i_end = n > 0 ? ix[static_cast<size_t>(xs[n - 1])] : 1.0;
  const auto bar_at = [&](int i) {
    const size_t u = static_cast<size_t>(i), t = static_cast<size_t>(xs[i]);
    const double k = excess ? fwd * i_end / ix[t] : fwd, ko = excess ? fwd * i_end / ix_before(t) : fwd;
    const double o = ks.open[u] * ko, c = ks.close[u] * k;
    return kit::Ohlc{o, std::max({ks.high[u] * k, o, c}), std::min({ks.low[u] * k, o, c}), c};
  };
  // 滚动重锚指数线 (只绝对口径): 键 (代 / 已发布日数) 变才重算
  if (ready && !excess)
    ui.by_ref.update({kgen, pub_days}, [&](RefLine &r) { derive_ref(ks, S, T, pub_days, pub_pts, r); });
  const RefLine &rf = ui.by_ref.val;
  const bool ref_ok = !excess && ready && ui.by_ref.gen > 0 && std::get<0>(ui.by_ref.key) == kgen && rf.t1 > rf.t0;
  const bool refit = layers::plot_changed(title, ImHashData(&excess, sizeof(excess), ImHashData(&pub_days, sizeof(pub_days), ImHashData(&kgen, sizeof(kgen)))));
  kit::ThinPlot tp;
  if (!ImPlot::BeginPlot(title, size, ImPlotFlags_NoMenus))
    return;
  layers::CompactLegend cl;
  ImPlot::SetupLegend(ImPlotLocation_North, ImPlotLegendFlags_Horizontal); // 上沿居中: 左右两沿是两条竖轴的刻度
  ImPlot::SetupAxes(nullptr, nullptr, kit::kAxisThin, kit::kAxisThin);
  kit::DayAxis day_ax{dates, static_cast<double>(S), -0.5, {}, [&](double v) { // 日界 = 日首行前半格; 读数 = 最近一根 (全局行 = 日下标 × seg + 行, 蜡烛在整数 x) 的行末时刻
                        if (dates.empty())
                          return kit::When{};
                        const long g = std::clamp(std::lround(v), 0L, static_cast<long>(dates.size()) * S - 1);
                        return kit::when_at(dates, g / S, factor::geo_of(S).end_clock(static_cast<int>(g % S)) / 60);
                      }};
  setup_day_axis(day_ax);
  ImPlot::SetupAxisLimits(ImAxis_X1, 0, x_dom, ui.kline_x_res != res.gen ? ImPlotCond_Always : ImPlotCond_Once); // 换结果 → x 复位到全段历史; 换资产不动
  ui.kline_x_res = res.gen;
  ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_AuxDefault | kit::kAxisThin); // 累计 rIC (右轴)
  const ImPlotRange xr = GImPlot->CurrentPlot->Axes[ImAxis_X1].Range;                 // 本帧 x 视野 (交互前): 两条 y 轴都只贴它
  const auto fit_y = [](ImAxis y, double lo, double hi) {
    const double m = (hi > lo ? hi - lo : 1.0) * 0.05;
    ImPlot::SetupAxisLimits(y, lo - m, hi + m, ImPlotCond_Always);
  };
  if (const Rows w = rows_in(xr, 0, T); w.b > w.a) {
    const auto [lo, hi] = std::minmax_element(ic_cum.begin() + w.a, ic_cum.begin() + w.b);
    fit_y(ImAxis_Y2, *lo, *hi);
  }
  constexpr const char *kIdxName = "池等权指数", *kRefName = "指数 滚动重锚 (5d)", *kIcName = "累计 rIC";
  bool show_idx = false, show_ref = true; // 上帧图例显隐; Setup 阶段按 Items.ID 种子自己哈希 (同 plot_layers), 首帧取默认
  {
    ImPlotItemGroup &items = *GImPlot->CurrentItems;
    const auto on = [&](const char *id, bool &v) {
      if (const ImPlotItem *it = items.GetItem(ImHashStr(id, 0, items.ID)))
        v = it->Show;
    };
    on(kIdxName, show_idx);
    on(kRefName, show_ref);
  }
  if (refit && n > 0) { // y 贴合当前 x 窗口内的已发布蜡烛 + 显示中的指数线
    const int w0 = static_cast<int>(std::lower_bound(xs, xs + n, xr.Min) - xs), w1 = static_cast<int>(std::upper_bound(xs, xs + n, xr.Max) - xs);
    if (w1 > w0) {
      double lo = bar_at(w0).l, hi = bar_at(w0).h;
      for (int i = w0 + 1; i < w1; ++i) {
        const kit::Ohlc b = bar_at(i);
        lo = std::min(lo, b.l), hi = std::max(hi, b.h);
      }
      if (!excess && show_idx) { // 与下面画线同一重锚: 窗口内首根蜡烛
        const double k = bar_at(w0).c / ix[static_cast<size_t>(xs[w0])];
        for (const Rows w = rows_in(xr, 0, te); const int t : std::views::iota(w.a, w.b))
          lo = std::min(lo, ix[t] * k), hi = std::max(hi, ix[t] * k);
      }
      if (show_ref && ref_ok)
        for (const Rows w = rows_in(xr, rf.t0, rf.t1); const int t : std::views::iota(w.a, w.b)) {
          const double v = static_cast<double>(rf.line[static_cast<size_t>(t)]) * fwd;
          lo = std::min(lo, v), hi = std::max(hi, v);
        }
      fit_y(ImAxis_Y1, lo, hi);
    }
  }
  kit::thin_setup();
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  const ImPlotRect lim = ImPlot::GetPlotLimits();
  const Rows vis = rows_in(lim.X, 0, T);
  if (cursor_day >= 1 && cursor_day <= days) { // 光标日竖带 (先画, 不遮蜡烛)
    ImPlot::PushPlotClipRect();
    const ImVec2 p0 = ImPlot::PlotToPixels(static_cast<double>(cursor_day - 1) * S, lim.Y.Max), p1 = ImPlot::PlotToPixels(static_cast<double>(cursor_day) * S, lim.Y.Min);
    dl->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::fade(kit::kCursor, kit::kCursorBandA)));
    ImPlot::PopPlotClipRect();
  }
  // 图例项每帧都提交 (无数据 = 空线; 绝对口径三项, 超额口径只累计 rIC): 换代在途 / 视野内无蜡烛时图例不缺项, 拖资产条连续换资产时不闪
  double uk = 0.0; // 指数重锚系数 (价格 / 指数点); 0 = 视野内无蜡烛 (画空线) / 超额口径
  if (!excess) {
    struct Scaled { // 行 [t0, t0 + 点数) 的 v[t] · k (v = 指数点位 dv | 重锚线 fv)
      const double *dv;
      const float *fv;
      int t0;
      double k;
    };
    const auto scaled = [](int i, void *ud) {
      const Scaled &r = *static_cast<const Scaled *>(ud);
      const int t = r.t0 + i;
      return ImPlotPoint(static_cast<double>(t), (r.dv ? r.dv[t] : static_cast<double>(r.fv[t])) * r.k);
    };
    const Rows vi = rows_in(lim.X, 0, te);
    int nb = 0;
    const int ia = static_cast<int>(std::lower_bound(xs, xs + n, lim.X.Min) - xs);
    if (ia < n && xs[ia] <= lim.X.Max) {
      uk = bar_at(ia).c / ix[static_cast<size_t>(xs[ia])];
      nb = vi.b - vi.a;
    }
    Scaled si{ix, nullptr, vi.a, uk};
    ImPlot::SetNextLineStyle(kColIndex, 1.5f);
    ImPlot::HideNextItem(true, ImPlotCond_Once); // 默认隐藏 (带全区间历史), 点图例显; 重锚系数 uk 照算 (悬停仍报)
    ImPlot::PlotLineG(kIdxName, scaled, &si, nb, ImPlotItemFlags_NoFit);
    const Rows w = ref_ok ? rows_in(lim.X, rf.t0, rf.t1) : Rows{0, 0}; // 无线 → 空线
    Scaled sr{nullptr, rf.line.data(), w.a, fwd};
    ImPlot::SetNextLineStyle(kColRef, 1.5f);
    ImPlot::PlotLineG(kRefName, scaled, &sr, w.b - w.a, ImPlotItemFlags_NoFit);
  }
  ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
  ImPlot::SetNextLineStyle(kColIcHigh, 1.5f);
  if (ImPlot::BeginItem(kIcName, ImPlotItemFlags_NoFit, ImPlotCol_Line)) { // 逐段着色自绘: 新高蓝 → 回撤越深越红 (√ 归一, 连续渐变); 视野内每像素至多 2 段
    if (vis.b > vis.a) {
      const int step = std::max(1, static_cast<int>(static_cast<float>(vis.b - vis.a) / std::max(1.f, 2.f * ImPlot::GetPlotSize().x)));
      const float weight = ImPlot::GetItemData().LineWeight;
      ImVec2 p0 = ImPlot::PlotToPixels(vis.a, ic_cum[static_cast<size_t>(vis.a)]);
      for (int t = vis.a; t + 1 < vis.b;) {
        t = std::min(t + step, vis.b - 1);
        const ImVec2 p1 = ImPlot::PlotToPixels(t, ic_cum[static_cast<size_t>(t)]);
        const float w = d.ic_dd_max > 0.f ? std::sqrt(d.ic_dd[static_cast<size_t>(t)] / d.ic_dd_max) : 0.f;
        const ImVec4 c(kColIcHigh.x + (kColIcDd.x - kColIcHigh.x) * w, kColIcHigh.y + (kColIcDd.y - kColIcHigh.y) * w,
                       kColIcHigh.z + (kColIcDd.z - kColIcHigh.z) * w, kColIcHigh.w);
        dl->AddLine(p0, p1, ImGui::ColorConvertFloat4ToU32(c), weight);
        p0 = p1;
      }
    }
    ImPlot::EndItem();
  }
  ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
  if (ImPlot::FitThisFrame()) { // x 贴全段历史 (不是个股上市区间), y 贴全部蜡烛 (plot_candles)
    ImPlot::FitPointX(0.0);
    ImPlot::FitPointX(x_dom);
  }
  kit::plot_candles("##ohlc", std::span<const double>(xs, static_cast<size_t>(n)), 0.5, [&](size_t i) { // 指数线之后画, 蜡烛压在指数线上
    const size_t t = static_cast<size_t>(xs[i]);
    const float rp = held(cr.r, t); // 池内秩优先, 池外段用不看池的秩 (淡)
    return kit::Stick{bar_at(static_cast<int>(i)), rp >= 0.f ? r_color(rp) : r_color(held(cr.r_all, t), false)};
  });
  { // 共享光标 (与左上图同一个 cursor_day, 同色同交互): 锚在日边界, 拖动吸附整日, 双击落点; 底沿标光标日期
    double cx = static_cast<double>(cursor_day) * S;
    if (ImPlot::DragLineX(0, &cx, kit::kCursor, 2.f, ImPlotDragToolFlags_NoFit))
      cursor_day = std::clamp(static_cast<int>(std::lround(cx / S)), 0, days);
    else if (ImPlot::IsPlotHovered() && ImGui::IsMouseDoubleClicked(0))
      cursor_day = std::clamp(static_cast<int>(std::lround(ImPlot::GetPlotMousePos().x / S)), 0, days);
    ImPlot::TagX(static_cast<double>(cursor_day) * S, kit::kCursor, "%s", cursor_day ? base::dense(dates[static_cast<size_t>(cursor_day) - 1]).c_str() : "起点");
  }
  if (ImPlot::IsPlotHovered()) {
    const ImPlotPoint mp = ImPlot::GetPlotMousePos();
    if (n > 0) { // 最近一根
      int i = static_cast<int>(std::lower_bound(xs, xs + n, mp.x) - xs);
      if (i > 0 && (i == n || xs[i] - mp.x > mp.x - xs[i - 1]))
        --i;
      const size_t u = static_cast<size_t>(i), t = static_cast<size_t>(xs[i]);
      const kit::Ohlc b = bar_at(i);
      const float rp = held(cr.r, t), ra = held(cr.r_all, t);
      char when[32], ux[320] = "";
      day_ax.text(xs[i], when, sizeof(when));
      int ul = std::snprintf(ux, sizeof(ux), "\n%s  原价 C %.2f  池等权本根 %+.2f%%", excess ? "超额价 (÷ 池等权, 末根 = 前复权)" : "前复权", ks.close[u] / ks.adj[t / static_cast<size_t>(S)],
                             (ix[t] / ix_before(t) - 1.0) * 100.0);
      if (uk > 0.0)
        ul += std::snprintf(ux + ul, sizeof(ux) - static_cast<size_t>(ul), "\n池等权指数 %.2f (按视野首根重锚)", ix[t] * uk);
      if (ref_ok && static_cast<int>(t) >= rf.t0 && static_cast<int>(t) < rf.t1) {
        const double ref = static_cast<double>(rf.line[t]) * fwd;
        ul += std::snprintf(ux + ul, sizeof(ux) - static_cast<size_t>(ul), "\n青线 %.2f  相对偏移 %+.2f%%", ref, (b.c / ref - 1.0) * 100.0);
      }
      std::snprintf(ux + ul, sizeof(ux) - static_cast<size_t>(ul), "\n累计 rIC %.2f  回撤 %.2f", ic_cum[t], d.ic_dd[t]);
      if (rp >= 0.f)
        kit::tip("%s  O %.2f H %.2f L %.2f C %.2f\n持仓 R %.3f (G%d)%s", when, b.o, b.h, b.l, b.c, rp, r_group(rp) + 1, ux);
      else if (ra >= 0.f)
        kit::tip("%s  O %.2f H %.2f L %.2f C %.2f\n池外: 持仓 R %.3f (G%d)%s", when, b.o, b.h, b.l, b.c, ra, r_group(ra) + 1, ux); // 出 CS 池 / 当日无成交: 不看池的秩
      else
        kit::tip("%s  O %.2f H %.2f L %.2f C %.2f\n持仓 R 无值%s", when, b.o, b.h, b.l, b.c, ux);
    }
  }
  if (!ready || static_cast<int>(pub_days) < days) { // 流式进度 (图内右上角; 图例在上沿居中)
    char buf[48];
    std::snprintf(buf, sizeof(buf), "K 线 %zu/%d 天", ready ? pub_days : size_t{0}, days);
    const ImVec2 p = ImPlot::GetPlotPos();
    const float w = ImPlot::GetPlotSize().x - ImGui::CalcTextSize(buf).x - 6.f;
    dl->AddText(ImVec2(p.x + w, p.y + 4.f), ImGui::ColorConvertFloat4ToU32(kit::status_color(state::TaskStatus::Kind::Busy)), buf);
  }
  kit::thin_end();
}

// 左下两半 (rIC | alpha) 同一张分布图, 元素与图例序对仗: PDF (KLL, 阴影 + 线) / PDF 光滑拟合 (smooth_fit) / mean / 时序 (背景) / 分组 (仅 alpha).
//   时序: x = 时间铺满当前 x 轴, y = 值 [−max|s|, max|s|] → 当前 y 视野 (0 钉在纵向正中), 淡灰压在最底, NoFit (不动坐标自适应)
//   分组: 组边界竖切 PDF, 每段组色填充 (决策边界); 图例一项, 一键开关
//   图例序 = ImPlot 本帧首次登记序, 与画序解耦: 先 PlotDummy 按图例序登记, 再按画序 (时序 → 填充 → 线) 真画
//   x: 0 恒钉在横向正中 (follow_centered); 目标半宽 = x_half, 给 0 则贴 PDF 两端 max |x|

} // namespace alpha::gui::detail
