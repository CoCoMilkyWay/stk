// Tab Inspect — 见头文件
#include "gui/task_alpha/ui/TabInspect.hpp"
#include "factor/Expr.hpp"              // kOps / op_index (表达式着色)
#include "features/TimeIndex.hpp"       // L_1min_to_Clock (K 线横轴读数)
#include "gui/Tasks.hpp"                // StatusColor
#include "math/Pchip.hpp"               // pchip_dense (期限结构圆滑)
#include "math/distribution/PdfFit.hpp" // smooth_fit (分布光滑拟合)
#include "shared/Asset.hpp"             // AssetItem (资产代码 / 名称)

#include "gui/util/Chart.hpp" // DayAxis (日轴刻度)
#include "gui/util/Tip.hpp"
#include "imgui.h"
#include "implot.h"
#include "implot_internal.h" // BeginItem / FitPoint (自绘蜡烛)

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <vector>

namespace GUI::Alpha {

using namespace Layer;

namespace {

constexpr int K = factor::stat::kGroups;
using factor::stat::end_period;
using factor::stat::kBot;
using factor::stat::kTop;

constexpr ImVec4 kColIndex(0.55f, 0.47f, 0.15f, 0.40f);  // 右上 K 线叠加的 池等权指数线 (视野首根重锚; 背景, 深淡)
constexpr ImVec4 kColRef(0.15f, 0.45f, 0.48f, 0.40f);    // 右上 K 线叠加的滚动重锚指数线 (背景, 深淡)
constexpr ImVec4 kColIcHigh(0.30f, 0.60f, 1.00f, 0.85f); // 右上 K 线叠加的累计 rIC (右轴): 新高色
constexpr ImVec4 kColIcDd(1.00f, 0.25f, 0.25f, 0.85f);   // 同上: 全段最大回撤处的色 (中间按回撤渐变)
constexpr ImVec4 kColBuf(1.00f, 0.62f, 0.10f, 1.00f);    // 期限结构的缓冲多头 (偏橙)
constexpr double kTermSpan = 200.0;                      // 期限结构 y 半幅上限 (年化 %): 更大的线出界即裁

// 视野 r 内的评估期行 [a, b) ⊂ [lo, hi) (含右侧一行; 视野在域外 → 空)
struct Rows {
  int a, b;
};
Rows rows_in(const ImPlotRange &r, int lo, int hi) {
  const int a = std::clamp(static_cast<int>(std::floor(r.Min)), lo, hi);
  return {a, std::clamp(static_cast<int>(std::ceil(r.Max)) + 1, a, hi)};
}

// r16 → R ∈ [0,1] (与组号同向: 1 = G20 侧); 无效 → −1
float r_of(uint16_t r16) {
  if (r16 == factor::stat::kRankNone)
    return -1.f;
  return static_cast<float>(r16) / static_cast<float>(factor::stat::kRankMax);
}
// R → 组色; 池外 (pooled = false, 秩来自 rx_all) 半透明淡化; 无值 → 暗灰 (比中段灰暗, 分得开)
ImU32 r_color(float r, bool pooled = true) {
  if (r < 0.f)
    return IM_COL32(70, 70, 70, 255);
  ImVec4 c = lerp_color(r);
  c.w = pooled ? 1.f : 0.45f;
  return ImGui::ColorConvertFloat4ToU32(c);
}
int r_group(float r) { return factor::stat::grp_of(static_cast<unsigned>(std::lround(static_cast<double>(r) * factor::stat::kRankMax))); }

// "代码-市场 名称"; 全局 id 不在资产轴内 → "#id"
void asset_label(const FactorsUIContext &ctx, uint32_t gid, char *buf, size_t n) {
  if (ctx.assets && gid < ctx.assets->size()) {
    const AssetItem &it = (*ctx.assets)[gid];
    std::snprintf(buf, n, "%s-%s %s", it.asset_code.c_str(), it.exchange.c_str(), it.asset_name.c_str());
  } else {
    std::snprintf(buf, n, "#%u", gid);
  }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// 派生四级: 结果 → 持有期 → 光标日 → 资产 (UI 线程, 读结果快照, 键变才重算)
// ---------------------------------------------------------------------------------------------------------------------------------

// 结果级 (一趟 rx): 各资产全区间池内有效刻数 → fallback; TS 口径另记每行池内有效格 (rx 已按所评方向定向) 落 G20 / G1 的占比,
// 按行号沿交易日取均值 (该行无有效格的日不计)
void derive_res(const InspectResult &res, ResDer &o) {
  const int A = res.scope.A, T = res.scope.T, S = factor_level(res.lv).seg;
  assert(res.rx.size() == static_cast<size_t>(T) * A);
  std::vector<int> cnt(static_cast<size_t>(A), 0), nd(static_cast<size_t>(S), 0);
  std::vector<double> top(static_cast<size_t>(S), 0.0), bot(static_cast<size_t>(S), 0.0);
  for (int t = 0; t < T; ++t) {
    const uint16_t *row = res.rx.data() + static_cast<size_t>(t) * A;
    int n = 0, nt = 0, nb = 0;
    for (int a = 0; a < A; ++a) {
      if (row[a] == factor::stat::kRankNone)
        continue;
      const int g = factor::stat::grp_of(row[a]);
      ++cnt[static_cast<size_t>(a)], ++n, nt += g == K - 1, nb += g == 0;
    }
    if (!n)
      continue;
    const size_t s = static_cast<size_t>(t % S);
    top[s] += static_cast<double>(nt) / n, bot[s] += static_cast<double>(nb) / n, ++nd[s];
  }
  o = ResDer{};
  const auto it = std::max_element(cnt.begin(), cnt.end());
  o.fallback = *it > 0 ? static_cast<int>(it - cnt.begin()) : -1;
  if (res.frame != factor::stat::Frame::TS)
    return;
  o.occ_top.assign(static_cast<size_t>(S), std::numeric_limits<float>::quiet_NaN());
  o.occ_bot = o.occ_top;
  for (size_t s = 0; s < static_cast<size_t>(S); ++s)
    if (nd[s])
      o.occ_top[s] = static_cast<float>(top[s] / nd[s]), o.occ_bot[s] = static_cast<float>(bot[s] / nd[s]);
}

// 持有期级: 分层 / LS 线 = InspectResult::nav (净值引擎 Realize) 选定口径的日收益 (Layer::derive_layers) + 池指数点位 (pool_line 复利)
// + 逐行 rIC 的时序 / 累计 / 回撤 / 日内均 (rIC 分布 = InspectResult::ic_agg, IcPdfP 成品, Run 行小图是它的迷你版)
void derive_hold(const InspectResult &res, int hi, bool absolute, HoldDer &d) {
  d = HoldDer{};
  const int T = res.scope.T, days = res.scope.days, S = factor_level(res.lv).seg;
  assert(hi >= 0 && hi < res.n_hold && T == days * S && days >= 1);
  assert(res.nav.n == res.n_hold * kNavLines && res.nav.P == days && res.pool_line.n == res.n_hold && res.pool_line.P == T);
  const float *lay[kLayerLines], *ls[kLsLines];
  float turn[kLsLines];
  for (int i = 0; i < kLayerLines; ++i)
    lay[i] = res.nav_at(hi, (absolute ? 0 : kNavLayers) + i);
  for (int i = 0; i < kLsLines; ++i) {
    ls[i] = res.nav_at(hi, 2 * kNavLayers + (absolute ? 0 : kNavLs) + i);
    turn[i] = static_cast<float>(factor::stat::turn_annual(res.hold[hi], res.turn[hi].lv[i]));
  }
  derive_layers(d, res.dates, lay, ls, turn);
  const float *pool = res.pool_line.at(hi), *ric = res.ric_at(hi);
  d.pool_index.resize(static_cast<size_t>(T));
  d.ic_cum.resize(static_cast<size_t>(T));
  d.ic_dd.resize(static_cast<size_t>(T));
  d.ic_series.reserve(static_cast<size_t>(T));
  double nav = 1.0, ic_sum = 0.0, ic_peak = 0.0;
  std::vector<double> tod_s(static_cast<size_t>(S), 0.0);
  std::vector<int> tod_n(static_cast<size_t>(S), 0);
  for (int t = 0; t < T; ++t) {
    nav *= 1.0 + pool[t];
    d.pool_index[static_cast<size_t>(t)] = static_cast<float>(nav);
    if (!std::isnan(ric[t])) {
      d.ic_series.push_back(ric[t]);
      ic_sum += ric[t];
      tod_s[static_cast<size_t>(t % S)] += ric[t];
      ++tod_n[static_cast<size_t>(t % S)];
    }
    ic_peak = std::max(ic_peak, ic_sum);
    d.ic_cum[static_cast<size_t>(t)] = static_cast<float>(ic_sum);
    d.ic_dd[static_cast<size_t>(t)] = static_cast<float>(ic_peak - ic_sum);
    d.ic_dd_max = std::max(d.ic_dd_max, d.ic_dd[static_cast<size_t>(t)]);
  }
  d.tod_ic.assign(static_cast<size_t>(S), std::numeric_limits<float>::quiet_NaN());
  for (size_t s = 0; s < static_cast<size_t>(S); ++s)
    if (tod_n[s])
      d.tod_ic[s] = static_cast<float>(tod_s[s] / tod_n[s]);
}

// 光标日级 = 资产轴: 光标日 (day = 交易日下标) 各资产的日内均 R (有效刻平均) → 降序 (左 = G20 侧; 并列按池轴序); 当日无一有效刻的资产不列
void derive_day(const InspectResult &res, int day, DayDer &o) {
  const int A = res.scope.A, S = factor_level(res.lv).seg;
  assert(day >= 0 && day < res.scope.days && res.rx.size() == static_cast<size_t>(res.scope.T) * A);
  std::vector<float> mean(static_cast<size_t>(A), 0.f);
  std::vector<int> cnt(static_cast<size_t>(A), 0);
  for (int t = day * S; t < (day + 1) * S; ++t) {
    const uint16_t *row = res.rx.data() + static_cast<size_t>(t) * A;
    for (int a = 0; a < A; ++a) {
      const float v = r_of(row[a]);
      mean[static_cast<size_t>(a)] += v < 0.f ? 0.f : v;
      cnt[static_cast<size_t>(a)] += v >= 0.f;
    }
  }
  o = DayDer{};
  for (int a = 0; a < A; ++a)
    if (cnt[static_cast<size_t>(a)]) {
      mean[static_cast<size_t>(a)] /= static_cast<float>(cnt[static_cast<size_t>(a)]);
      o.order.push_back(a);
    }
  std::stable_sort(o.order.begin(), o.order.end(), [&](int x, int y) { return mean[static_cast<size_t>(x)] > mean[static_cast<size_t>(y)]; });
  o.gid.resize(o.order.size());
  o.r.resize(o.order.size());
  for (size_t i = 0; i < o.order.size(); ++i) {
    o.gid[i] = res.read_scope.axis.global(static_cast<size_t>(o.order[i]));
    o.r[i] = mean[static_cast<size_t>(o.order[i])];
  }
}

// 资产级: 选中资产 (池轴 sub) 的 R(t) [T]: r = 池内秩 (rx), r_all = 不看池的秩 (rx_all; 池外段靠它显示)
void derive_asset(const InspectResult &res, int sub, AssetDer &o) {
  const int A = res.scope.A, T = res.scope.T;
  assert(sub >= 0 && sub < A && res.rx.size() == static_cast<size_t>(T) * A && res.rx_all.size() == res.rx.size());
  o.r.resize(static_cast<size_t>(T));
  o.r_all.resize(static_cast<size_t>(T));
  for (int t = 0; t < T; ++t) {
    const size_t i = static_cast<size_t>(t) * A + static_cast<size_t>(sub);
    o.r[static_cast<size_t>(t)] = r_of(res.rx[i]);
    o.r_all[static_cast<size_t>(t)] = r_of(res.rx_all[i]);
  }
}

// 资产级的 K 线流请求 (gen = 资产级 gen): 读主池 (标签库: 目录 + 池轴) 沿结果日期表, 列 = 因子层 OHLC + ts_valid
KlineRequest kline_request(const InspectResult &res, const FeatureTable &ft, int sub, uint64_t gen) {
  assert(ft.lv == res.lv && "字段表层与结果层不符");
  KlineRequest q{.gen = static_cast<uint32_t>(gen), .scope = res.read_scope, .dates = res.dates, .sub = sub, .level = factor_level(res.lv).lvl};
  for (int i = 0; i < 4; ++i)
    q.col[i] = ft.b.ohlc[i].col;
  q.col[4] = ft.y.ts.col;
  return q;
}

// ---------------------------------------------------------------------------------------------------------------------------------
// 右上: 资产轴 + 选中资产的分钟 K 线 (因子具体怎么交易的)
// ---------------------------------------------------------------------------------------------------------------------------------

// 资产轴 (右上的头行条, 单行高): 一资产一格 x ∈ [i, i+1), 格色 = R 组色 (不足 1px 补到 1px); 定死全部资产, 不缩放 / 平移 / 框选.
// 光标 = 选中格中线 (pos < 0 = 选中资产当日无值, 不画); 按下即选中所指格, 按住拖动连续换 (ui.ax_scrub, 出条也跟随); 悬停报该格资产.
// 返回 pos 是否变 (调用方按 by_day.val.gid[pos] 换资产)
bool plot_asset_axis(InspectUIState &ui, const FactorsUIContext &ctx, int &pos, const ImVec2 &size) {
  const DayDer &ax = ui.by_day.val;
  const int n = static_cast<int>(ax.order.size());
  bool changed = false;
  ThinPlot tp;
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(0.f, 0.f)); // SetupFinish 才读, 包到 EndPlot
  if (!ImPlot::BeginPlot("##assets", size, ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoMouseText | ImPlotFlags_NoBoxSelect)) {
    ImPlot::PopStyleVar();
    return false;
  }
  ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_NoDecorations | ImPlotAxisFlags_Lock, ImPlotAxisFlags_NoDecorations | ImPlotAxisFlags_Lock);
  ImPlot::SetupAxisLimits(ImAxis_X1, 0, std::max(1, n), ImPlotCond_Always);
  ImPlot::SetupAxisLimits(ImAxis_Y1, 0, 1, ImPlotCond_Always);
  thin_setup();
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
    ImPlot::DragLineX(0, &cx, kColCursor, 2.f, ImPlotDragToolFlags_NoFit | ImPlotDragToolFlags_NoInputs);
  }
  if (n > 0 && ImPlot::IsPlotHovered()) {
    if (ImGui::IsMouseClicked(0))
      ui.ax_scrub = true;
    const int i = std::clamp(static_cast<int>(std::floor(ImPlot::GetPlotMousePos().x)), 0, n - 1);
    char name[96];
    asset_label(ctx, ax.gid[static_cast<size_t>(i)], name, sizeof(name));
    ImGui::SetTooltip("#%d/%d  %s  R %.3f (G%d)\n按下选中, 按住拖动连续换", i + 1, n, name, ax.r[static_cast<size_t>(i)],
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
  thin_end();
  ImPlot::PopStyleVar();
  return changed;
}

// K 线横轴: 全局行 (日下标 × seg + 行; 蜡烛在整数 x) → 最近一根的 "YYMMDD HH:MM" (行末分钟)
struct KlineAxis {
  const std::vector<misc::Ymd> *dates = nullptr;
  int seg = 0;
};
int minute_formatter(double v, char *buf, int size, void *ud) {
  const KlineAxis &ax = *static_cast<const KlineAxis *>(ud);
  const std::vector<misc::Ymd> &dates = *ax.dates;
  if (dates.empty())
    return std::snprintf(buf, size, "%g", v);
  const int S = ax.seg, days = static_cast<int>(dates.size());
  const long long g = std::clamp(static_cast<long long>(std::llround(v)), 0LL, static_cast<long long>(days) * S - 1);
  const int d = static_cast<int>(g / S), m = factor::geo_of(S).minute(static_cast<int>(g % S));
  const ClockTime ct = L_1min_to_Clock(static_cast<size_t>(m));
  return std::snprintf(buf, size, "%06d %02d:%02d", dates[static_cast<size_t>(d)] % 1000000, ct.hour, ct.minute);
}

// 滚动重锚指数线: line[t] = EMA_L(P)_{t−L} · exp(EMA_S(log(I_t / EMA_L(I)_{t−L}))). P = 选中资产 close 前值填充到逐行格 (无成交行持平), I = 池等权指数
// 等权指数 [T]. 基准取 L 分钟前的 EMA_L: 当前价不进基准 (近期偏移不被吸收), 基准本身平滑 (过去的高频波动不干扰当前); 指数偏移再 EMA_S 压指数自身
// 的分钟噪声 (个股侧 EMA_L(P) 已平滑, 不另压). 线 = "个股若跟着指数近期走应在的价", 自发贴住蜡烛, 蜡烛 − 线 = 个股相对指数的近期偏移.
// 跨日连续算 (EMA 不按日重置); pandas ewm(span, adjust=False) 口径: α = 2/(span+1), 首个样本起算. 只用已发布前缀 [0, pub_pts), 个股在
// [首根有效蜡烛, pub_days·S) 有值; 线定义域 [t0, t1) = [首根 + L, pub_days·S) (基准要 L 分钟前有值). 全量重算 (T ≤ 几万, 微秒级)
// L = kRefDays 交易日 (周级) = kRefDays · seg 行
constexpr int kRefDays = 5;    // L (交易日)
constexpr int kRefSmooth = 10; // S (行)
void derive_ref(const KlineStream &ks, int seg_rows, size_t pub_days, size_t pub_pts, const std::vector<float> &pool_idx, RefLine &r) {
  const size_t T = pool_idx.size(), seg = static_cast<size_t>(seg_rows), L = static_cast<size_t>(kRefDays) * seg;
  assert(pub_days * seg <= T); // 只按 pub word 读前缀, 不碰 vector 元数据 (worker 在 push_back)
  r.line.assign(T, 0.f);
  r.t0 = r.t1 = 0;
  if (pub_pts == 0)
    return;
  const size_t tf = static_cast<size_t>(ks.x[0]), te = pub_days * seg;
  assert(tf < te);
  if (tf + L >= te)
    return; // 已发布前缀还不够 L 分钟
  r.t0 = static_cast<int>(tf + L), r.t1 = static_cast<int>(te);
  const double aL = 2.0 / (static_cast<double>(L) + 1), aS = 2.0 / (kRefSmooth + 1);
  std::vector<double> ema_i(te), ema_p(te);
  ema_i[0] = static_cast<double>(pool_idx[0]);
  for (size_t t = 1; t < te; ++t) {
    assert(pool_idx[t] > 0.f);
    ema_i[t] = aL * pool_idx[t] + (1.0 - aL) * ema_i[t - 1];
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
    const double dev = std::log(static_cast<double>(pool_idx[t]) / ema_i[t - L]);
    sd = t == L ? dev : aS * dev + (1.0 - aS) * sd;
    if (t >= tf + L)
      r.line[t] = static_cast<float>(ema_p[t - L] * std::exp(sd));
  }
}

// K 线 (右上的下图): 选中资产沿全部交易日的分钟 OHLC, 画 KlineService 已发布前缀 (gen 配对; 换代在途照画空图, 轴不撤). 每根色 = 前一行 R(t−1)
// 组色 (ui.by_asset; 灰 = 无值): R(t) 在第 t 根收尾才可知, 这根走出来时持的是 R(t−1) 那组. 实心, 自绘 (ImPlot 一个 item 只能一色).
// 视野: x 域 = 日数 × seg (全段历史, 不按个股上市区间), 换代 (换资产 / 换结果) 即复位到全段, 双击 fit 同样贴全段; y 在换代 / 前缀增长 / 图例开关 / 换 Hold
// (池指数换线) 时按**当前 x 窗口内**的已发布蜡烛 + 显示中的指数线重定 (plot_changed: 键 + 图例显隐), 之后不打扰.
// 光标 = 与左上图共享的 cursor_day (锚在交易日边界 x = day × seg): 同色 DragLineX 吸附整日, 双击落点, 拖哪边另一边同步; 光标日 [day−1, day]
// 染淡色竖带. 叠加 池等权指数 pool_idx [T] (x = t, 与蜡烛同格): 每帧按视野内个股首根蜡烛重锚; 再叠加滚动重锚指数线 (derive_ref, 键变才重算).
// 两条指数线不参与双击 fit (NoFit), 只在显示时进上面的 y 贴合. 累计 rIC ic_cum [T] 走右轴 Y2 (x = t), 右轴每帧贴合当前 x 窗口内这段.
// 悬停报最近一根的时刻 / OHLC / 持仓 R(t−1) / 两条指数线 / 个股相对滚动重锚线的偏移 / 累计 rIC
void plot_kline(InspectUIState &ui, const InspectResult &res, const KlineStream &ks, int &cursor_day, const char *title, const ImVec2 &size) {
  const HoldDer &d = ui.by_hold.val;
  const AssetDer &cr = ui.by_asset.val;
  const auto held = [](const std::vector<float> &r, size_t t) { return t >= 1 && t <= r.size() ? r[t - 1] : -1.f; }; // 第 t 根的持仓秩 R(t−1)
  const std::vector<misc::Ymd> &dates = res.dates;
  const std::vector<float> &pool_idx = d.pool_index, &ic_cum = d.ic_cum;
  const uint64_t kgen = ui.by_asset.gen;
  const PrefixPub::Prefix pre = ks.prefix(kgen); // 未就绪 = 计数归零 (数组正在重建)
  const bool ready = pre.ready;
  const size_t pub_days = pre.days, pub_pts = pre.points;
  const int S = factor_level(res.lv).seg, days = res.scope.days, T = res.scope.T;
  const KlineAxis ax{&dates, S};
  assert(pool_idx.size() == static_cast<size_t>(T) && ic_cum.size() == pool_idx.size());
  const double x_dom = std::max(1, days) * static_cast<double>(S) * (1.0 + kCursorPad);
  // 滚动重锚指数线: 键 (代 / 已发布点数 / 持有期级) 变才重算
  if (ready)
    ui.by_ref.update({kgen, pub_pts, ui.by_hold.gen}, [&](RefLine &r) { derive_ref(ks, S, pub_days, pub_pts, pool_idx, r); });
  const RefLine &rf = ui.by_ref.val;
  const bool ref_ok = ready && ui.by_ref.gen > 0 && std::get<0>(ui.by_ref.key) == kgen && rf.t1 > rf.t0;
  const bool refit = plot_changed(title, ImHashData(&ui.by_hold.gen, sizeof(ui.by_hold.gen), ImHashData(&pub_days, sizeof(pub_days), ImHashData(&kgen, sizeof(kgen)))));
  ThinPlot tp;
  if (!ImPlot::BeginPlot(title, size, ImPlotFlags_NoMenus))
    return;
  CompactLegend cl;
  ImPlot::SetupLegend(ImPlotLocation_North, ImPlotLegendFlags_Horizontal); // 上沿居中: 左右两沿是两条竖轴的刻度
  ImPlot::SetupAxes(nullptr, nullptr, kAxisThin, kAxisThin);
  DayAxis day_ax{dates, static_cast<double>(S), -0.5, {}, minute_formatter, const_cast<KlineAxis *>(&ax)}; // 日界 = 日首行前半格
  setup_day_axis(day_ax);
  ImPlot::SetupAxisLimits(ImAxis_X1, 0, x_dom, ui.kline_x_gen != kgen ? ImPlotCond_Always : ImPlotCond_Once); // 换代 (换资产 / 换结果) → x 复位到全段历史
  ui.kline_x_gen = kgen;
  ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_AuxDefault | kAxisThin); // 累计 rIC (右轴)
  const ImPlotRange xr = GImPlot->CurrentPlot->Axes[ImAxis_X1].Range;            // 本帧 x 视野 (交互前): 两条 y 轴都只贴它
  const auto fit_y = [](ImAxis y, double lo, double hi) {
    const double m = (hi > lo ? hi - lo : 1.0) * 0.05;
    ImPlot::SetupAxisLimits(y, lo - m, hi + m, ImPlotCond_Always);
  };
  if (const Rows w = rows_in(xr, 0, T); w.b > w.a) {
    const auto [lo, hi] = std::minmax_element(ic_cum.begin() + w.a, ic_cum.begin() + w.b);
    fit_y(ImAxis_Y2, *lo, *hi);
  }
  const double *xs = ks.x.data();
  const int n = static_cast<int>(pub_pts);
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
      double lo = ks.low[static_cast<size_t>(w0)], hi = ks.high[static_cast<size_t>(w0)];
      for (int i = w0 + 1; i < w1; ++i)
        lo = std::min(lo, ks.low[static_cast<size_t>(i)]), hi = std::max(hi, ks.high[static_cast<size_t>(i)]);
      if (show_idx) { // 与下面画线同一重锚: 窗口内首根蜡烛
        const double k = ks.close[static_cast<size_t>(w0)] / static_cast<double>(pool_idx[static_cast<size_t>(xs[w0])]);
        for (const Rows w = rows_in(xr, 0, T); const int t : std::views::iota(w.a, w.b))
          lo = std::min(lo, pool_idx[static_cast<size_t>(t)] * k), hi = std::max(hi, pool_idx[static_cast<size_t>(t)] * k);
      }
      if (show_ref && ref_ok)
        for (const Rows w = rows_in(xr, rf.t0, rf.t1); const int t : std::views::iota(w.a, w.b))
          lo = std::min(lo, static_cast<double>(rf.line[static_cast<size_t>(t)])), hi = std::max(hi, static_cast<double>(rf.line[static_cast<size_t>(t)]));
      fit_y(ImAxis_Y1, lo, hi);
    }
  }
  thin_setup();
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  const ImPlotRect lim = ImPlot::GetPlotLimits();
  const Rows vis = rows_in(lim.X, 0, T);
  if (cursor_day >= 1 && cursor_day <= days) { // 光标日竖带 (先画, 不遮蜡烛)
    ImPlot::PushPlotClipRect();
    const ImVec2 p0 = ImPlot::PlotToPixels(static_cast<double>(cursor_day - 1) * S, lim.Y.Max), p1 = ImPlot::PlotToPixels(static_cast<double>(cursor_day) * S, lim.Y.Min);
    dl->AddRectFilled(p0, p1, IM_COL32(255, 128, 0, 28));
    ImPlot::PopPlotClipRect();
  }
  // 图例三项每帧都提交 (无数据 = 空线): 换代在途 / 视野内无蜡烛时图例不缺项, 拖资产条连续换资产时不闪
  double uk = 0.0; // 指数重锚系数 (价格 / 指数点); 0 = 视野内无蜡烛, 画空线
  {
    struct Rebased {
      const float *v;
      int t0;
      double k;
    };
    int nb = 0;
    const int ia = static_cast<int>(std::lower_bound(xs, xs + n, lim.X.Min) - xs);
    if (ia < n && xs[ia] <= lim.X.Max) {
      uk = ks.close[static_cast<size_t>(ia)] / static_cast<double>(pool_idx[static_cast<size_t>(xs[ia])]);
      nb = vis.b - vis.a;
    }
    Rebased rb{pool_idx.data(), vis.a, uk};
    const auto rebased = [](int i, void *ud) {
      const Rebased &r = *static_cast<const Rebased *>(ud);
      const int t = r.t0 + i;
      return ImPlotPoint(static_cast<double>(t), r.v[t] * r.k);
    };
    ImPlot::SetNextLineStyle(kColIndex, 1.5f);
    ImPlot::HideNextItem(true, ImPlotCond_Once); // 默认隐藏 (带全区间历史), 点图例显; 重锚系数 uk 照算 (悬停仍报)
    ImPlot::PlotLineG(kIdxName, rebased, &rb, nb, ImPlotItemFlags_NoFit);
  }
  {
    const Rows w = ref_ok ? rows_in(lim.X, rf.t0, rf.t1) : Rows{0, 0}; // 无线 → 空线
    ImPlot::SetNextLineStyle(kColRef, 1.5f);
    ImPlot::PlotLine(kRefName, rf.line.data() + w.a, w.b - w.a, 1.0, static_cast<double>(w.a), ImPlotItemFlags_NoFit);
  }
  ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
  ImPlot::SetNextLineStyle(kColIcHigh, 1.5f);
  if (ImPlot::BeginItem(kIcName, ImPlotItemFlags_NoFit, ImPlotCol_Line)) { // 逐段着色自绘: 新高蓝 → 回撤越深越红 (√ 归一, 连续渐变); 视野内每像素至多 2 段
    if (vis.b > vis.a) {
      const int step = std::max(1, static_cast<int>(static_cast<float>(vis.b - vis.a) / std::max(1.f, 2.f * ImPlot::GetPlotSize().x)));
      const float wt = ImPlot::GetItemData().LineWeight;
      ImVec2 p0 = ImPlot::PlotToPixels(vis.a, ic_cum[static_cast<size_t>(vis.a)]);
      for (int t = vis.a; t + 1 < vis.b;) {
        t = std::min(t + step, vis.b - 1);
        const ImVec2 p1 = ImPlot::PlotToPixels(t, ic_cum[static_cast<size_t>(t)]);
        const float w = d.ic_dd_max > 0.f ? std::sqrt(d.ic_dd[static_cast<size_t>(t)] / d.ic_dd_max) : 0.f;
        const ImVec4 c(kColIcHigh.x + (kColIcDd.x - kColIcHigh.x) * w, kColIcHigh.y + (kColIcDd.y - kColIcHigh.y) * w,
                       kColIcHigh.z + (kColIcDd.z - kColIcHigh.z) * w, kColIcHigh.w);
        dl->AddLine(p0, p1, ImGui::ColorConvertFloat4ToU32(c), wt);
        p0 = p1;
      }
    }
    ImPlot::EndItem();
  }
  ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
  if (n > 0 && ImPlot::BeginItem("##ohlc", ImPlotItemFlags_NoLegend)) { // 指数线之后画, 蜡烛压在指数线上
    if (ImPlot::FitThisFrame()) {                                       // x 贴全段历史 (不是个股上市区间), y 贴全部蜡烛
      ImPlot::FitPointX(0.0);
      ImPlot::FitPointX(x_dom);
      for (int i = 0; i < n; ++i) {
        ImPlot::FitPoint(ImPlotPoint(xs[i], ks.low[static_cast<size_t>(i)]));
        ImPlot::FitPoint(ImPlotPoint(xs[i], ks.high[static_cast<size_t>(i)]));
      }
    }
    const int i0 = static_cast<int>(std::lower_bound(xs, xs + n, lim.X.Min - 1.0) - xs), i1 = static_cast<int>(std::upper_bound(xs, xs + n, lim.X.Max + 1.0) - xs);
    for (int i = i0; i < i1; ++i) {
      const size_t u = static_cast<size_t>(i), t = static_cast<size_t>(xs[i]);
      const double o = ks.open[u], h = ks.high[u], l = ks.low[u], c = ks.close[u];
      const float rp = held(cr.r, t); // 池内秩优先, 池外段用不看池的秩 (淡)
      const ImU32 col = rp >= 0.f ? r_color(rp) : r_color(held(cr.r_all, t), false);
      dl->AddLine(ImPlot::PlotToPixels(xs[i], l), ImPlot::PlotToPixels(xs[i], h), col);
      ImVec2 a = ImPlot::PlotToPixels(xs[i] - 0.5, o), b = ImPlot::PlotToPixels(xs[i] + 0.5, c);
      if (std::abs(b.y - a.y) < 1.f) { // 身体至少 1px
        const float mid = (a.y + b.y) * 0.5f;
        a.y = mid - 0.5f, b.y = mid + 0.5f;
      }
      dl->AddRectFilled(a, b, col);
    }
    ImPlot::EndItem();
  }
  { // 共享光标 (与左上图同一个 cursor_day, 同色同交互): 锚在日边界, 拖动吸附整日, 双击落点; 底沿标光标日期
    double cx = static_cast<double>(cursor_day) * S;
    if (ImPlot::DragLineX(0, &cx, kColCursor, 2.f, ImPlotDragToolFlags_NoFit))
      cursor_day = std::clamp(static_cast<int>(std::lround(cx / S)), 0, days);
    else if (ImPlot::IsPlotHovered() && ImGui::IsMouseDoubleClicked(0))
      cursor_day = std::clamp(static_cast<int>(std::lround(ImPlot::GetPlotMousePos().x / S)), 0, days);
    ImPlot::TagX(static_cast<double>(cursor_day) * S, kColCursor, "%s", cursor_day ? misc::dense(dates[static_cast<size_t>(cursor_day) - 1]).c_str() : "起点");
  }
  if (ImPlot::IsPlotHovered()) {
    const ImPlotPoint mp = ImPlot::GetPlotMousePos();
    if (n > 0) { // 最近一根
      int i = static_cast<int>(std::lower_bound(xs, xs + n, mp.x) - xs);
      if (i > 0 && (i == n || xs[i] - mp.x > mp.x - xs[i - 1]))
        --i;
      const size_t u = static_cast<size_t>(i), t = static_cast<size_t>(xs[i]);
      const float rp = held(cr.r, t), ra = held(cr.r_all, t);
      char when[32], ux[224] = "";
      minute_formatter(xs[i], when, sizeof(when), const_cast<KlineAxis *>(&ax));
      int ul = 0;
      if (uk > 0.0)
        ul += std::snprintf(ux + ul, sizeof(ux) - static_cast<size_t>(ul), "\n池等权指数 %.2f (按视野首根重锚)", pool_idx[t] * uk);
      if (ref_ok && static_cast<int>(t) >= rf.t0 && static_cast<int>(t) < rf.t1) {
        const double ref = rf.line[t];
        ul += std::snprintf(ux + ul, sizeof(ux) - static_cast<size_t>(ul), "\n青线 %.2f  相对偏移 %+.2f%%", ref, (ks.close[u] / ref - 1.0) * 100.0);
      }
      std::snprintf(ux + ul, sizeof(ux) - static_cast<size_t>(ul), "\n累计 rIC %.2f  回撤 %.2f", ic_cum[t], d.ic_dd[t]);
      if (rp >= 0.f)
        ImGui::SetTooltip("%s  O %.2f H %.2f L %.2f C %.2f\n持仓 R %.3f (G%d)%s", when, ks.open[u], ks.high[u], ks.low[u], ks.close[u], rp, r_group(rp) + 1, ux);
      else if (ra >= 0.f)
        ImGui::SetTooltip("%s  O %.2f H %.2f L %.2f C %.2f\n池外: 持仓 R %.3f (G%d)%s", when, ks.open[u], ks.high[u], ks.low[u], ks.close[u], ra, r_group(ra) + 1,
                          ux); // 出 CS 池 / 当日无成交: 不看池的秩
      else
        ImGui::SetTooltip("%s  O %.2f H %.2f L %.2f C %.2f\n持仓 R 无值%s", when, ks.open[u], ks.high[u], ks.low[u], ks.close[u], ux);
    }
  }
  if (!ready || static_cast<int>(pub_days) < days) { // 流式进度 (图内右上角; 图例在上沿居中)
    char buf[48];
    std::snprintf(buf, sizeof(buf), "K 线 %zu/%d 天", ready ? pub_days : size_t{0}, days);
    const ImVec2 p = ImPlot::GetPlotPos();
    const float w = ImPlot::GetPlotSize().x - ImGui::CalcTextSize(buf).x - 6.f;
    dl->AddText(ImVec2(p.x + w, p.y + 4.f), ImGui::ColorConvertFloat4ToU32(StatusColor(TaskStatus::Kind::Busy)), buf);
  }
  thin_end();
}

// 左下两半 (rIC | alpha) 同一张分布图, 元素与图例序对仗: PDF (KLL, 阴影 + 线) / PDF 光滑拟合 (smooth_fit) / mean / 时序 (背景) / 分组 (仅 alpha).
//   时序: x = 时间铺满当前 x 轴, y = 值 [−max|s|, max|s|] → 当前 y 视野 (0 钉在纵向正中), 淡灰压在最底, NoFit (不动坐标自适应)
//   分组: 组边界竖切 PDF, 每段组色填充 (决策边界); 图例一项, 一键开关
//   图例序 = ImPlot 本帧首次登记序, 与画序解耦: 先 PlotDummy 按图例序登记, 再按画序 (时序 → 填充 → 线) 真画
//   x: 0 恒钉在横向正中 (follow_centered); 目标半宽 = x_half, 给 0 则贴 PDF 两端 max |x|
struct DistView {
  const char *title, *x_label, *series_label;
  const AggPdf &pdf;
  const std::vector<float> &series; // 时序 (行序)
  double mean;
  double x_half = 0.0;
  const AlphaDist *bands = nullptr; // 非空 = 分组 (边界 / 组占比 / 组均)
};
void plot_dist(const DistView &v, const ImVec2 &size) {
  const ImGuiID key = ImHashData(v.pdf.y.data(), v.pdf.y.size() * sizeof(float), ImHashStr(v.title));
  fit_on_change(v.title, key, {ImAxis_Y1});
  ThinPlot tp;
  if (!ImPlot::BeginPlot(v.title, size, ImPlotFlags_NoMenus))
    return;
  CompactLegend cl;
  const AggPdf &p = v.pdf;
  const int np = static_cast<int>(p.n_pts);
  ImPlot::SetupAxes(nullptr, nullptr, kAxisThin, kAxisThin);
  {
    double half = v.x_half;
    if (half <= 0.0 && np > 0)
      half = std::max(std::abs(static_cast<double>(p.x[0])), std::abs(static_cast<double>(p.x[static_cast<size_t>(np) - 1])));
    follow_centered(ImAxis_X1, half > 0.0 ? half : 1.0); // 无 PDF / 退化在 0 点 → 单位半宽占位
  }
  ImPlot::SetupLegend(ImPlotLocation_NorthWest, ImPlotLegendFlags_None);
  thin_setup();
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
    legend(kBands, group_color(K - 1));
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
        ImPlot::SetNextFillStyle(group_color(k), 0.6f);
        ImPlot::PlotShaded(kBands, sx.data(), sy.data(), static_cast<int>(sx.size()), 0.0);
      }
    }
    ImPlot::SetNextLineStyle(col_pdf, 2.0f);
    ImPlot::PlotLine(kPdf, px, py, np);
    static std::vector<float> fit;
    math::smooth_fit(p, fit);
    ImPlot::SetNextLineStyle(col_fit, 1.5f);
    ImPlot::PlotLine(kFit, px, fit.data(), np);
  }
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(ImVec4(0.6f, 0.6f, 0.6f, 0.8f), 1.0f);
  ImPlot::PlotInfLines("##zero", &zero, 1);
  ImPlot::SetNextLineStyle(col_mean, 1.5f);
  ImPlot::PlotInfLines(kMean, &v.mean, 1);
  if (np > 3 && ImPlot::IsPlotHovered()) {
    const float x = static_cast<float>(ImPlot::GetPlotMousePos().x);
    const int i = std::clamp(static_cast<int>(std::lower_bound(p.x.data(), p.x.data() + np, x) - p.x.data()), 0, np - 1);
    if (!v.bands) {
      ImGui::SetTooltip("%s %+.4g  density %.3f", v.x_label, x, p.y[static_cast<size_t>(i)]);
    } else {
      const AlphaDist &b = *v.bands;
      const int k = static_cast<int>(std::upper_bound(b.bound, b.bound + K - 1, x) - b.bound);
      ImGui::SetTooltip("%s %+.4g  density %.3f\nG%d  [%+.4g, %+.4g]  占全体 %.1f%%  组均 %+.4g", v.x_label, x, p.y[static_cast<size_t>(i)], k + 1,
                        k ? b.bound[k - 1] : b.lo, k + 1 < K ? b.bound[k] : b.hi, 100.f * b.share[k], b.gmean[k]);
    }
  }
  thin_end();
}

// 左下左半: rIC 分布 — 逐行 rank IC 当随机变量 (与顶部 stat 同一组样本); x 默认 ±0.5, 0 居中: 换持有期 / 因子时分布位置可直接比
void plot_ic(const InspectResult &res, const HoldDer &d, int hi, const ImVec2 &size) {
  plot_dist({"rIC 分布###ic", "IC", "rIC(t)", res.ic_agg[hi], d.ic_series, res.hold[hi].ric.mean, 0.5, nullptr}, size);
}

// 左下右半: 因子分布 — 池内有效格的 alpha; PDF 截 0.4% ~ 99.6% → x 半宽贴 PDF 两端 max |alpha| 即按主体缩放 (0 居中); 时序 = 逐行截面均值; 组边界竖切分组
void plot_alpha(const InspectResult &res, const ImVec2 &size) {
  const AlphaDist &a = res.alpha_dist;
  plot_dist({"因子分布###alpha", "alpha", "alpha(t)", a.pdf, a.series, a.mean, 0.0, &a}, size);
}

// 交易时段 (钟点分钟 = 时 × 60 + 分; 时刻表 orders/L2DataType.hpp + features/TimeIndex.hpp)
constexpr int kOpenCall = MORNING_START_MIN;                                                                          // 09:15 开盘集合竞价
constexpr int kOpenMatch = L2::MORNING_MATCHING_START_HOUR * 60 + L2::MORNING_MATCHING_START_MINUTE;                  // 09:25 开盘撮合
constexpr int kContAm = L2::CONTINUOUS_TRADING_MORNING_START_HOUR * 60 + L2::CONTINUOUS_TRADING_MORNING_START_MINUTE; // 09:30 连续竞价
constexpr int kLunch = MORNING_END_MIN;                                                                               // 11:30 午休
constexpr int kContPm = AFTERNOON_START_MIN;                                                                          // 13:00 连续竞价
constexpr int kCloseCall = AFTERNOON_END_MIN;                                                                         // 14:57 收盘集合竞价
constexpr int kClose = L2::CLOSING_CALL_AUCTION_END_HOUR * 60 + L2::CLOSING_CALL_AUCTION_END_MINUTE;                  // 15:00 收盘
struct Session {
  int a, b; // [a, b) 钟点分钟
  const char *name;
  ImU32 bg; // 底色; 0 = 不涂 (连续竞价)
};
constexpr Session kSessions[] = {
    {kOpenCall, kOpenMatch, "开盘集合竞价", IM_COL32(255, 170, 60, 36)},
    {kOpenMatch, kContAm, "开盘撮合", IM_COL32(255, 170, 60, 16)},
    {kContAm, kLunch, "连续竞价", 0},
    {kLunch, kContPm, "午休", IM_COL32(0, 0, 0, 90)},
    {kContPm, kCloseCall, "连续竞价", 0},
    {kCloseCall, kClose, "收盘集合竞价", IM_COL32(255, 170, 60, 36)},
};
// 层 g 第 t 行覆盖的钟点 [a, b): b = 行末分钟的钟点 + 1 (行末时刻 = 调仓时点), a = 行首分钟的钟点 (分钟箱不跨午休; 日层一行 = 全天)
struct RowSpan {
  double a, b;
};
RowSpan row_span(const Geo &g, int t) {
  const auto at = [](int m) {
    const ClockTime c = L_1min_to_Clock(static_cast<size_t>(m));
    return c.hour * 60.0 + c.minute;
  };
  return {at(t ? g.minute(t - 1) + 1 : 0), at(g.minute(t)) + 1.0};
}
int hm_text(char *buf, size_t n, double m) {
  const int v = static_cast<int>(std::lround(m));
  return std::snprintf(buf, n, "%02d:%02d", v / 60, v % 60);
}

// 右下左半: 日内 rIC — 当前 Hold 的逐行 rIC 按行号沿全部交易日取均值 (HoldDer::tod_ic, 只计 ok 行; 无样本的行不画).
//   横轴 = 钟点 (09:15–15:00 连同午休): 底色分段画出交易时段 (kSessions), 段界竖线, 放得下的段名标在上沿;
//   一行一柱, 右缘 = 行末时刻 (调仓时点), 宽 = 该行覆盖的分钟 (L_1min 1 分钟; 至少 1 px), 封顶横轴视野的 1/40 (粗层 / 日层只占行末一截).
//   TS 口径另叠 G20 / G1 各行的平均占用率 (Y2 %, 刻度在左沿; 均匀 = 5%; 点在柱中, 午休断开): 时序分位的端组随日内时刻挤满 / 挤空; 行少时画节点圆点 (日层 = 收盘建仓一点).
//   无图例 (上沿留给段名), 悬停报所在时段 + 最近一行的读数
void plot_tod(const HoldDer &d, const ResDer &occ, const ImVec2 &size) {
  const int S = static_cast<int>(d.tod_ic.size());
  assert(S >= 1);
  const bool has_occ = !occ.occ_top.empty();
  assert(!has_occ || (occ.occ_top.size() == static_cast<size_t>(S) && occ.occ_bot.size() == static_cast<size_t>(S)));
  const char *title = "日内 rIC###tod";
  fit_on_change(title, ImHashData(d.tod_ic.data(), sizeof(float) * d.tod_ic.size(), ImHashData(occ.occ_top.data(), sizeof(float) * occ.occ_top.size())),
                {ImAxis_Y1, ImAxis_Y2});
  ThinPlot tp;
  if (!ImPlot::BeginPlot(title, size, ImPlotFlags_NoMenus | ImPlotFlags_NoLegend))
    return;
  const Geo g = factor::geo_of(S);
  std::vector<RowSpan> rs(static_cast<size_t>(S));
  for (int s = 0; s < S; ++s)
    rs[static_cast<size_t>(s)] = row_span(g, s);
  constexpr double kPad = 15.0, kFitPad = 0.12; // 两端留白 (分钟) / y 贴合上下留白 (占跨度): 日层只一柱也不贴边
  const double x_lo = kOpenCall - kPad, x_hi = kClose + kPad;
  const auto fit_y = [](double lo, double hi) { // 当前 y 轴贴 [lo, hi] 并上下留白 (FitThisFrame 内调)
    const double m = (hi > lo ? hi - lo : 1e-3) * kFitPad;
    ImPlot::FitPointY(lo - m);
    ImPlot::FitPointY(hi + m);
  };
  const double ticks[] = {kContAm, kContAm + 60, kLunch, kContPm, kContPm + 60};
  char tick_s[std::size(ticks)][8];
  const char *tick_p[std::size(ticks)];
  for (size_t i = 0; i < std::size(ticks); ++i)
    hm_text(tick_s[i], sizeof(tick_s[i]), ticks[i]), tick_p[i] = tick_s[i];
  ImPlot::SetupAxes(nullptr, nullptr, kAxisThin, kAxisThin);
  ImPlot::SetupAxisTicks(ImAxis_X1, ticks, static_cast<int>(std::size(ticks)), tick_p);
  ImPlot::SetupAxisLimitsConstraints(ImAxis_X1, x_lo, x_hi);
  follow_limits(ImAxis_X1, x_lo, x_hi);
  if (has_occ)
    ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_AuxDefault | kAxisThin);
  thin_setup();
  const ImVec2 pp = ImPlot::GetPlotPos(), ps = ImPlot::GetPlotSize();
  { // 时段底色 + 段界 + 段名 (段宽放得下才标)
    ImDrawList *dl = ImPlot::GetPlotDrawList();
    const ImU32 c_txt = ImGui::GetColorU32(ImGuiCol_TextDisabled);
    ImPlot::PushPlotClipRect();
    for (const Session &s : kSessions) {
      const float xa = ImPlot::PlotToPixels(s.a, 0.0).x, xb = ImPlot::PlotToPixels(s.b, 0.0).x;
      if (s.bg)
        dl->AddRectFilled(ImVec2(xa, pp.y), ImVec2(xb, pp.y + ps.y), s.bg);
      if (s.a != kOpenCall)
        dl->AddLine(ImVec2(xa, pp.y), ImVec2(xa, pp.y + ps.y), IM_COL32(255, 255, 255, 40));
      if (const ImVec2 ts = ImGui::CalcTextSize(s.name); ts.x + 4.f <= xb - xa)
        dl->AddText(ImVec2(0.5f * (xa + xb - ts.x), pp.y + 2.f), c_txt, s.name);
    }
    ImPlot::PopPlotClipRect();
  }
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(ImVec4(0.5f, 0.5f, 0.5f, 0.6f), 1.f);
  ImPlot::PlotInfLines("##tod_zero", &zero, 1, ImPlotInfLinesFlags_Horizontal);
  const double cap = ImPlot::GetPlotLimits().X.Size() / 40.0;                 // 柱宽封顶 = 横轴视野的 1/40
  std::vector<double> bw(static_cast<size_t>(S)), xm(static_cast<size_t>(S)); // 各行柱宽 / 柱中 (钟点分钟)
  for (size_t s = 0; s < static_cast<size_t>(S); ++s)
    bw[s] = std::min(rs[s].b - rs[s].a, cap), xm[s] = rs[s].b - 0.5 * bw[s];
  const ImVec4 bar_col(kColLS.x, kColLS.y, kColLS.z, 0.6f);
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
    const ImU32 c = ImGui::GetColorU32(bar_col);
    for (size_t s = 0; s < static_cast<size_t>(S); ++s) {
      if (std::isnan(d.tod_ic[s]))
        continue;
      const ImVec2 p0 = ImPlot::PlotToPixels(rs[s].b - bw[s], d.tod_ic[s]), p1 = ImPlot::PlotToPixels(rs[s].b, 0.0);
      dl->AddRectFilled(ImVec2(std::min(p0.x, p1.x - 1.f), std::min(p0.y, p1.y)), ImVec2(p1.x, std::max(p0.y, p1.y)), c);
    }
    ImPlot::EndItem();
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
    line("G20 占用", kColTop, lt);
    line("G1 占用", kColBottom, lb);
    ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
  }
  if (ImPlot::IsPlotHovered()) {
    const double mx = ImPlot::GetPlotMousePos().x;
    size_t r = 0; // 柱中离鼠标最近的行
    for (size_t s = 1; s < static_cast<size_t>(S); ++s)
      if (std::abs(xm[s] - mx) < std::abs(xm[r] - mx))
        r = s;
    char t0[8], t1[8], tm[8];
    hm_text(t0, sizeof(t0), rs[r].a), hm_text(t1, sizeof(t1), rs[r].b), hm_text(tm, sizeof(tm), mx);
    const Session *ss = nullptr;
    for (const Session &s : kSessions)
      if (mx >= s.a && mx < s.b)
        ss = &s;
    ImGui::BeginTooltip();
    ImGui::TextDisabled("%s  %s", tm, ss ? ss->name : "休市");
    if (std::isnan(d.tod_ic[r]))
      ImGui::Text("行 %s–%s  rIC 无样本", t0, t1);
    else
      ImGui::Text("行 %s–%s  rIC %+.4f", t0, t1, d.tod_ic[r]);
    if (has_occ) {
      ImGui::TextColored(kColTop, "G20 占用 %.1f%%", 100.0 * occ.occ_top[r]);
      ImGui::SameLine();
      ImGui::TextColored(kColBottom, "G1 占用 %.1f%%", 100.0 * occ.occ_bot[r]);
    }
    ImGui::EndTooltip();
  }
  thin_end();
}

// 期限结构的就近命中: 悬停时收可见数据点 (线 c × 金额段 q × 持有期 i), 留离鼠标最近且 ≤ kPick 像素的那个; BeginPlot 之后构造
struct Pick {
  static constexpr float kPick = 10.f;
  const bool hovered = ImPlot::IsPlotHovered();
  const ImVec2 mouse = ImGui::GetMousePos();
  float d2 = kPick * kPick;
  int c = -1, q = 0, i = 0; // c < 0 = 未命中
  ImVec2 px;
  void offer(double x, double y, int c_, int q_, int i_) {
    const ImVec2 p = ImPlot::PlotToPixels(x, y);
    const float dx = p.x - mouse.x, dy = p.y - mouse.y;
    if (dx * dx + dy * dy < d2)
      d2 = dx * dx + dy * dy, c = c_, q = q_, i = i_, px = p;
  }
  void ring(const ImVec4 &col) const { // 命中点高亮圈
    ImPlot::PushPlotClipRect();
    ImPlot::GetPlotDrawList()->AddCircle(px, 6.f, ImGui::ColorConvertFloat4ToU32(col), 0, 2.f);
    ImPlot::PopPlotClipRect();
  }
};

// 右下: 期限结构 = 全部持有期的 多空 (= ½ (做多端组超额 + 做空端组的 −做多超额)) / 缓冲多头 (该持有期净多头最优的调仓缓冲本)
//   均值, PCHIP 圆滑折线 + 节点圆点. 两线 × (毛 + 全部金额段) 一次画全 (无冲击最淡, 金额段越大线越粗越深), 成本只在这张图出现; 默认只显 无冲击 + 首个金额段.
// 另一条池均线 (池等权做多的绝对年化, 与因子无关; 不扣成本 = "池均 无冲击"): 看池本身在各持有期的漂移, 与超额线同轴对照.
// y 轴 0 恒居中: 半幅 = 可见线节点的 |年化| 最大 (留边, 夹在 kTermSpan 内).
// 图例 = 自绘矩阵 (ImPlot 图例只能单列 / 单行), 右下: 行 = 线 (多空 / 缓冲多头 / 池均), 列 = 金额段 (无冲击 / 各金额), 格 = 该线色块;
//   点格切该线, 点行头 / 列头切整行 / 整列 (有显示的 → 全隐, 否则全显); 悬停格 / 头 → 对应线加粗 (下帧)
// 口径 = Stat 契约【持仓口径】的每期真实收益 (所评方向; 端 = end_period = HoldStat::grp 两端; ls_period = Σ ls / 全部行, 不触发行记 0).
// 净线 = 毛 − 该本该持有期均摊换手成本 (Stat 账集流水 (factor/Stat/Book.hpp) pnl(本, 金额段), 含税佣与冲击 (Fee); 成本都使线下移;
// 多空本的流水 = 两端均): 纯派生, 现算. 均摊成本随 h 变 (交接与否 / 每期换手量随 h 变), 所以每 h 一份流水 (各金额段同一份量).
//   毛 多空 的样本是 J ∧ ok 行, 成本的样本是端成员 ∧ 标签有效格 (与组计数同口径)
// 缓冲多头: 每个 (持有期, 金额段) 一张 BufGrid (与因子表 buf~ / 左侧热力图同一份), 挑该段净多头最优的本 (buf_best; 毛列按毛挑); 锚点型从不交接, 即持仓率前 M 整建整平
// e = 毛二级 hold[n_hold] + 换手流水 turn[n_hold] (各金额段冲击齐备) + 调仓缓冲 buf[n_hold]. n < 3 的持有期不作节点.
// pool_ann[n_hold] = 池等权指数各持有期的算术年化 (InspectResult::pool_ann, 绝对口径; 与因子无关); nullptr = 不画 (Factors 表 stat 无此项)
// 悬停: 就近命中一个可见数据点 (线 × 金额段 × 持有期, Pick) → 高亮圈 + 该点的账 (bp/期): 毛 → 费率 / 换手 → 均摊 → 净 → × 期数 = 画的年化
void plot_term(const EvalStat &e, const float *pool_ann, const Fee &fee, int sel_hold, const char *source, const ImVec2 &size) {
  const factor::stat::HoldStat *hs = e.hold;
  const TurnStat *turn = e.turn;
  const int n_hold = e.n_hold;
  assert(n_hold >= 1);
  char title[128];
  std::snprintf(title, sizeof(title), "期限结构(%s)###term", source);
  ThinPlot tp;
  if (!ImPlot::BeginPlot(title, size, ImPlotFlags_NoMenus | ImPlotFlags_NoLegend))
    return;
  CompactLegend cl;
  constexpr int n_tier = kAmtCount + 1; // q = 0 毛, q ≥ 1 = 金额段 q − 1
  std::vector<double> pos(static_cast<size_t>(n_hold));
  std::vector<std::string> names(static_cast<size_t>(n_hold)), tier_names(static_cast<size_t>(n_tier));
  std::vector<const char *> labels(static_cast<size_t>(n_hold));
  for (int i = 0; i < n_hold; ++i) {
    pos[static_cast<size_t>(i)] = i;
    names[static_cast<size_t>(i)] = hold_name(hs[i].hold);
    labels[static_cast<size_t>(i)] = names[static_cast<size_t>(i)].c_str();
  }
  tier_names[0] = "无冲击";
  for (int q = 1; q < n_tier; ++q)
    tier_names[static_cast<size_t>(q)] = amt_name(static_cast<AmtId>(q - 1));
  // 线码 / 命中码: 多空 kLs · 缓冲多头 kBuf · 池均 kIdx (只有 无冲击 一列)
  constexpr int kLs = 0, kBuf = 1, kIdx = 2;
  const auto amt_of = [](int q) { return static_cast<AmtId>(q - 1); }; // q ≥ 1
  // 端 s 的毛每期均值 (多空的两本): 多头 = 做多端组超额, 空头 = 做空端组 (−其做多超额)
  const auto end_gross = [&](int s, int i) { return s == kTop ? end_period(hs[i], kTop) : -end_period(hs[i], kBot); };
  // 缓冲多头的本: [持有期 i][金额段 q] 一张 BufGrid (q = 0 毛 = 任一段的 gross) + 该段最优本 (q = 0 按毛, 其余按净); b.r < 0 = 无 (n < 3 / 无有效本)
  struct BufNode {
    BufGrid g;
    BufAt b;
  };
  std::vector<BufNode> bufs(static_cast<size_t>(n_hold * n_tier));
  for (int i = 0; i < n_hold; ++i)
    for (int q = 0; q < n_tier; ++q)
      if (BufNode &x = bufs[static_cast<size_t>(i * n_tier + q)]; buf_grid(e, hs[i], fee, amt_of(q ? q : 1), x.g))
        x.b = buf_best(x.g, q ? BufMetric::Net : BufMetric::Gross);
  const auto buf_at = [&](int i, int q) -> const BufNode & { return bufs[static_cast<size_t>(i * n_tier + q)]; };
  // 线 c 在持有期 i 的节点 (满仓年化 %, 跨持有期可比): 每期均值 × 每年满仓轮数 (n < 3 的持有期不作节点); 池均 = pool_ann (与因子无关的绝对基准, 全部持有期作节点)
  const auto node = [&](int c, int q, int i) -> std::optional<double> {
    const factor::stat::HoldStat &h = hs[i];
    if (c == kIdx)
      return 100.0 * pool_ann[i];
    if (h.n < 3)
      return std::nullopt;
    if (c == kLs)
      return 100.0 * factor::stat::span_per_year(h) * (q ? factor::stat::pnl(h, factor::stat::ls_period(h), turn[i].lv[0], amt_of(q), fee).net() : factor::stat::ls_period(h));
    const BufNode &x = buf_at(i, q);
    return x.b.r < 0 ? std::nullopt : std::optional(100.0 * (q ? x.g.at(x.b).net : x.g.at(x.b).gross));
  };
  const char *rows[kIdx + 1] = {"多空", "缓冲多头", "池均"};
  const ImVec4 cols[kIdx] = {kColLS, kColBuf};
  const int n_row = pool_ann ? kIdx + 1 : kIdx;
  // 默认只显 缓冲多头 的 无冲击 + 首个金额段, 图例可点开
  const auto shown_default = [&](int c, int q) { return c == kBuf && q <= 1; };
  // 上帧悬停的图例格 (hl_c / hl_q: −1 = 整列 / 整行); 本图唯一实例
  static bool s_hl = false;
  static int s_hl_c = -1, s_hl_q = -1;
  const auto highlit = [&](int c, int q) { return s_hl && (s_hl_c < 0 || s_hl_c == c) && (s_hl_q < 0 || s_hl_q == q); };
  const auto has_cell = [&](int c, int q) { return c < n_row && (c < kIdx || q == 0); };
  const auto line_name = [&](int c, int q, char (&buf)[64]) {
    std::snprintf(buf, sizeof(buf), "%s %s", rows[c], tier_names[static_cast<size_t>(q)].c_str());
  };
  const auto fade_of = [](int q) { return 0.4f + 0.6f * static_cast<float>(q) / static_cast<float>(n_tier - 1); }; // 无冲击最淡, 金额段越大越深
  const auto line_col = [&](int c, int q) {
    return c == kIdx ? ImVec4(kColIndex.x, kColIndex.y, kColIndex.z, 1.f) // 与 K 线叠加的指数同色相, 这里是前景线: 不透明
                     : ImVec4(cols[c].x, cols[c].y, cols[c].z, fade_of(q));
  };
  // 各线的节点与圆滑折线 (先算: y 轴半幅按可见线定, 须在 Setup 之前)
  struct Curve {
    int c, q;
    std::vector<double> xk, yk, xs, ys;
  };
  std::vector<Curve> curves;
  double span = 0.0; // 可见线节点的 |年化| 最大
  for (int c = 0; c < n_row; ++c)
    for (int q = 0; q < n_tier; ++q) {
      if (!has_cell(c, q))
        continue;
      Curve &cv = curves.emplace_back(Curve{c, q, {}, {}, {}, {}});
      for (int i = 0; i < n_hold; ++i)
        if (const std::optional<double> y = node(c, q, i))
          cv.xk.push_back(i), cv.yk.push_back(*y);
      math::pchip_dense(cv.xk, cv.yk, cv.xs, cv.ys);
      char name[64];
      line_name(c, q, name);
      const ImPlotItem *it = ImPlot::GetItem(name); // 上帧的显隐 (首帧没有 = 默认)
      if (it ? it->Show : shown_default(c, q))
        for (const double y : cv.yk)
          span = std::max(span, std::fabs(y));
    }
  const double half = std::clamp(span * 1.1, 1.0, kTermSpan);
  ImPlot::SetupAxes(nullptr, nullptr, kAxisThin, kAxisThin);
  ImPlot::SetupAxisLimits(ImAxis_Y1, -half, half, ImPlotCond_Always); // 0 轴恒居中
  ImPlot::SetupAxisTicks(ImAxis_X1, pos.data(), n_hold, labels.data());
  follow_limits(ImAxis_X1, -0.6, n_hold - 0.4);
  thin_setup();
  if (sel_hold >= 0 && sel_hold < n_hold) { // 选定 Hold: 淡竖线 (先画, 垫在线下)
    const double xs_sel = sel_hold;
    ImPlot::SetNextLineStyle(ImVec4(0.4f, 0.8f, 1.0f, 0.35f), 1.5f);
    ImPlot::PlotInfLines("##sel", &xs_sel, 1, ImPlotItemFlags_NoFit);
  }
  Pick pk;
  for (const Curve &cv : curves) {
    const int c = cv.c, q = cv.q;
    const ImVec4 col = line_col(c, q);
    const float hl = highlit(c, q) ? kHiScale : 1.f;
    char name[64];
    line_name(c, q, name);
    if (!shown_default(c, q))
      ImPlot::HideNextItem(true, ImPlotCond_Once);
    ImPlot::SetNextLineStyle(col, (c == kIdx ? 1.5f : 2.5f) * (0.5f + 0.5f * col.w) * hl);
    ImPlot::PlotLine(name, cv.xs.data(), cv.ys.data(), static_cast<int>(cv.xs.size()));
    ImPlot::SetNextMarkerStyle(c == kIdx ? ImPlotMarker_Square : c == kBuf ? ImPlotMarker_Diamond
                                                                           : ImPlotMarker_Circle,
                               3.f * hl, col, IMPLOT_AUTO, col);
    ImPlot::PlotScatter(name, cv.xk.data(), cv.yk.data(), static_cast<int>(cv.xk.size())); // 同名 → 同一图例项, 一起显隐
    const ImPlotItem *item = ImPlot::GetItem(name);                                        // 刚 Plot 过, 必在池里
    assert(item);
    if (pk.hovered && item->Show)
      for (size_t k = 0; k < cv.xk.size(); ++k)
        pk.offer(cv.xk[k], cv.yk[k], c, q, static_cast<int>(cv.xk[k]));
  }
  bool on_legend = false;               // 鼠标在图例矩阵上 (不报轴义)
  {                                     // 图例矩阵: 背景 / 行头 / 列头 / 格都是 AllowOverlap 按钮 (同 ImPlot 图例), 盖住绘图区的点击 / 框选
    constexpr float kFontScale = 0.75f; // 小字 + 窄列距: 少挡绘图区
    ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kFontScale);
    const ImPlotStyle &ps = ImPlot::GetStyle();
    const ImVec2 inner = ps.LegendInnerPadding;
    const float th = ImGui::GetFontSize(), sw = th * 0.6f, gx = th * 0.35f;
    float w_head = 0.f;
    for (int c = 0; c < n_row; ++c)
      w_head = std::max(w_head, ImGui::CalcTextSize(rows[c]).x);
    std::vector<float> w_col(static_cast<size_t>(n_tier)), x_col(static_cast<size_t>(n_tier));
    float w_box = 2.f * inner.x + w_head;
    for (int q = 0; q < n_tier; ++q) {
      w_col[static_cast<size_t>(q)] = std::max(ImGui::CalcTextSize(tier_names[static_cast<size_t>(q)].c_str()).x, sw);
      w_box += gx + w_col[static_cast<size_t>(q)];
    }
    const float h_box = 2.f * inner.y + static_cast<float>(n_row + 1) * th;
    const ImVec2 p0 = ImPlot::GetPlotPos(), ps0 = ImPlot::GetPlotSize();
    const ImVec2 o(p0.x + ps0.x - ps.LegendPadding.x - w_box, p0.y + ps0.y - ps.LegendPadding.y - h_box); // 右下角
    float x = o.x + inner.x + w_head;
    for (int q = 0; q < n_tier; ++q) {
      x_col[static_cast<size_t>(q)] = x + gx;
      x = x_col[static_cast<size_t>(q)] + w_col[static_cast<size_t>(q)];
    }
    const ImRect box(o, ImVec2(o.x + w_box, o.y + h_box));
    const auto y_row = [&](int c) { return box.Min.y + inner.y + static_cast<float>(c + 1) * th; }; // c = −1 → 列头行
    const auto button = [&](const ImRect &r, const char *id, bool &hov) {
      bool held = false;
      const ImGuiID gid = ImGui::GetID(id);
      ImGui::KeepAliveID(gid);
      return ImGui::ButtonBehavior(r, gid, &hov, &held, ImGuiButtonFlags_AllowOverlap | ImGuiButtonFlags_PressedOnClick);
    };
    const auto item_of = [&](int c, int q) {
      char nm[64];
      line_name(c, q, nm);
      ImPlotItem *it = ImPlot::GetItem(nm); // 本帧刚 Plot 过, 必在池里
      assert(it);
      return it;
    };
    // 集合 (c0, q0) 的各线 (c / q = −1 = 不限; 行头 (c, −1) / 列头 (−1, q) / 格 (c, q) 同一种集合)
    const auto each = [&](int c0, int q0, auto &&fn) {
      for (int c = 0; c < n_row; ++c)
        for (int q = 0; q < n_tier; ++q)
          if (has_cell(c, q) && (c0 < 0 || c == c0) && (q0 < 0 || q == q0))
            fn(item_of(c, q));
    };
    const auto shown = [&](int c0, int q0) {
      bool any = false;
      each(c0, q0, [&](const ImPlotItem *it) { any = any || it->Show; });
      return any;
    };
    bool bg_hov = false;
    button(box, "##term_legend", bg_hov);
    ImDrawList &dl = *ImPlot::GetPlotDrawList();
    ImPlot::PushPlotClipRect();
    dl.AddRectFilled(box.Min, box.Max, ImPlot::GetStyleColorU32(ImPlotCol_LegendBg));
    dl.AddRect(box.Min, box.Max, ImPlot::GetStyleColorU32(ImPlotCol_LegendBorder));
    const ImU32 c_txt = ImGui::GetColorU32(ImGuiCol_Text), c_dis = ImGui::GetColorU32(ImGuiCol_TextDisabled), c_hov = ImGui::GetColorU32(ImGuiCol_PlotLinesHovered);
    bool hl = false;
    int hl_c = -1, hl_q = -1;
    // 一个键 (行头 / 列头 / 格): 点 = 切集合 (有显示的 → 全隐, 否则全显; 格即单线翻转), 悬停 = 集合加粗 (下帧); 返回是否悬停
    const auto key = [&](const ImRect &r, int c0, int q0) {
      char id[48];
      std::snprintf(id, sizeof(id), "##term_lg_%d_%d", c0, q0);
      bool hov = false;
      if (button(r, id, hov)) {
        const bool any = shown(c0, q0);
        each(c0, q0, [&](ImPlotItem *it) { it->Show = !any; });
      }
      if (hov)
        hl = true, hl_c = c0, hl_q = q0;
      return hov;
    };
    const auto head_col = [&](bool hov, int c0, int q0) { return hov ? c_hov : shown(c0, q0) ? c_txt
                                                                                             : c_dis; };
    for (int q = 0; q < n_tier; ++q) { // 列头
      const float xq = x_col[static_cast<size_t>(q)], wq = w_col[static_cast<size_t>(q)];
      const ImRect r(ImVec2(xq, y_row(-1)), ImVec2(xq + wq, y_row(-1) + th));
      const char *t = tier_names[static_cast<size_t>(q)].c_str();
      const bool hov = key(r, -1, q);
      dl.AddText(ImVec2(xq + (wq - ImGui::CalcTextSize(t).x) * 0.5f, r.Min.y), head_col(hov, -1, q), t);
    }
    for (int c = 0; c < n_row; ++c) {
      const float yc = y_row(c);
      const ImRect rh(ImVec2(box.Min.x + inner.x, yc), ImVec2(box.Min.x + inner.x + w_head, yc + th)); // 行头
      const bool hov_h = key(rh, c, -1);
      dl.AddText(rh.Min, head_col(hov_h, c, -1), rows[c]);
      for (int q = 0; q < n_tier; ++q) {
        if (!has_cell(c, q))
          continue;
        const float xq = x_col[static_cast<size_t>(q)], wq = w_col[static_cast<size_t>(q)];
        const ImVec2 sq(xq + (wq - sw) * 0.5f, yc + (th - sw) * 0.5f);
        const bool hov = key(ImRect(ImVec2(xq, yc), ImVec2(xq + wq, yc + th)), c, q);
        const ImPlotItem *it = item_of(c, q);
        ImVec4 lc = line_col(c, q);
        lc.w = std::max(lc.w, 0.4f) * (hov ? 0.75f : 1.f);
        if (it->Show)
          dl.AddRectFilled(sq, ImVec2(sq.x + sw, sq.y + sw), ImGui::ColorConvertFloat4ToU32(lc));
        else
          dl.AddRect(sq, ImVec2(sq.x + sw, sq.y + sw), hov ? ImGui::ColorConvertFloat4ToU32(lc) : c_dis);
      }
    }
    ImPlot::PopPlotClipRect();
    ImGui::PopFont();
    s_hl = hl, s_hl_c = hl_c, s_hl_q = hl_q;
    on_legend = bg_hov;
  }
  const int pc = pk.c, pq = pk.q, pi = pk.i;
  if (pc >= 0) {
    ImVec4 col = line_col(pc, pq);
    col.w = 1.f;
    pk.ring(col);
  }
  if (pc == kIdx) {
    char idx_name[64];
    line_name(kIdx, 0, idx_name);
    ImGui::BeginTooltip();
    ImGui::Text("%s  h=%s", idx_name, labels[static_cast<size_t>(pi)]);
    ImGui::Separator();
    ImGui::Text("年化 %+.2f %%", 100.0 * pool_ann[pi]);
    ImGui::TextDisabled("池内全部成分等权做多 (可买才建仓), 每批 1/h̄, 不扣成本; 全期逐行收益和 / 天数 × %d", kDaysPerYear);
    ImGui::EndTooltip();
  } else if (pc >= 0) {
    // 账 (bp/期): 线的本 = 多空本 (毛 ls_period, 流水 = 两端均) · 缓冲多头 该段最优本 → 每期账目 pnl; 净 × 期数 = 画的 y
    constexpr double bp = 1e4;
    const factor::stat::HoldStat &h = hs[pi];
    const BufStat &bs = e.buf_of(h);
    const BufAt b = pc == kBuf ? buf_at(pi, pq).b : BufAt{};
    const TurnFlow &f = pc == kBuf ? bs.flow[b.r][b.n] : turn[pi].lv[0];
    const double gross = pc == kLs ? factor::stat::ls_period(h) : factor::stat::per_period(h, bs.ret[b.r][b.n]);
    const double ppy = factor::stat::span_per_year(h);
    const char *tier = tier_names[static_cast<size_t>(pq)].c_str();
    // 一行一项, 三列定位 (SameLine 绝对 x, 不靠 printf 补空格 —— 中文字节宽 ≠ 字形宽): 名目 | 数值 | 注
    constexpr float kXVal = 90.f, kXNote = 230.f;
    const auto row = [&](const char *name, const char *value, const char *note) {
      ImGui::TextUnformatted(name);
      ImGui::SameLine(kXVal);
      ImGui::TextUnformatted(value);
      ImGui::SameLine(kXNote);
      ImGui::TextDisabled("%s", note);
    };
    char v[64], note[192];
    ImGui::BeginTooltip();
    ImGui::Text("%s %s  h=%s", rows[pc], tier, labels[static_cast<size_t>(pi)]);
    ImGui::Separator();
    std::snprintf(v, sizeof(v), "%+.2f bp/期", gross * bp);
    if (pc == kLs)
      std::snprintf(note, sizeof(note), "½ (多头 %+.2f + 空头 %+.2f)", end_gross(kTop, pi) * bp, end_gross(kBot, pi) * bp);
    else
      std::snprintf(note, sizeof(note), "前 %g%% · N %g, 日均 %.1f 只 (满仓 %.0f)", factor::stat::kBufRatios[b.r] * 100.0, factor::stat::buf_n(b.n), bs.hold[b.r][b.n],
                    factor::stat::buf_cap(factor::stat::kBufRatios[b.r], h.cap));
    row("毛", v, note);
    double net = gross;
    if (pq > 0) {
      const AmtId amt = amt_of(pq);
      const factor::stat::Pnl p = factor::stat::pnl(h, gross, f, amt, fee);
      const char *both = pc == kLs ? "两端均" : "";
      net = p.net();
      ImGui::Spacing();
      // 买 / 卖费率 = 该侧量加权的 (冲击 + 税佣); 年换手 = 单边 Σ Δw⁺ / 全部行 × 每年满仓轮数 (同一时刻交接的只算差额);
      // 均摊成本 = 两侧 Σ 量 × 费率 / 全部行
      for (int s = 0; s < kSides; ++s) {
        std::snprintf(v, sizeof(v), "%.2f bp", fee.rate(f, amt, static_cast<Side>(s)) * bp);
        row(s == kBuy ? "买入费率" : "卖出费率", v, s == kBuy ? "冲击 + 佣金" : "冲击 + 佣金 + 印花");
      }
      std::snprintf(v, sizeof(v), "%.1f 倍/年", p.turn());
      row("年换手", v, both);
      std::snprintf(v, sizeof(v), "%.2f bp/期", p.cost * bp);
      row("均摊成本", v, both);
    }
    ImGui::Spacing();
    if (pq > 0) {
      std::snprintf(v, sizeof(v), "%+.2f bp/期", net * bp);
      row("净", v, "= 毛 − 成本");
    }
    std::snprintf(v, sizeof(v), "%+.2f %%", net * ppy * 100.0);
    std::snprintf(note, sizeof(note), "= %s × %.0f 期/年", pq > 0 ? "净" : "毛", ppy);
    row("年化", v, note);
    ImGui::EndTooltip();
  } else if (pk.hovered && !on_legend) {
    ImGui::SetTooltip("横轴 = 持有期, 纵轴 = 满仓年化均值超额 (%%, 0 轴居中)\n悬停节点看该点的账");
  }
  thin_end();
}

// 右下左半: 调仓缓冲热力图 = 选定 Hold 的全部本 (横 = 缓冲率 N, 纵 = 持仓率: 持秩前 1 / 2 / 5 / 10 / 20%, 自上而下; buf_grid, 与因子表 buf~ 同一份;
//   成本 = Config 口径段). 指标四选一 (头行紧凑单选按钮); 色 = 截面名次 (最好红 → 最差绿), 日均持仓不足 kBufMinHold 只暗灰,
//   框 = 最优本 (净多头); 悬停格 → 该本的账 (锚点型从不交接, 各列同一份). 选定 Hold 有效行不足 → 空图带原因
void plot_buf(const EvalStat &e, const Fee &fee, AmtId amt, int sel_hold, BufMetric &metric, const ImVec2 &size) {
  assert(sel_hold >= 0 && sel_hold < e.n_hold);
  const factor::stat::HoldStat &h = e.hold[sel_hold];
  const std::string hname = hold_name(h.hold);
  BufGrid g;
  if (!buf_grid(e, h, fee, amt, g)) {
    const std::string why = hname + ": 有效行不足 3";
    empty_plot("调仓缓冲###buf", size, why.c_str());
    return;
  }
  // 定尺寸子窗: 头行再长也不撑宽本格 (右侧两图不被挤出)
  ImGui::BeginChild("##buf_box", size, ImGuiChildFlags_None, ImGuiWindowFlags_NoScrollbar | ImGuiWindowFlags_NoScrollWithMouse);
  for (int i = 0; i < kBufMetrics; ++i) { // 指标单选: 紧凑按钮, 选中的高亮
    if (i)
      ImGui::SameLine(0.f, 2.f);
    const bool on = metric == static_cast<BufMetric>(i);
    if (on)
      ImGui::PushStyleColor(ImGuiCol_Button, ImGui::GetStyleColorVec4(ImGuiCol_ButtonActive));
    if (ImGui::SmallButton(kBufMetricNames[i]))
      metric = static_cast<BufMetric>(i);
    if (on)
      ImGui::PopStyleColor();
  }
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const BufAt at = buf_heat("##buf_heat", g, metric, ImVec2(avail.x, std::max(40.f, avail.y)), true);
  if (at.r >= 0) {
    ImGui::BeginTooltip();
    buf_cell_tip(g, at);
    ImGui::EndTooltip();
  }
  ImGui::EndChild();
}

// 锚点在表显示序里 dir 方向的相邻有效权重行 (绕一圈; 锚点藏在折叠父行里 → 从父行起); 没有 → nullptr
const FactorRow *neighbor(const FactorView &v, int dir) {
  const int n = static_cast<int>(v.order.size()), at = v.at(v.anchor);
  for (int step = 1; at >= 0 && step < n; ++step)
    if (const FactorRow &r = v.rows[static_cast<size_t>(v.order[static_cast<size_t>(((at + dir * step) % n + n) % n)].idx)]; inspectable(r))
      return &r;
  return nullptr;
}

// 该行在当前作用域下的请求 key (与 MakeInspectRequest 产出的一致)
std::string request_key(const FactorRow &row, const FactorsUIContext &ctx) { return inspect_key(ctx.lv, ctx.pool, ctx.years, row.key, factor_ref(row)); }

// 表达式 (显示的都是解析通过的规范串: 项间恒 ", ", 无多余空白). 按语法着色, 同类同色: 算子按类 (逐点 / 时序窗 / 截面 / 组截面, OpTable 的 t / a 列),
// 特征 (档.层. 淡 + 列名), 参数 (键 / 值 / 裸键 = 自由参数), 括号按嵌套深度轮换色, 逗号 / 等号淡, 公共子式编号.
// 头行只占一行 (过宽截断补 …); 悬停 = 整式卡片, 点击 = 卡片常驻 (点外面关; 常驻时悬停算子 / 参数 / 编号给说明). 卡片 = 缩进树 + 公共子式:
//   · 树: 一行放得下的子式就地写一行; 放不下的算子独占一行 (名 + 参数), 序列参数缩进在下 (├─ │ └─ 引导线)
//   · 公共子式: 提取后仍写出不止一处且够长的子式编号 ①②…, 各处只写编号, 定义列在「其中」(按首次出现序, 定义里可再引用编号)
constexpr ImVec4 kExOpPoint(0.72f, 0.66f, 0.98f, 1.f), kExOpRoll(0.45f, 0.85f, 0.55f, 1.f), kExOpCs(1.00f, 0.65f, 0.30f, 1.f),
    kExOpGroup(0.95f, 0.50f, 0.75f, 1.f);
constexpr ImVec4 kExFeatPre(0.38f, 0.58f, 0.66f, 1.f), kExFeatCol(0.45f, 0.85f, 0.95f, 1.f);
constexpr ImVec4 kExKey(0.85f, 0.80f, 0.45f, 1.f), kExNum(1.00f, 0.90f, 0.60f, 1.f), kExFree(0.95f, 0.40f, 0.95f, 1.f), kExNeg(1.00f, 0.35f, 0.35f, 1.f);
constexpr ImVec4 kExParen[] = {{0.85f, 0.85f, 0.55f, 1.f}, {0.55f, 0.70f, 0.95f, 1.f}, {0.80f, 0.55f, 0.85f, 1.f}, {0.50f, 0.80f, 0.65f, 1.f}};
constexpr ImVec4 kExRef(0.40f, 0.70f, 1.00f, 1.f);
constexpr size_t kCseMin = 24;  // 公共子式的最短规范串 (字符): 更短的就地写比编号好读
constexpr float kCardEm = 48.f; // 卡片行宽 (字号倍数): 子式就地写超过它才拆行
constexpr std::string_view kTeeMid = "├─ ", kTeeEnd = "└─ ", kPipe = "│  ", kGap = "   ", kDefGap = "    ";

// 规范串的语法树 (只认句法: 算子 / 特征叶 / 参数段, 不解释特征与参数)
struct ExNode {
  std::string_view s;      // 子树规范串 (公共子式的键)
  std::string_view name;   // 算子名 / 特征
  std::string_view params; // 参数段 (如 "d=30, k=0.1"; 无 = 空)
  std::vector<int> kids;   // 序列参数
  bool op = false;
};
struct ExTree {
  bool neg = false;                             // 前导 '-'
  std::vector<ExNode> nodes;                    // 前序, 根 = 0
  std::unordered_map<std::string_view, int> id; // 公共子式 → 编号
  std::vector<int> defs;                        // 编号 → 代表节点
};

// i 处是否参数项起头: 参数键 (k2 / d / k / h / w) 后跟 '=' / ':' (绑定名) / ',' / ')' (裸键)
bool ex_param_at(std::string_view s, size_t i) {
  for (const std::string_view k : {"k2", "d", "k", "h", "w"})
    if (s.substr(i, k.size()) == k && i + k.size() < s.size() && std::string_view("=:,)").find(s[i + k.size()]) != std::string_view::npos)
      return true;
  return false;
}
int ex_parse(std::string_view s, size_t &i, std::vector<ExNode> &out) {
  const size_t b = i;
  const int me = static_cast<int>(out.size());
  out.emplace_back();
  i = std::min(s.find_first_of("(,)", i), s.size());
  out[static_cast<size_t>(me)].name = s.substr(b, i - b);
  if (i < s.size() && s[i] == '(') {
    out[static_cast<size_t>(me)].op = true;
    for (++i; i < s.size() && s[i] != ')';) {
      if (ex_param_at(s, i)) { // 参数段在末, 直到本层 ')' (w 的 [...] 里无括号)
        const size_t e = s.find(')', i);
        assert(e != std::string_view::npos);
        out[static_cast<size_t>(me)].params = s.substr(i, e - i);
        i = e;
        break;
      }
      const int k = ex_parse(s, i, out);
      out[static_cast<size_t>(me)].kids.push_back(k);
      if (i < s.size() && s[i] == ',') {
        assert(s.substr(i, 2) == ", ");
        i += 2;
      }
    }
    assert(i < s.size() && s[i] == ')');
    ++i;
  }
  out[static_cast<size_t>(me)].s = s.substr(b, i - b);
  return me;
}

// 建树; cse = 另定公共子式: 候选 = 出现 ≥ 2 次且规范串 ≥ kCseMin 的算子子式; 只数提取后真写出来的处数 (主树 + 可达定义体各一遍),
// 不到两处的退回就地 (其子式随之多写出几处, 再数), 直到不动. 编号 = 首次写出序
ExTree ex_tree(std::string_view s, bool cse) {
  ExTree t;
  t.neg = !s.empty() && s[0] == '-';
  size_t i = t.neg ? 1 : 0;
  ex_parse(s, i, t.nodes);
  assert(i == s.size());
  if (!cse)
    return t;
  std::unordered_map<std::string_view, int> cnt, rep;
  for (int n = 0; n < static_cast<int>(t.nodes.size()); ++n)
    if (const ExNode &x = t.nodes[static_cast<size_t>(n)]; x.op && x.s.size() >= kCseMin)
      ++cnt[x.s], rep.emplace(x.s, n);
  for (const auto &[k, c] : cnt)
    if (c >= 2)
      t.id.emplace(k, 0);
  for (bool moved = true; moved;) {
    std::unordered_map<std::string_view, int> refs;
    t.defs.clear();
    const auto walk = [&](const auto &self, int n, bool top) -> void {
      const ExNode &x = t.nodes[static_cast<size_t>(n)];
      if (const auto it = t.id.find(x.s); !top && it != t.id.end()) {
        if (refs[x.s]++ == 0)
          it->second = static_cast<int>(t.defs.size()), t.defs.push_back(rep.at(x.s));
        return;
      }
      for (const int k : x.kids)
        self(self, k, false);
    };
    walk(walk, 0, true);
    for (size_t d = 0; d < t.defs.size(); ++d)
      walk(walk, t.defs[d], true);
    moved = false;
    for (auto it = t.id.begin(); it != t.id.end();)
      if (refs[it->first] < 2)
        it = t.id.erase(it), moved = true;
      else
        ++it;
  }
  return t;
}

// 编号 → ①…⑳ ㉑…㉟ ㊱…㊿, 再多写 (n)
std::string ex_label(int id) {
  const int n = id + 1;
  const unsigned cp = n <= 20 ? 0x2460u + n - 1 : n <= 35 ? 0x3251u + n - 21
                                              : n <= 50   ? 0x32B1u + n - 36
                                                          : 0u;
  if (!cp)
    return "(" + std::to_string(n) + ")";
  return {static_cast<char>(0xE0 | cp >> 12), static_cast<char>(0x80 | (cp >> 6 & 0x3F)), static_cast<char>(0x80 | (cp & 0x3F))};
}

// 子树 n 就地写的串 (非 top 的公共子式写编号): 量宽用; 无公共子式时 = 原规范串
void ex_flat(const ExTree &t, int n, bool top, std::string &o) {
  const ExNode &x = t.nodes[static_cast<size_t>(n)];
  if (const auto it = t.id.find(x.s); !top && it != t.id.end()) {
    o += ex_label(it->second);
    return;
  }
  o += x.name;
  if (!x.op)
    return;
  o += '(';
  for (size_t k = 0; k < x.kids.size(); ++k) {
    if (k)
      o += ", ";
    ex_flat(t, x.kids[k], false, o);
  }
  if (!x.params.empty())
    o.append(x.kids.empty() ? "" : ", ").append(x.params);
  o += ')';
}
float ex_width(std::string_view s) { return ImGui::CalcTextSize(s.data(), s.data() + s.size()).x; }

// 逐词同行画 (词间不留空); 过截断线的词不画, 补 … 后停笔. put 返回该词是否悬停 (tips 开才报)
struct ExPen {
  float stop = std::numeric_limits<float>::max(); // 截断线 (屏幕 x)
  bool tips = false;                              // 词上悬停给说明 (常驻卡片才开; 头行 / 悬停卡片的悬停归卡片)
  bool first = true, cut = false;                 // first = 下一词起新行
  bool put(std::string_view t, const ImVec4 &c) {
    if (cut)
      return false;
    if (!first)
      ImGui::SameLine(0.f, 0.f);
    first = false;
    if (ImGui::GetCursorScreenPos().x + ex_width(t) > stop) {
      cut = true;
      ImGui::TextDisabled("…");
      return false;
    }
    ImGui::PushStyleColor(ImGuiCol_Text, c);
    ImGui::TextUnformatted(t.data(), t.data() + t.size());
    ImGui::PopStyleColor();
    return tips && ImGui::IsItemHovered();
  }
};

void ex_neg(ExPen &p) {
  if (p.put("-", kExNeg))
    tip("整体取反: 因子值越低越做多 (以下各图都按此方向, G20 恒是做多端)");
}
void ex_op(ExPen &p, std::string_view name) {
  const int oi = factor::expr::op_index(name);
  ImVec4 c = StatusColor(TaskStatus::Kind::Error);
  if (oi >= 0) {
    const factor::expr::OpInfo &o = factor::expr::kOps[oi];
    c = o.a == factor::A::ALL ? kExOpCs : o.a == factor::A::GROUP ? kExOpGroup
                                      : o.t == factor::T::POINT   ? kExOpPoint
                                                                  : kExOpRoll;
  }
  if (p.put(name, c) && oi >= 0)
    tip("%s  %s\n%s", factor::expr::kOps[oi].name, factor::expr::kOps[oi].c_name, factor::expr::kOps[oi].note);
}
void ex_feat(ExPen &p, std::string_view f) {
  const size_t dot = f.rfind('.');
  if (dot == std::string_view::npos) {
    p.put(f, kExFeatCol);
    return;
  }
  p.put(f.substr(0, dot + 1), kExFeatPre);
  p.put(f.substr(dot + 1), kExFeatCol);
}
// 参数段: 键=值 (w=[…] 逐分量) / 裸键 / 键:名 (自由参数)
void ex_params(ExPen &p, std::string_view s) {
  const ImVec4 dim = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
  for (size_t i = 0;;) {
    const size_t ke = std::min(s.find_first_of("=:,", i), s.size());
    const std::string_view key = s.substr(i, ke - i);
    i = ke;
    if (i < s.size() && s[i] == '=') {
      p.put(key, kExKey);
      p.put("=", dim);
      if (s[++i] == '[') {
        p.put("[", dim);
        for (++i;;) {
          const size_t e = s.find_first_of(",]", i);
          assert(e != std::string_view::npos);
          p.put(s.substr(i, e - i), kExNum);
          if ((i = e) < s.size() && s[i] == ']')
            break;
          p.put(", ", dim);
          i += 2;
        }
        p.put("]", dim);
        ++i;
      } else {
        const size_t e = std::min(s.find(',', i), s.size());
        p.put(s.substr(i, e - i), kExNum);
        i = e;
      }
    } else {
      const size_t e = std::min(s.find(',', i), s.size());
      const std::string_view tag = s.substr(i, e - i); // ":名" (绑定) / 空
      const bool on_key = p.put(key, kExFree), on_tag = !tag.empty() && p.put(tag, kExFree);
      if (on_key || on_tag) {
        if (tag.empty())
          tip("自由参数 %.*s: 值待 Search 定", static_cast<int>(key.size()), key.data());
        else
          tip("绑定的自由参数 %.*s%.*s: 同名各处是同一个搜索维, 值待 Search 定", static_cast<int>(key.size()), key.data(), static_cast<int>(tag.size()),
              tag.data());
      }
      i = e;
    }
    if (i >= s.size())
      break;
    p.put(", ", dim);
    i += 2;
  }
}
// 子树 n 就地写 (非 top 的公共子式写编号, 悬停给定义); depth = 括号色层
void ex_inline(ExPen &p, const ExTree &t, int n, bool top, int depth) {
  const ExNode &x = t.nodes[static_cast<size_t>(n)];
  if (const auto it = t.id.find(x.s); !top && it != t.id.end()) {
    const std::string lb = ex_label(it->second);
    if (p.put(lb, kExRef)) {
      std::string def;
      ex_flat(t, t.defs[static_cast<size_t>(it->second)], true, def);
      tip("%s = %s\n(公共子式, 定义见「其中」)", lb.c_str(), def.c_str());
    }
    return;
  }
  if (!x.op) {
    ex_feat(p, x.name);
    return;
  }
  const ImVec4 dim = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled), &pc = kExParen[static_cast<size_t>(depth) % std::size(kExParen)];
  ex_op(p, x.name);
  p.put("(", pc);
  for (size_t k = 0; k < x.kids.size(); ++k) {
    if (k)
      p.put(", ", dim);
    ex_inline(p, t, x.kids[k], false, depth + 1);
  }
  if (!x.params.empty()) {
    if (!x.kids.empty())
      p.put(", ", dim);
    ex_params(p, x.params);
  }
  p.put(")", pc);
}

// 卡片: 主树, 再「其中」逐条定义. 一行一个子式: 行首 (引导线 + 编号) + 就地写 ≤ kCardEm 即就地, 否则算子名 + 参数一行, 序列参数缩进在下
void expr_card(const ExTree &t, bool tips) {
  const ImVec4 dim = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
  const float wrap = ImGui::GetFontSize() * kCardEm;
  ExPen p{.tips = tips};
  // label = 定义行的编号 (空 = 主树); tee = 本行引导 (空 = 首行); guide = 祖先列的竖线 / 空白
  const auto block = [&](const auto &self, int n, bool top, const std::string &guide, std::string_view tee, std::string_view label) -> void {
    const ExNode &x = t.nodes[static_cast<size_t>(n)];
    const bool neg = n == 0 && t.neg;
    p.first = true;
    if (!guide.empty() || !tee.empty())
      p.put(guide + std::string(tee), dim);
    if (!label.empty() && p.put(label, kExRef))
      tip("公共子式: 式中各处写此编号的都是这一式");
    if (!label.empty())
      p.put(" = ", dim);
    if (neg)
      ex_neg(p);
    std::string flat;
    ex_flat(t, n, top, flat);
    const float lead = ex_width(guide) + ex_width(tee) + (label.empty() ? 0.f : ex_width(label) + ex_width(" = ")) + (neg ? ex_width("-") : 0.f);
    if (!x.op || (!top && t.id.contains(x.s)) || lead + ex_width(flat) <= wrap) {
      ex_inline(p, t, n, top, 0);
      return;
    }
    ex_op(p, x.name);
    if (!x.params.empty()) {
      p.put("  ", dim);
      ex_params(p, x.params);
    }
    const std::string sub = guide + std::string(tee == kTeeMid ? kPipe : tee == kTeeEnd ? kGap
                                                                     : label.empty()    ? std::string_view{}
                                                                                        : kDefGap);
    for (size_t k = 0; k < x.kids.size(); ++k)
      self(self, x.kids[k], false, sub, k + 1 == x.kids.size() ? kTeeEnd : kTeeMid, {});
  };
  block(block, 0, true, {}, {}, {});
  if (t.defs.empty())
    return;
  ImGui::Spacing();
  ImGui::TextDisabled("其中");
  for (size_t d = 0; d < t.defs.size(); ++d)
    block(block, t.defs[d], true, {}, {}, ex_label(static_cast<int>(d)));
}

// 头行的表达式 (接在当前行后, 占满剩余宽, 过宽截断) + 卡片
void expr_head(std::string_view s) {
  constexpr const char *kCard = "##expr_card";
  ExPen p;
  if (const float avail = ImGui::GetContentRegionAvail().x; ex_width(s) > avail)
    p.stop = ImGui::GetCursorScreenPos().x + avail - ex_width("…");
  const ExTree t = ex_tree(s, false);
  ImGui::BeginGroup();
  if (t.neg)
    ex_neg(p);
  ex_inline(p, t, 0, true, 0);
  ImGui::EndGroup();
  const ImVec2 lo = ImGui::GetItemRectMin(), hi = ImGui::GetItemRectMax();
  const bool hov = ImGui::IsItemHovered();
  const ImVec2 max_size(std::numeric_limits<float>::max(), ImGui::GetMainViewport()->WorkSize.y * 0.8f);
  if (hov) {
    ImGui::SetMouseCursor(ImGuiMouseCursor_Hand);
    if (ImGui::IsMouseClicked(ImGuiMouseButton_Left))
      ImGui::OpenPopup(kCard);
  }
  if (hov && !ImGui::IsPopupOpen(kCard)) {
    ImGui::SetNextWindowSizeConstraints(ImVec2(0.f, 0.f), max_size);
    ImGui::BeginTooltip();
    expr_card(ex_tree(s, true), false);
    ImGui::Spacing();
    ImGui::TextDisabled("点击常驻 (常驻时悬停算子 / 参数 / 编号看说明; 点外面关)");
    ImGui::EndTooltip();
  }
  ImGui::SetNextWindowPos(ImVec2(lo.x, hi.y), ImGuiCond_Appearing);
  ImGui::SetNextWindowSizeConstraints(ImVec2(0.f, 0.f), max_size);
  if (ImGui::BeginPopup(kCard)) {
    expr_card(ex_tree(s, true), true);
    ImGui::EndPopup();
  }
}

} // namespace

std::optional<InspectAsk> AutoInspect(InspectService &isvc, const FactorView &v, InspectUIState &ui, const FactorsUIContext &ctx) {
  const FactorRow *row = v.find(v.anchor);
  if (!row || !inspectable(*row) || !ctx.axis_ready || ctx.ft->y.holds.n == 0 || isvc.busy())
    return std::nullopt;
  const std::string key = request_key(*row, ctx);
  if (ui.last_key == key) // 取消过 / 已发过的 key 不反复起 (Recompute 手动)
    return std::nullopt;
  if (const std::shared_ptr<const InspectResult> res = latest(isvc); res && res->key == key)
    return std::nullopt;
  ui.last_key = key;
  return InspectAsk{.row = *row};
}

std::optional<InspectAsk> RenderTabInspect(InspectService &isvc, KlineService &ksvc, FactorView &v, InspectUIState &ui, const FactorsUIContext &ctx) {
  std::optional<InspectAsk> ask;
  // 左键 = 框选缩放 (K 线 / 分层图手动 zoom), 右键 = 平移 (对仗 OrderFlow); 全局, 但本页与 OrderFlow 同向, 不冲突
  ImPlot::MapInputReverse();
  // 顶部 2:1 两栏: 左 = 头信息 + 控件 + 作用域, 右 = 选定持有期的 stat 面板
  if (!ImGui::BeginTable("##inspect_top", 2, ImGuiTableFlags_SizingStretchProp))
    return ask;
  ImGui::TableSetupColumn("##head", ImGuiTableColumnFlags_WidthStretch, 2.f);
  ImGui::TableSetupColumn("##stat", ImGuiTableColumnFlags_WidthStretch, 1.f);
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextColored(kColHead, "Factor:");
  ImGui::SameLine();
  // sel = 锚点行 (◂ ▸ / 自动起算 / Recompute 的对象); row = 显示行 = 现结果的权重 (切换期间整页继续画旧的, 新结果到了一次性换),
  // 无结果 (或结果权重已不在表里) 时 = sel
  const FactorRow *sel = v.find(v.anchor);
  if (!sel) {
    if (v.anchor.empty())
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Muted), "(无) 在 Factors 页点一行高光");
    else
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "%s (重扫中 / 已不在)", v.anchor.c_str());
    ImGui::EndTable();
    return ask;
  }
  const std::shared_ptr<const InspectResult> snap = latest(isvc);                // 现结果快照 (持锁只拷指针, 之后无锁读)
  const InspectResult *res = snap && snap->error.empty() ? snap.get() : nullptr; // 可画的结果
  const FactorRow *shown = res ? v.find(res->row) : nullptr;
  const FactorRow &row = shown ? *shown : *sel;
  const bool switching = row.key != sel->key;
  // 不切页换权重: 按表的显示序循环到相邻有效权重行 (自动起算随之)
  const FactorRow *prev = neighbor(v, -1), *next = neighbor(v, +1);
  ImGui::BeginDisabled(!prev);
  if (ImGui::ArrowButton("##prev_factor", ImGuiDir_Left))
    v.anchor = prev->key;
  ImGui::EndDisabled();
  ImGui::SameLine(0.f, 2.f);
  ImGui::BeginDisabled(!next);
  if (ImGui::ArrowButton("##next_factor", ImGuiDir_Right))
    v.anchor = next->key;
  ImGui::EndDisabled();
  ImGui::SameLine();
  ImGui::Text("%s  %s  #%s", row.name_cn.c_str(), row.name_en.c_str(), hold_name(static_cast<HoldId>(row.hold_src)).c_str());
  if (ImGui::IsItemHovered())
    tip("%s  (搜自 h %s)\n◂ ▸ 切到表里相邻的权重", row.file.c_str(), hold_name(static_cast<HoldId>(row.hold_src)).c_str());
  if (switching) {
    ImGui::SameLine();
    if (sel->error.empty())
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "→ %s  %s (计算中…)", sel->name_cn.c_str(), sel->name_en.c_str());
    else
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), "→ %s BROKEN: %s", sel->name_en.c_str(), sel->error.c_str());
  }
  ImGui::SameLine();
  ImGui::TextDisabled("|");
  ImGui::SameLine();
  if (!row.error.empty()) {
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), "BROKEN: %s", row.error.c_str());
    ImGui::EndTable();
    return ask;
  }
  ImGui::Text("[%s]", factor::stat::frame_name(row.frame));
  if (ImGui::IsItemHovered())
    tip("表达式按语法着色; 悬停表达式看整式卡片 (缩进树), 点击常驻\n"
        "• 前导 - (红) = 整体取反\n"
        "• 算子: 紫 = 逐点, 绿 = 时序窗, 橙 = 截面, 粉 = 组截面 (常驻卡片里悬停看说明)\n"
        "• 特征: 青 (前缀 档.层. 淡)\n"
        "• 参数: 黄 = d= / k= / h= 及其值, 品红 = 自由参数 (待 Search)\n"
        "• 括号按嵌套层轮换色\n"
        "• 蓝 ①②… = 公共子式 (卡片里各处只写编号, 定义列在「其中」)");
  ImGui::SameLine();
  expr_head(row.expr);
  if (!row.note.empty())
    ImGui::TextDisabled("%s", row.note.c_str());

  // ---- 控件行 (各切换控件之间留宽间隔, 不然 "▸ 分层 ◂" 连成一片) ----
  constexpr float kCtlGap = 24.f;
  const FeatureTable &ft = *ctx.ft;
  const bool busy = isvc.busy();
  const int n_hold = ft.y.holds.n;
  ImGui::AlignTextToFramePadding();
  ImGui::TextDisabled("级别");
  ImGui::SameLine(0.f, 4.f);
  ImGui::TextUnformatted(factor_level(ft.lv).name);
  ImGui::SameLine(0.f, kCtlGap);
  ImGui::BeginGroup(); // Hold 周期名 + 开 / 清仓 (时点 / 价分色; 占位 = 各持有期最宽一条, 后面的控件不随 Hold 跳)
  hold_cycler(v.hold_idx, ft);
  const HoldId cur_hold = v.hold(ft);
  if (n_hold) {
    float w_max = 0.f;
    for (int i = 0; i < n_hold; ++i)
      w_max = std::max(w_max, hold_points_line(hold_points(ft.y.holds.k[static_cast<size_t>(i)], ft.lv), false));
    ImGui::SameLine(0.f, kCtlGap * 0.5f);
    const float x0 = ImGui::GetCursorPosX();
    hold_points_line(hold_points(cur_hold, ft.lv));
    ImGui::SameLine(0.f, 0.f);
    ImGui::Dummy(ImVec2(std::max(0.f, x0 + w_max - ImGui::GetCursorPosX()), 0.f));
  }
  ImGui::EndGroup();
  if (ImGui::IsItemHovered())
    tip("各图看哪个持有期 (只影响显示; 与 Factors 页同一个)\n"
        "%s",
        kHoldRulesTip);

  // ---- 结果派生 (四级 Stage; 资产级换代即发 K 线请求) ----
  const std::string key = request_key(*sel, ctx);
  const int sel_hold = v.hold_idx;
  std::string message;
  {
    std::lock_guard<std::mutex> lock(isvc.mutex);
    message = isvc.message;
  }
  int k_sub = -1; // 右上选中资产 (结果 A 轴下标); -1 = 无
  if (res) {
    assert(res->n_hold == n_hold && "Inspect 与 FeatureTable 的标签组不一致");
    const uint64_t g = res->gen;
    ui.by_res.update(g, [&](ResDer &o) { derive_res(*res, o); });
    ui.by_hold.update({g, sel_hold, ui.absolute}, [&](HoldDer &d) { derive_hold(*res, sel_hold, ui.absolute, d); });
    if (ui.cursor_day < 0 || ui.cursor_day > res->scope.days)
      ui.cursor_day = res->scope.days;
    const int day = std::max(ui.cursor_day, 1) - 1; // 起点 (0) 也按首日排
    ui.by_day.update({g, day}, [&](DayDer &a) { derive_day(*res, day, a); });
    const PoolAxis &axis = res->read_scope.axis;
    size_t sub = axis.sub_of(ui.asset_gid); // 未选 / 不在本池轴内 → 光标日 R 最高者 (光标日无池内资产 → 全区间有效刻最多者), 结果一到就有 K 线
    if (sub >= axis.size()) {
      const int pick = !ui.by_day.val.order.empty() ? ui.by_day.val.order.front() : ui.by_res.val.fallback;
      if (pick >= 0) {
        sub = static_cast<size_t>(pick);
        ui.asset_gid = axis.global(sub);
      }
    }
    if (sub < axis.size()) {
      k_sub = static_cast<int>(sub);
      if (ui.by_asset.update({g, k_sub}, [&](AssetDer &a) { derive_asset(*res, k_sub, a); })) // 换结果 / 换资产 → 新代从头流
        ksvc.Request(kline_request(*res, ft, k_sub, ui.by_asset.gen));
    }
  }

  // ---- 作用域行 (左栏末: 作用域 + 分层 / Recompute / Cancel / 状态) + 选定持有期的 stat 面板 (右栏) ----
  // match = 结果就是当前请求 (选中行 + 作用域); 否则仍整页画旧结果 (服务不清旧 result), 新结果发布一次性换; 头部显示行 row 已随结果
  const bool match = res && res->key == key;
  assert(!res || res->row == row.key || row.key == sel->key); // 显示行 = 结果权重 (结果权重已不在表里时退回选中行)
  ImGui::AlignTextToFramePadding();
  if (snap && !snap->error.empty()) {
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), "算不了: %s", snap->error.c_str());
  } else if (res) {
    const StatScope &sc = res->scope;
    ImGui::TextDisabled("%s  %s..%s  %d 天 × %d 资产  满仓 %.1f%s", sc.pool.c_str(), misc::dash(sc.start_date).c_str(), misc::dash(sc.end_date).c_str(),
                        sc.days, sc.A, res->n_hold ? static_cast<double>(res->hold[0].cap) : 0.0, match ? "" : "  (旧结果, 新请求计算中…)");
    if (ImGui::IsItemHovered())
      tip("有效率 %.1f%%  可秩率 %.1f%%\n耗时 %.0f ms (%s, %s)", res->valid_pct, res->rank_pct, res->eval_ms, sc.backend.c_str(), sc.time.c_str());
  } else {
    ImGui::TextDisabled("%s", busy ? "计算中…" : (ctx.axis_ready ? "尚未计算 (自动起算 / Recompute)" : "资产轴未就绪, 先在 Database 页扫描"));
  }
  ImGui::SameLine(0.f, kCtlGap);
  {
    static const char *const kModes[2] = {"超额", "绝对"};
    int abs_idx = ui.absolute ? 1 : 0;
    if (cycler("分层", abs_idx, kModes, 2))
      ui.absolute = abs_idx == 1;
  }
  // 标签一律毛价格收益, 成本只进期限结构; 超额 = 组均 (lv − mkt), 绝对 = 组均 lv; LS = top(lv) + bottom(sv) 市场中性, 两口径同一条.
  // 尾部 = G20 / G1 内更极端的 50% / 20% / 5% (= 整截面 2.5% / 1% / 0.25%): 每级一条分层线 + 一条 LS, 右侧截面同步加柱, 越极端越细
  if (ImGui::IsItemHovered())
    tip("分层图的口径: 窗口内日收益对数累计 × 一年 / 窗口天数 (全部线同一系数)\n"
        "• 超额: 减去市场, 看形状\n"
        "• 绝对: 含市场\n"
        "• 点图例 \"LS 50%%\" 等可看更极端的尾部");
  ImGui::SameLine(0.f, kCtlGap);
  {
    const bool can_win = res != nullptr;
    const int days = can_win ? res->scope.days : 1;
    int w = ui.window > 0 ? std::min(ui.window, days) : days;
    ImGui::SetNextItemWidth(160.f);
    ImGui::BeginDisabled(!can_win);
    if (ImGui::SliderInt("##window", &w, 1, days, w >= days ? "窗口 全段" : "窗口 %d 天", ImGuiSliderFlags_Logarithmic | ImGuiSliderFlags_AlwaysClamp))
      ui.window = w >= days ? 0 : w;
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("分层图的滚动窗口 (交易日, 对数刻度): 每点 = 该日前 W 日的对数累计 × 一年 / W\n"
          "• 拉满 = 全段: 从起点的对数累计, 末点 = 全段对数年化\n"
          "• 起点前不足 W 日按 0 补\n"
          "• 右侧截面柱 = 光标日的窗口值, 图上淡色带 = 该窗口\n"
          "• 图例的对数年化 / 夏普 / 年换手恒为全段");
  }
  ImGui::SameLine(0.f, kCtlGap);
  const bool can_run = !busy && ctx.axis_ready && n_hold > 0 && sel->error.empty();
  // 手动起算 (算的是锚点行): 自动起算在 AutoInspect (两页都每帧调), 记下 key 免它重起
  const auto ask_sel = [&](InspectAsk a) {
    ask = std::move(a);
    ui.last_key = key;
  };
  ImGui::BeginDisabled(!can_run);
  if (ImGui::Button("Recompute", ImVec2(80, 0)))
    ask_sel({.row = *sel, .reload = true});
  ImGui::EndDisabled();
  // 重读特征库 → eval (CPU) → Stat; 留毛口径一级 Row[H][T] + 二级 + 各金额段组均冲击 (期限结构净线). 换因子自动起算只补缺的特征
  if (ImGui::IsItemHovered())
    tip(ctx.axis_ready ? "弃缓存重算 (换因子会自动算, 一般不用点)" : "资产轴未就绪: 先在 Database 页扫描");
  ImGui::SameLine();
  ImGui::BeginDisabled(!busy);
  if (ImGui::Button("Cancel", ImVec2(60, 0)))
    isvc.RequestCancel();
  ImGui::EndDisabled();
  ImGui::SameLine(0.f, kCtlGap);
  ImGui::SetNextItemWidth(80.f);
  ImGui::InputInt("##top_n", &ui.top_n, 0, 0);
  ui.top_n = std::max(ui.top_n, 1);
  if (ImGui::IsItemHovered())
    tip("导出的 N: 做多端前 N 只 (两个导出共用)");
  const bool can_export = can_run && match;
  const auto export_button = [&](const char *label, InspectExport ex, const char *help) {
    ImGui::SameLine();
    ImGui::BeginDisabled(!can_export);
    if (ImGui::Button(label, ImVec2(80, 0)))
      ask_sel({.row = *sel, .ex = ex, .top_n = ui.top_n});
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("%s", help);
  };
  export_button("导出进出", InspectExport::Log,
                "逐行 (因子层) 按池内秩取做多端前 N 只, 只记进 / 出: 一段一行\n"
                "• 列 = 代码,名称 + 进端 (时刻,名次,价) + 出端 (同) + px_ret + w\n"
                "• 价 = 本行 close (不复权), px_ret = 按复权因子折算的收益\n"
                "• out_rank = 掉出时的名次 (0 = 出池 / 无值); 期末未平 = 末行时刻 + 当前名次 (≤ N, 按末行估值)\n"
                "• 写到 <导出目录>/<池>/<层>/<因子>_w<权重号>_top<N>_log.csv (就用现结果, 不重评)");
  export_button("导出名单", InspectExport::Snap,
                "期末 (末行) 做多端前 N 只的名单 = 进出里期末未平的段, 按名次一行 (与进出同列)\n"
                "• out_* = 末行时刻 / 当前名次 / close (不复权); in_* = 本段入选时刻 / 名次 / 价, px_ret = 入选至今的复权收益\n"
                "• 写到 <导出目录>/<池>/<层>/<因子>_w<权重号>_top<N>_snap.csv (就用现结果, 不重评)");
  ImGui::SameLine();
  ImGui::Text("Status:");
  ImGui::SameLine();
  TextProgress(isvc);
  if (!message.empty()) {
    ImGui::SameLine();
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "| %s", message.c_str());
  }
  ImGui::TableNextColumn();
  if (res)
    hold_stat_panel(*res, res->hold[sel_hold]);
  ImGui::EndTable();
  ImGui::Spacing();

  // ---- 2×2 图 ----
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const float sp = ImGui::GetStyle().ItemSpacing.x;
  const ImVec2 cell(std::max(100.f, (avail.x - sp) * 0.5f), std::max(100.f, (avail.y - ImGui::GetStyle().ItemSpacing.y) * 0.5f));
  const char *wait_hint = busy ? "计算中…" : "Recompute 后可见";

  HoldDer &der = ui.by_hold.val;
  if (res) {
    roll_layers(der, ui.window > 0 ? std::min(ui.window, der.days) : der.days);
    plot_layers(der, ui.absolute, ui.cursor_day, cell);
  } else
    empty_plot("分层对数累计###layers", cell, wait_hint);
  ImGui::SameLine();
  // 右上: 头行 (◂ ▸ 步进 + 资产轴条) + K 线
  if (res && k_sub >= 0) {
    ImGui::BeginGroup();
    const DayDer &ax = ui.by_day.val;
    const int n = static_cast<int>(ax.order.size());
    int pos = -1; // 选中资产在光标日序里的位置 (-1 = 当日无值)
    for (int i = 0; i < n; ++i)
      if (ax.order[static_cast<size_t>(i)] == k_sub) {
        pos = i;
        break;
      }
    char name[96];
    asset_label(ctx, ui.asset_gid, name, sizeof(name));
    bool moved = false;
    const float row_x0 = ImGui::GetCursorPosX();
    ImGui::BeginDisabled(pos <= 0);
    if (ImGui::ArrowButton("##prev_asset", ImGuiDir_Left)) // 沿光标日序步进 (#1 = G20 侧)
      --pos, moved = true;
    ImGui::EndDisabled();
    ImGui::SameLine(0.f, 2.f);
    ImGui::BeginDisabled(pos < 0 || pos + 1 >= n);
    if (ImGui::ArrowButton("##next_asset", ImGuiDir_Right))
      ++pos, moved = true;
    ImGui::EndDisabled();
    ImGui::SameLine();
    const ImGuiStyle &st = ImGui::GetStyle();
    const float strip_w = std::max(50.f, cell.x - (ImGui::GetCursorPosX() - row_x0) - ImGui::CalcTextSize("(?)").x - st.ItemSpacing.x);
    if (plot_asset_axis(ui, ctx, pos, ImVec2(strip_w, ImGui::GetFrameHeight())))
      moved = true;
    ImGui::SameLine();
    ImGui::AlignTextToFramePadding();
    ImGui::TextDisabled("(?)");
    // R(t) = r16(x) / kRankMax (CS 截面秩 / TS 自身分位), 与组号同向; 池 = 截面门控 g, 出池段秩不入评估 (K 线用不看池的秩淡色显示);
    // 选中沿资产粘住: 拖光标只换序, K 线不重载, 换池轴才重选.
    // 青线 line_t = EMA_L(个股)_{t−L} · exp(EMA_S(log(I_t / EMA_L(I)_{t−L}))), L = kRefDays 交易日行数, S = kRefSmooth 行:
    //   基准 = L 行前的 EMA_L (当前价不进基准), 指数偏移再 EMA_S 压分钟噪声; 个股 close 无成交分钟前值填充, 跨日连续算; 线从首根蜡烛 + L 起有值
    // 黄线每帧按视野内首根蜡烛重锚, 带着全区间历史, 长视野下与个股渐行渐远
    if (ImGui::IsItemHovered())
      tip("资产条 = 光标日池内全部资产按因子值排序 (左 = 因子值最高, G20 侧), 格色 = 组色\n"
          "• 换资产: ◂ ▸ / 在条上按下选中, 按住拖动连续换\n"
          "K 线图例\n"
          "• 蜡烛色 = 持仓组色: 上一根收尾时的因子组 (G1 蓝 → G20 橙; 淡 = 池外, 暗灰 = 无值)\n"
          "• 青线 = 个股跟着指数近期走势应在的价; 蜡烛 − 青线 = 相对指数的偏移\n"
          "• 黄线 = 池等权指数 (默认隐藏)\n"
          "• 累计 rIC (右轴) = 当前 Hold 的逐行 rIC 累计; 斜率 = 该段因子有效性; 蓝 = 新高, 回撤越深越红");
    const float sp_y = st.ItemSpacing.y;
    if (moved && pos >= 0 && pos < n)
      ui.asset_gid = ax.gid[static_cast<size_t>(pos)];
    char title[160];
    std::snprintf(title, sizeof(title), "分钟K %s###kline", name);
    const float kh = std::max(60.f, cell.y - ImGui::GetFrameHeight() - sp_y);
    plot_kline(ui, *res, ksvc.stream(), ui.cursor_day, title, ImVec2(cell.x, kh));
    ImGui::EndGroup();
  } else {
    empty_plot("资产 K 线###kline", cell, wait_hint);
  }

  if (res) { // 左下一格分两半: rIC 分布 | 因子分布
    const ImVec2 half(std::max(50.f, (cell.x - sp) * 0.5f), cell.y);
    plot_ic(*res, der, sel_hold, half);
    ImGui::SameLine();
    plot_alpha(*res, half);
  } else
    empty_plot("IC 分布###ic", cell, wait_hint);
  ImGui::SameLine();
  // 右下一格分两半: 调仓缓冲热力图 | 期限结构 + 日内 rIC (上下). 缓冲 / 期限结构同一份 stat: Inspect 结果优先 (另带池指数), 否则 Factors 表的
  const ImVec2 half(std::max(50.f, (cell.x - sp) * 0.5f), cell.y);
  const ImVec2 half_v(half.x, std::max(50.f, (half.y - ImGui::GetStyle().ItemSpacing.y) * 0.5f));
  const EvalStat *ev = res ? static_cast<const EvalStat *>(res) : row.has_stat && row.n_hold == n_hold ? static_cast<const EvalStat *>(&row)
                                                                                                       : nullptr;
  const char *src = res ? "Inspect" : row.stat_from_file ? "文件 stat"
                                                         : "Factors Run";
  constexpr const char *kNoStat = "无 stat (Factors 页 Run 或此处 Recompute)";
  if (ev)
    plot_buf(*ev, ctx.fee, ctx.amt, sel_hold, ui.buf_metric, half);
  else
    empty_plot("调仓缓冲###buf", half, kNoStat);
  ImGui::SameLine();
  ImGui::BeginGroup();
  if (ev)
    plot_term(*ev, res ? res->pool_ann : nullptr, ctx.fee, sel_hold, src, half_v);
  else
    empty_plot("期限结构###term", half_v, kNoStat);
  if (res)
    plot_tod(der, ui.by_res.val, half_v);
  else
    empty_plot("日内 rIC###tod", half_v, wait_hint);
  ImGui::EndGroup();
  return ask;
}

} // namespace GUI::Alpha
