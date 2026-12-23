// Alpha → Inspect 页: 派生四级 (结果 → 持有期 → 光标日 → 资产)
#include "alpha/gui/tab/inspect/Common.hpp"
#include <algorithm>
#include <cmath>
#include <limits>
#include <vector>

namespace alpha::gui::detail {

// ============================================================================
// 派生四级: 结果 → 持有期 → 光标日 → 资产 (UI 线程, 读结果快照, 键变才重算)
// ============================================================================

// 结果级 (一趟 rx): 各资产全区间池内有效刻数 → fallback; TS 口径另记每行池内有效格 (rx 已按所评方向定向) 落 G20 / G1 的占比,
// 按行号沿交易日取均值 (该行无有效格的日不计)
void derive_res(const app::InspectResult &res, ResDer &o) {
  const int A = res.scope.A, T = res.scope.T, S = factor_level(res.lv).seg;
  assert(res.rx.size() == static_cast<size_t>(T) * A);
  std::vector<int> n_hits(static_cast<size_t>(A), 0), nd(static_cast<size_t>(S), 0);
  std::vector<double> top(static_cast<size_t>(S), 0.0), bot(static_cast<size_t>(S), 0.0);
  for (int t = 0; t < T; ++t) {
    const uint16_t *row = res.rx.data() + static_cast<size_t>(t) * A;
    int n = 0, nt = 0, nb = 0;
    for (int a = 0; a < A; ++a) {
      if (row[a] == factor::stat::kRankNone)
        continue;
      const int g = factor::stat::group_of(row[a]);
      ++n_hits[static_cast<size_t>(a)], ++n, nt += g == K - 1, nb += g == 0;
    }
    if (!n)
      continue;
    const size_t s = static_cast<size_t>(t % S);
    top[s] += static_cast<double>(nt) / n, bot[s] += static_cast<double>(nb) / n, ++nd[s];
  }
  o = ResDer{};
  const auto it = std::max_element(n_hits.begin(), n_hits.end());
  o.fallback = *it > 0 ? static_cast<int>(it - n_hits.begin()) : -1;
  if (res.frame != factor::stat::Frame::Ts)
    return;
  o.occ_top.assign(static_cast<size_t>(S), std::numeric_limits<float>::quiet_NaN());
  o.occ_bot = o.occ_top;
  for (size_t s = 0; s < static_cast<size_t>(S); ++s)
    if (nd[s])
      o.occ_top[s] = static_cast<float>(top[s] / nd[s]), o.occ_bot[s] = static_cast<float>(bot[s] / nd[s]);
}

// 持有期级: 分层 / LS 线 = InspectResult::nav (净值引擎 Realize) 选定口径的日收益 (Layer::derive_layers)
// + 逐行 rIC 的时序 / 累计 / 回撤 / 日内均 (rIC 分布 = InspectResult::ic_agg, IcPdfP 成品, Run 行小图是它的迷你版)
void derive_hold(const app::InspectResult &res, int hi, bool absolute, HoldDer &d) {
  d = HoldDer{};
  const int T = res.scope.T, days = res.scope.days, S = factor_level(res.lv).seg;
  assert(hi >= 0 && hi < res.n_hold() && T == days * S && days >= 1);
  assert(res.nav.n == res.n_hold() * kNavLines && res.nav.P == days);
  const HoldEval &h = res.by_hold[static_cast<size_t>(hi)];
  const float *lay[layers::kLayerLines], *ls[layers::kLsLines];
  float turn[layers::kLsLines];
  const int base = absolute ? 0 : kNavSet;
  for (int i = 0; i < layers::kLayerLines; ++i)
    lay[i] = res.nav_at(hi, base + i);
  for (int i = 0; i < layers::kLsLines; ++i) {
    ls[i] = res.nav_at(hi, base + kNavLayers + i);
    turn[i] = static_cast<float>(factor::stat::turn_ann(h, h.turn.lv[i]));
  }
  derive_layers(d, res.dates, lay, ls, turn);
  const float *ric = res.ric_at(hi);
  d.ic_cum.resize(static_cast<size_t>(T));
  d.ic_dd.resize(static_cast<size_t>(T));
  d.ic_series.reserve(static_cast<size_t>(T));
  double ic_sum = 0.0, ic_peak = 0.0;
  for (int t = 0; t < T; ++t) {
    if (!std::isnan(ric[t])) {
      d.ic_series.push_back(ric[t]);
      ic_sum += ric[t];
    }
    ic_peak = std::max(ic_peak, ic_sum);
    d.ic_cum[static_cast<size_t>(t)] = static_cast<float>(ic_sum);
    d.ic_dd[static_cast<size_t>(t)] = static_cast<float>(ic_peak - ic_sum);
    d.ic_dd_max = std::max(d.ic_dd_max, d.ic_dd[static_cast<size_t>(t)]);
  }
  d.tod_ic.assign(res.tod_at(hi), res.tod_at(hi) + S);
  d.tod_row = h.row;
}

// 光标日级 = 资产轴: 光标日 (day = 交易日下标) 各资产的日内均 R (有效刻平均) → 降序 (左 = G20 侧; 并列按池轴序); 当日无一有效刻的资产不列
void derive_day(const app::InspectResult &res, int day, DayDer &o) {
  const int A = res.scope.A, S = factor_level(res.lv).seg;
  assert(day >= 0 && day < res.scope.days && res.rx.size() == static_cast<size_t>(res.scope.T) * A);
  std::vector<float> mean(static_cast<size_t>(A), 0.f);
  std::vector<int> n(static_cast<size_t>(A), 0);
  for (int t = day * S; t < (day + 1) * S; ++t) {
    const uint16_t *row = res.rx.data() + static_cast<size_t>(t) * A;
    for (int a = 0; a < A; ++a) {
      const float v = factor::stat::rank_of_r16(row[a], -1.f);
      mean[static_cast<size_t>(a)] += v < 0.f ? 0.f : v;
      n[static_cast<size_t>(a)] += v >= 0.f;
    }
  }
  o = DayDer{};
  for (int a = 0; a < A; ++a)
    if (n[static_cast<size_t>(a)]) {
      mean[static_cast<size_t>(a)] /= static_cast<float>(n[static_cast<size_t>(a)]);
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
void derive_asset(const app::InspectResult &res, int sub, AssetDer &o) {
  const int A = res.scope.A, T = res.scope.T;
  assert(sub >= 0 && sub < A && res.rx.size() == static_cast<size_t>(T) * A && res.rx_all.size() == res.rx.size());
  o.r.resize(static_cast<size_t>(T));
  o.r_all.resize(static_cast<size_t>(T));
  for (int t = 0; t < T; ++t) {
    const size_t i = static_cast<size_t>(t) * A + static_cast<size_t>(sub);
    o.r[static_cast<size_t>(t)] = factor::stat::rank_of_r16(res.rx[i], -1.f);
    o.r_all[static_cast<size_t>(t)] = factor::stat::rank_of_r16(res.rx_all[i], -1.f);
  }
}

// 资产级的 K 线流请求 (gen = 资产级 gen): 读主池 (标签库: 目录 + 池轴) 沿结果日期表, 因子层 (列集由服务按层定)
app::KlineRequest kline_req(const app::InspectResult &res, int sub, uint64_t gen) {
  return {.gen = static_cast<uint32_t>(gen), .scope = res.read_scope, .dates = res.dates, .sub = sub, .level = factor_level(res.lv).level};
}

// 四级 Stage 按现结果推进 (资产级换代即发 K 线请求)
int derive(const app::InspectResult &res, int sel_hold, TabInspectState &ui, app::KlineService &ksvc) {
  int k_sub = -1;
  const uint64_t g = res.gen;
  ui.by_res.update(g, [&](ResDer &o) { derive_res(res, o); });
  ui.by_hold.update({g, sel_hold, ui.absolute}, [&](HoldDer &d) { derive_hold(res, sel_hold, ui.absolute, d); });
  if (ui.cursor_day < 0 || ui.cursor_day > res.scope.days)
    ui.cursor_day = res.scope.days;
  const int day = std::max(ui.cursor_day, 1) - 1; // 起点 (0) 也按首日排
  ui.by_day.update({g, day}, [&](DayDer &a) { derive_day(res, day, a); });
  const data::fund::PoolAxis &axis = res.read_scope.axis;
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
    if (ui.by_asset.update({g, k_sub}, [&](AssetDer &a) { derive_asset(res, k_sub, a); })) // 换结果 / 换资产 → 新代从头流
      ksvc.request(kline_req(res, k_sub, ui.by_asset.gen));
  }
  return k_sub;
}

} // namespace alpha::gui::detail
