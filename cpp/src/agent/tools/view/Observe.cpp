#include "agent/tools/view/Factor.hpp"
#include "lib/math/fit/Lsq.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <numeric>
#include <span>
#include <utility>

namespace agent::view::detail {

namespace {

// 同股同日的相邻格合成一段。段收益取格均值, 对总超额的贡献取格之和。
EndStats end_stats(std::vector<CellRec> cells, const std::vector<EvRec> &events, int seg, bool top, size_t points) {
  EndStats out;
  std::ranges::sort(cells, [](const CellRec &x, const CellRec &y) { return x.a != y.a ? x.a < y.a : x.u < y.u; });
  std::vector<double> excess, contrib;
  double gain = 0, loss = 0;
  math::MeanSd avg;
  for (size_t i = 0; i < cells.size();) {
    size_t j = i + 1;
    double sum = cells[i].ex;
    while (j < cells.size() && cells[j].a == cells[i].a && cells[j].u == cells[j - 1].u + 1 && cells[j].u / seg == cells[i].u / seg)
      sum += cells[j++].ex;
    const double x = sum / static_cast<double>(j - i);
    excess.push_back(x);
    contrib.push_back(sum);
    avg.add(x);
    out.right += top ? x > 0 : x < 0;
    (sum > 0 ? gain : loss) += sum;
    i = j;
  }
  out.count = excess.size();
  if (out.count) {
    std::ranges::sort(excess);
    std::ranges::sort(contrib);
    out.mean = avg.mean();
    out.median = math::quantile_sorted<double>(excess, 0.5);
    out.p10 = math::quantile_sorted<double>(excess, 0.1);
    out.p90 = math::quantile_sorted<double>(excess, 0.9);
    out.right /= static_cast<double>(out.count);
    double worst = 0, best = 0;
    for (size_t i = 0; i < std::max<size_t>(1, out.count / 10); ++i) {
      worst += std::min(0.0, contrib[i]);
      best += std::max(0.0, contrib[out.count - 1 - i]);
    }
    if (loss < 0)
      out.worst = worst / loss;
    if (gain > 0)
      out.best = best / gain;
  }
  for (Tag tag : kShowTags) {
    const size_t j = static_cast<size_t>(tag);
    math::MeanSd with, without;
    for (const CellRec &x : cells)
      ((x.mk >> j) & 1u ? with : without).add(x.ex);
    out.tags[j] = {cells.empty() ? kNaN : static_cast<double>(with.n) / static_cast<double>(cells.size()), with.mean(), without.mean()};
  }
  // 开仓前后按段等距抽样, 同日事件聚类估标准误。
  const size_t step = std::max<size_t>(1, events.size() / kEvents);
  for (size_t j = 0; j < points; ++j) {
    math::MeanSd m;
    std::map<int, math::MeanSd> by;
    for (size_t i = 0; i < events.size(); i += step)
      if (std::isfinite(events[i].v[j]))
        m.add(events[i].v[j]), by[events[i].d0].add(events[i].v[j]);
    double sq = 0;
    for (const auto &[day, group] : by) {
      const double d = group.sum - static_cast<double>(group.n) * m.mean();
      sq += d * d;
    }
    out.path.push_back({m.mean(), by.size() >= 2 ? std::sqrt(sq) / static_cast<double>(m.n) : kNaN});
  }
  return out;
}

double dot(std::span<const double> a, std::span<const double> b) { return std::inner_product(a.begin(), a.end(), b.begin(), 0.0); }

void resid_into(const std::vector<std::vector<double>> &X, std::span<const double> y, std::vector<double> &res) {
  const size_t m = X.size();
  const int n = static_cast<int>(m);
  std::vector<double> g(m * m), beta(m);
  for (size_t i = 0; i < m; ++i) {
    for (size_t j = 0; j <= i; ++j)
      g[i * m + j] = dot(X[i], X[j]);
    beta[i] = dot(X[i], y);
  }
  res.assign(y.begin(), y.end());
  if (!math::lsq::ridge(g.data(), n, 1e-9)) // 参照全零: 无可剥
    return;
  [[maybe_unused]] const bool pd = math::lsq::chol(g.data(), n);
  assert(pd && "剥参照: 非正定");
  math::lsq::chol_solve(g.data(), n, beta.data());
  for (size_t j = 0; j < m; ++j)
    for (size_t i = 0; i < res.size(); ++i)
      res[i] -= beta[j] * X[j][i];
}

// 剥后 rIC: 因子秩扣掉参照后的残差与收益秩的相关, 再乘残差占因子秩的 σ 比 (= 仍按因子秩与收益秩的 σ 归一的协方差);
//   残差不拉回满秩, 只算它真剩下的那份: 参照与因子同一份信息 → 0, 无关 → 原 rIC
double kept_ric(std::span<const double> res, std::span<const double> rf, std::span<const double> ry) {
  const double rr = dot(res, res), ff = dot(rf, rf);
  return rr > 0.0 && ff > 0.0 ? math::pearson(res, ry) * std::sqrt(rr / ff) : 0.0;
}

// 要点里的时段名: 竞价段只写 "竞价"
std::string part_short(const Slot &p) { return p.k0 == 0 && p.k1 > 0 && p.name.ends_with("竞价") ? std::string("竞价") : p.name; }

std::vector<std::string> inputs_of(const FactorSpec &factor, const std::vector<std::string> &exprs) {
  std::vector<std::string> v{fx::to_str(factor.e, factor.e.root().args[0])};
  v.insert(v.end(), exprs.begin(), exprs.end());
  return v;
}

} // namespace

FactorScan::FactorScan(const ViewEnv &e, const Eval &v, const FactorSpec &f, const std::vector<std::string> &exprs, std::string c)
    : env(e), ev(v), factor(f), cut(std::move(c)), seg(e.fsc.ft->seg), s(e, true, inputs_of(f, exprs)), ps(parts_of(seg, e.ctx->open, e.ctx->clock)), pr(part_of_row(ps, seg)), by_tod(ps.size()),
      lag(seg > 1 ? std::max(6 * seg, 31) : 21), hold_rows(hold_on(e.ctx->hold, factor::geo_of(seg)).h), me(v.hs[static_cast<size_t>(e.ctx->hold)]),
      cr(me.br >= 0 ? me.br : static_cast<int>(std::ranges::find(st::kBufRatios, 0.05) - std::begin(st::kBufRatios))), cn(me.br >= 0 ? me.bn : 0),
      cturn(v.grid.at({cr, cn}).pnl.turn()), hb(cr, cn, cturn, seg), strong(st::rank_thr(1.0 - kChartTail)), salt(seed_of(f.e.canon)) {
  if (seg > 1) {
    for (const int w : {5, 30})
      b_names.push_back("近 " + std::to_string(w) + " 行收益"), ret_lags.push_back(w);
    for (const char *nm : {"当日至今收益", "前 1 日收益", "前 5 日收益", "当日至今成交额", "当日至今振幅", "日内位置", "价格"})
      b_names.emplace_back(nm);
  } else {
    for (const int w : {1, 5, 20})
      b_names.push_back(w == 1 ? "当日收益" : std::to_string(w) + " 日收益"), ret_lags.push_back(w);
    for (const char *nm : {"成交额", "振幅", "价格"})
      b_names.emplace_back(nm);
  }
  for (size_t i = 1; i < s.features.size(); ++i)
    if (s.features[i].err.empty())
      refs.push_back(i);
  for (const size_t i : refs)
    names.push_back("E" + std::to_string(i) + " `" + s.features[i].raw + "`");
  names.insert(names.end(), b_names.begin(), b_names.end());
  ct = Contrast(names.size());
  if (seg > 1) {
    const double m = 240.0 / (seg - env.ctx->open);
    for (const auto &[nm, mins] : {std::pair{"2 小时", 120}, std::pair{"1 小时", 60}})
      if (const int k = static_cast<int>(std::lround(mins / m)); k >= 2)
        pts.push_back({"开仓前 " + std::string(nm) + " (" + std::to_string(k) + " 行)", -k});
    pts.push_back({"开仓前 " + text::fmt("%.0f 分钟", m) + " (1 行)", -1});
    pts.push_back({"开仓", 0});
    if (hold_rows > 1)
      pts.push_back({"开仓后 " + text::fmt("%.0f 分钟", m) + " (1 行)", 1});
    for (const auto &[nm, mins] : {std::pair{"1 小时", 60}, std::pair{"2 小时", 120}})
      if (const int k = static_cast<int>(std::lround(mins / m)); k >= 2 && k < hold_rows)
        pts.push_back({"开仓后 " + std::string(nm) + " (" + std::to_string(k) + " 行)", k});
  } else {
    pts = {{"开仓前 5 日", -5}, {"开仓前 1 日", -1}, {"开仓", 0}};
    if (hold_rows > 1)
      pts.push_back({"开仓后 1 日", 1});
  }
  pts.push_back({"持有期末 " + hold_cell(env.ctx->hold, seg), hold_rows});
  assert(pts.size() <= 8);
}

StreamCfg FactorScan::cfg() {
  return {.factor = &factor,
          .features = &s.features,
          .bars = kViewBars,
          .front = std::max({seg > 1 ? 7 : 22, (lag + seg - 1) / seg + 1, (hb.front() + seg - 1) / seg + 1}),
          .back = std::max(hold_rows, hb.back()) / seg + 2,
          .work = sizeof(double) + 3.0 * sizeof(float)};
}

void FactorScan::chunk(const ChunkView &cv, alpha::factors::Lease &F) {
  s.chunk(cv, F);
  const int T = cv.blk.s.T, A = cv.blk.s.A, n_stat = cv.t_hi - cv.t_lo, total_T = static_cast<int>(cv.dates.size()) * seg;
  const size_t M = names.size();
  for (int r = 0; r < n_stat; ++r) {
    const int u = cv.u0 + r;
    all.add(cv.rows[static_cast<size_t>(r)], st::Ret::Excess);
    if (seg > 1)
      by_tod[static_cast<size_t>(pr[static_cast<size_t>(u % seg)])].add(cv.rows[static_cast<size_t>(r)], st::Ret::Excess);
    by_month[cv.dates[static_cast<size_t>(u / seg)] / 100].add(cv.rows[static_cast<size_t>(r)], st::Ret::Excess);
  }
  const Price price(cv.blk, cv.bm, kViewBars, env.ctx->open);
  const std::vector<float> e = block_excess_steps(F.S.ex, cv.blk, price, cv.blk.u0);
  std::vector<double> cum(e.size());
  std::vector<float> damt(e.size()), dhi(e.size()), dlo(e.size());
  F.S.ex.rows(A, [&](int a0, int a1, int) {
    const size_t W = static_cast<size_t>(a1 - a0);
    std::vector<double> acc(W, 0.0), amount_s(W, 0.0);
    std::vector<float> h(W, -INFINITY), l(W, INFINITY);
    for (int t = 0; t < T; ++t) {
      const size_t row = static_cast<size_t>(t) * static_cast<size_t>(A);
      for (int a = a0; a < a1; ++a) {
        const size_t j = static_cast<size_t>(a - a0), k = row + static_cast<size_t>(a);
        cum[k] = acc[j] += e[k];
        if (t % seg == 0)
          amount_s[j] = 0.0, h[j] = -INFINITY, l[j] = INFINITY;
        if (const double av = price(Amount, t, a); std::isfinite(av))
          amount_s[j] += av;
        if (price.traded(t, a))
          h[j] = std::fmax(h[j], static_cast<float>(price(High, t, a))), l[j] = std::fmin(l[j], static_cast<float>(price(Low, t, a)));
        damt[k] = static_cast<float>(amount_s[j]), dhi[k] = h[j], dlo[k] = l[j];
      }
    }
  });
  const auto ret = [&](int a, int t1, int t0) { return cum[static_cast<size_t>(t1) * static_cast<size_t>(A) + static_cast<size_t>(a)] - cum[static_cast<size_t>(std::max(0, t0)) * static_cast<size_t>(A) + static_cast<size_t>(a)]; };
  const alpha::factors::LabelPlanes &lb = *cv.blk.y.labels[0];
  // 对照 (抽样行)
  const int rstep = row_step(std::max(1, (cv.w_rows() - lag) / kExplainRows), seg);
  std::vector<Contrast> ta(static_cast<size_t>(F.S.ex.threads()), Contrast(M));
  F.S.ex.rows(n_stat, [&](int r0, int r1, int tid) {
    Contrast &q = ta[static_cast<size_t>(tid)];
    std::vector<double> fxv, ey, hy, rf, rf_raw, ry, res, rres, one(M), sub_f, sub_y;
    std::vector<uint8_t> buy;
    std::vector<int> hg;
    std::vector<std::vector<double>> bv(M), X(M);
    st::Row w;
    for (int r = r0; r < r1; ++r) {
      const int t = cv.t_lo + r, u = cv.u0 + r;
      if (u < lag || t < lag || (u - lag) % rstep != 0 || !opens(u, env))
        continue;
      const float market = market_of(cv, t);
      if (!std::isfinite(market))
        continue;
      const int td = t - t % seg;
      const size_t base = static_cast<size_t>(t) * static_cast<size_t>(A);
      fxv.clear(), ey.clear(), hy.clear(), buy.clear(), hg.clear();
      for (std::vector<double> &v : bv)
        v.clear();
      for (int a = 0; a < A; ++a) {
        const size_t k = base + static_cast<size_t>(a);
        if (!cv.blk.y.gate[k] || cv.rx[k] == st::kRankNone || !lb.m[k])
          continue;
        size_t col = 0;
        for (const size_t i : refs)
          one[col++] = cv.feature_pl[i] && cv.feature_pl[i]->m[k] ? static_cast<double>(cv.feature_pl[i]->v[k]) : kNaN;
        for (const int rw : ret_lags)
          one[col++] = ret(a, t, t - rw);
        if (seg > 1) {
          const double cl = price(Close, t, a), h = dhi[k], l = dlo[k];
          one[col++] = ret(a, t, td - 1), one[col++] = ret(a, td - 1, td - 1 - seg), one[col++] = ret(a, td - 1, td - 1 - 5 * seg);
          one[col++] = damt[k], one[col++] = h > l ? (h - l) / price.pre(t, a) : 0.0, one[col++] = h > l ? (cl - l) / (h - l) : 0.5, one[col++] = cl;
        } else {
          one[col++] = price(Amount, t, a), one[col++] = (price(High, t, a) - price(Low, t, a)) / price.pre(t, a), one[col++] = price(Close, t, a);
        }
        if (!std::all_of(one.begin(), one.end(), [](double x) { return std::isfinite(x); }))
          continue;
        fxv.push_back(rank_of_r16(cv.rx[k])), ey.push_back(static_cast<double>(h2f(lb.lv[k])) - market);
        const HeldCell *hc = held_cell(cv.cells[static_cast<size_t>(r)], a);
        hy.push_back(hc ? static_cast<double>(hc->ret) : 0.0), buy.push_back(hc ? 1 : 0), hg.push_back(hc ? hc->g : -1);
        for (size_t j = 0; j < M; ++j)
          bv[j].push_back(one[j]);
      }
      const size_t n = fxv.size();
      if (n < static_cast<size_t>(3 * kMinCs))
        continue;
      math::ranks(fxv, rf_raw), math::ranks(ey, ry);
      rf.resize(n);
      for (size_t i = 0; i < n; ++i)
        rf[i] = rf_raw[i] - 0.5 * static_cast<double>(n - 1);
      const double fr = math::pearson(rf, ry);
      if (!std::isfinite(fr))
        continue;
      q.fric.add(fr);
      res.resize(n);
      for (size_t j = 0; j < M; ++j) {
        math::ranks(bv[j], X[j], true);
        q.corr[j].add(math::pearson(rf, X[j])), q.bric[j].add(math::pearson(X[j], ry));
        const double xx = dot(X[j], X[j]), beta = xx > 0.0 ? dot(X[j], rf) / xx : 0.0;
        for (size_t i = 0; i < n; ++i)
          res[i] = rf[i] - beta * X[j][i];
        q.sric[j].add(kept_ric(res, rf, ry));
        const auto third_of = [&](size_t i) { return std::min<size_t>(2, static_cast<size_t>((X[j][i] + 0.5 * static_cast<double>(n - 1)) * 3.0 / static_cast<double>(n))); };
        for (int th = 0; th < 3; ++th) {
          sub_f.clear(), sub_y.clear();
          for (size_t i = 0; i < n; ++i)
            if (third_of(i) == static_cast<size_t>(th))
              sub_f.push_back(fxv[i]), sub_y.push_back(ey[i]);
          if (sub_f.size() >= static_cast<size_t>(kMinCs))
            q.third[j][static_cast<size_t>(th)].add(math::spearman(sub_f, sub_y));
        }
        for (size_t i = 0; i < n; ++i)
          if (hg[i] == kG20 || hg[i] == kG1)
            (hg[i] == kG20 ? q.top3 : q.bot3)[j][third_of(i)].add(hy[i] - market);
      }
      resid_into(X, rf, res);
      if (const double tot = dot(rf, rf); tot > 0.0)
        q.r2.add(1.0 - dot(res, res) / tot);
      q.rric.add(kept_ric(res, rf, ry));
      math::ranks(res, rres);
      if (approx_ranked(rf_raw, hy, ry, buy, market, w))
        q.orig.add(w, st::Ret::Excess);
      if (approx_ranked(rres, hy, ry, buy, market, w))
        q.rest.add(w, st::Ret::Excess);
    }
  });
  for (const Contrast &q : ta)
    ct.merge(q);
  // 两端持仓的格 + 段首事件 (开仓前后)
  for (int r = 0; r < n_stat; ++r) {
    const float mk = cv.rows[static_cast<size_t>(r)].market;
    for (const HeldCell &hc : cv.cells[static_cast<size_t>(r)]) {
      const int end = hc.g == kG20 ? 0 : hc.g == kG1 ? 1
                                                     : -1;
      if (end < 0)
        continue;
      cells[static_cast<size_t>(end)].push_back({hc.a, cv.u0 + r, hc.ret - mk, mark_of(price, hc.t, hc.a).m});
      const bool start = r == 0 || !std::ranges::any_of(cv.cells[static_cast<size_t>(r - 1)], [&](const HeldCell &x) { return x.a == hc.a && x.g == hc.g; }) || (cv.u0 + r) % seg == 0;
      if (!start)
        continue;
      EvRec rec{.d0 = (cv.u0 + r) / seg};
      rec.v.fill(NAN);
      for (size_t j = 0; j < pts.size(); ++j) {
        const int to = hc.t + pts[j].second, uto = cv.u0 + r + pts[j].second;
        if (to >= 0 && to < T && uto >= 0 && uto < total_T)
          rec.v[j] = static_cast<float>(pts[j].second < 0 ? cum_step(e, A, hc.a, to, hc.t) : cum_step(e, A, hc.a, hc.t, to));
      }
      evs[static_cast<size_t>(end)].push_back(rec);
    }
  }
  // 池内格的盘面标签 (抽样)
  const size_t want_b = std::max<size_t>(1, kBase * static_cast<size_t>(n_stat) / static_cast<size_t>(cv.w_rows()));
  std::uniform_int_distribution<int> pick_r(0, n_stat - 1), pick_a(0, A - 1);
  for (size_t got = 0, tries = 0; got < want_b && nb < kBase && tries < want_b * 20; ++tries) {
    const int r = pick_r(rng), t = cv.t_lo + r, a = pick_a(rng);
    const size_t k = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
    if (!opens(cv.u0 + r, env) || !cv.blk.y.gate[k] || !lb.m[k])
      continue;
    const uint32_t m = mark_of(price, t, a).m;
    ++got, ++nb;
    for (int j = 0; j < kTagCount; ++j)
      base_tags[static_cast<size_t>(j)] += m >> j & 1u;
  }
  // 例图: 两端逐票滞回出持仓段 (段首落在本块统计行, 窗口在块内) → 键 = ln(u) / 权重, 两端各留键大的
  struct Seg {
    int a, end, s, e;
    double key;
  };
  std::vector<std::vector<Seg>> seg_t(static_cast<size_t>(F.S.ex.threads()));
  F.S.ex.rows(A, [&](int a0, int a1, int tid) {
    for (int a = a0; a < a1; ++a)
      for (int e2 = 0; e2 < 2; ++e2)
        hb.segs(cv.rx, T, A, a, e2, [&](int s0, int e0, int peak) {
          const int n = e0 - s0 + 1, pad = HoldBook::pad(n);
          if (s0 < cv.t_lo || s0 >= cv.t_hi || peak < strong || n > hb.cap || s0 + 1 - pad < 0 || e0 + 2 + pad > T)
            return;
          const uint64_t id = salt ^ (static_cast<uint64_t>(cv.job.dm.rs.axis.global(static_cast<size_t>(a))) << 33) ^ (static_cast<uint64_t>(cv.u0 + s0 - cv.t_lo) << 1) ^ static_cast<uint64_t>(e2);
          seg_t[static_cast<size_t>(tid)].push_back({a, e2, s0, e0, std::log(unit_of(id)) / hb.weight(n)});
        });
  });
  const auto chart_of = [&](const Seg &g) {
    const int n = g.e - g.s + 1, pad = HoldBook::pad(n), u_s = cv.u0 + g.s - cv.t_lo;
    const Win w(g.a, g.s + 1 - pad, g.e + 2 + pad);
    const size_t col = static_cast<size_t>(g.a);
    Lines L;
    const std::vector<double> p = add_price(L, price, w, g.s);
    const std::vector<uint8_t> in = hb.states(cv.rx, T, A, g.a, g.end);
    L.add(w.marks([&](int t) { return t > 0 && in[static_cast<size_t>(t - 1)]; }, g.end == 0 ? '+' : '-'), "持仓");
    add_amount(L, price, w);
    L.add(text::bars_in(w.fold([&](int t) { return static_cast<double>(rank_of_r16(cv.rx[static_cast<size_t>(t) * static_cast<size_t>(A) + col])); }, 2), 0.0, 1.0), "因子分位 0 ~ 1");
    for (const size_t i : refs)
      if (cv.feature_pl[i])
        add_expr(L, "E" + std::to_string(i), *cv.feature_pl[i], w, A);
    const double r = p[static_cast<size_t>(g.e + 1 - w.t0)] / p[static_cast<size_t>(g.s - w.t0)] - 1.0;
    return Chart{.key = g.key,
                 .end = g.end,
                 .u = u_s,
                 .head = "`" + data::fund::asset_axis().code(cv.job.dm.rs.axis.global(col)) + "` 开 " + when_of(cv, env, u_s) + " → 平 " + when_of(cv, env, u_s + n) + " · " + std::to_string(n) + " 行 · 收益 " +
                         text::chg1(r) + " · 超额 " + bp(cum_step(e, A, g.a, g.s, g.e + 1)) + "bp",
                 .lines = L.done()};
  };
  std::vector<Seg> segs;
  for (const std::vector<Seg> &v : seg_t)
    segs.insert(segs.end(), v.begin(), v.end());
  std::ranges::sort(segs, std::ranges::greater{}, &Seg::key);
  for (const Seg &g : segs) {
    ++n_seg[static_cast<size_t>(g.end)];
    if (picks[static_cast<size_t>(g.end)].want(g.key))
      picks[static_cast<size_t>(g.end)].put(chart_of(g));
  }
}

void FactorScan::settle() {
  s.settle();
  const st::HoldStat &H = *ev.H;
  mono = H.mono, med = ev.H->roll.med, ric = H.ric.mean;
  ls = me.ls;
  groups.assign(H.group, H.group + st::kGroups);
  sg = !factor.cand && mono < 0.0 ? -1.0 : 1.0;
  for (size_t i = 0; i < ps.size(); ++i)
    if (by_tod[i].ok() && sg * (mono - by_tod[i].mono()) > 0.3)
      weak += (weak.empty() ? "" : "、") + part_short(ps[i]) + " " + text::f2(by_tod[i].mono());
  // 月份: 交易日不足 kMonthDays 的 (首尾残月) 不计, 全都不足则全计
  std::map<int, int> m_days;
  for (const base::Ymd d : ev.dates)
    ++m_days[static_cast<int>(d / 100)];
  for (const auto &[m, x] : by_month)
    if (m_days[m] >= kMonthDays)
      months.emplace_back(m, &x);
  if (months.empty())
    for (const auto &[m, x] : by_month)
      months.emplace_back(m, &x);
  // 尾部: 两端每行只数都与上一截相同的截不列
  tails = {0};
  for (int j = 1; j < kTails; ++j)
    if (const int p = tails.back(); std::lround(all.tail_held(0, j)) != std::lround(all.tail_held(0, p)) || std::lround(all.tail_held(1, j)) != std::lround(all.tail_held(1, p)))
      tails.push_back(j);
  t3 = tail_ls(tails.back()), t2 = tails.size() > 1 ? tail_ls(tails[tails.size() - 2]) : all.ls_of();
  for (size_t e = 0; e < ends.size(); ++e)
    ends[e] = end_stats(std::move(cells[e]), evs[e], seg, e == 0, pts.size());
  evs = {};
}

bool FactorScan::split(size_t j) const {
  const double lo = ct.third[j][0].mean(), hi = ct.third[j][2].mean(), big = std::max(std::fabs(lo), std::fabs(hi));
  return std::isfinite(lo) && std::isfinite(hi) && big >= kRicFloor && std::min(std::fabs(lo), std::fabs(hi)) * 2 < big;
}

} // namespace agent::view::detail
