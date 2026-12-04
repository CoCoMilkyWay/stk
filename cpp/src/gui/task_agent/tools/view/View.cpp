// view — 看表达式: 入口 (模式 / from · to 截取) + 流式扫描 Scan (分布 / 方差 / 记忆 / 平稳 / 结构 / 相关) + 特征模式的版式; 因子模式见 Factor.cpp
#include "gui/task_agent/tools/view/View.hpp"
#include "Chart.hpp"
#include "Scan.hpp"
#include "gui/task_agent/tools/Feed.hpp"

#include "features/Panel/Fund.hpp"
#include "math/stationary/ADF.hpp"
#include "math/stationary/KPSS.hpp"

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace view {

ResPtr view_factor(const Call &c, Bay &bay, const std::string &cut); // Factor.cpp

namespace {

std::string d2(double x) {
  if (!std::isfinite(x))
    return "—";
  return std::fabs(x) >= 1000.0 ? fmt("%.0f", x) : fmt("%.2f", x);
}
std::string pc0(double a, double b) { return b > 0 ? fmt("%.0f", 100.0 * a / b) : "0"; }

// 截面秩 (居中; 无效 = NaN)
void ranks(const factor::check::Plane *pl, const uint8_t *gate, size_t base, int A, std::vector<double> &out, RankScratch &rs, std::vector<double> &xs, std::vector<int> &ix) {
  out.assign(static_cast<size_t>(A), kNaN);
  xs.clear(), ix.clear();
  for (int a = 0; a < A; ++a)
    if (const size_t k = base + static_cast<size_t>(a); gate[k] && pl->m[k] && std::isfinite(pl->v[k]))
      xs.push_back(pl->v[k]), ix.push_back(a);
  if (xs.size() < static_cast<size_t>(kMinCs))
    return;
  rs.rank_into(xs, rs.tmp, true);
  for (size_t i = 0; i < ix.size(); ++i)
    out[static_cast<size_t>(ix[i])] = rs.tmp[i];
}
double pair_corr(const std::vector<double> &x, const std::vector<double> &y) {
  double sx = 0, sy = 0, sxy = 0, sxx = 0, syy = 0;
  size_t n = 0;
  for (size_t a = 0; a < x.size(); ++a)
    if (std::isfinite(x[a]) && std::isfinite(y[a]))
      sx += x[a], sy += y[a], sxy += x[a] * y[a], sxx += x[a] * x[a], syy += y[a] * y[a], ++n;
  if (n < static_cast<size_t>(kMinCs))
    return kNaN;
  const double m = static_cast<double>(n), cxy = sxy - sx * sy / m, vx = sxx - sx * sx / m, vy = syy - sy * sy / m;
  return vx > 0 && vy > 0 ? cxy / std::sqrt(vx * vy) : kNaN;
}
// 组均值解释的方差占比, 扣掉空白基准: 纯噪声按 G' 个非空组分也解释 (G' − 1) / (n − 1), 按 (R² − 基准) / (1 − 基准) 折算, 负的记 0
double explained(const std::vector<double> &x, const std::vector<int> &g, int G) {
  std::vector<double> s(static_cast<size_t>(G), 0.0), n(static_cast<size_t>(G), 0.0);
  double mu = 0.0;
  for (size_t i = 0; i < x.size(); ++i)
    s[static_cast<size_t>(g[i])] += x[i], n[static_cast<size_t>(g[i])] += 1.0, mu += x[i];
  mu /= static_cast<double>(x.size());
  double tot = 0.0, b = 0.0;
  for (const double v : x)
    tot += (v - mu) * (v - mu);
  int used = 0;
  for (int k = 0; k < G; ++k)
    if (n[static_cast<size_t>(k)] > 0)
      b += n[static_cast<size_t>(k)] * (s[static_cast<size_t>(k)] / n[static_cast<size_t>(k)] - mu) * (s[static_cast<size_t>(k)] / n[static_cast<size_t>(k)] - mu), ++used;
  const double base = static_cast<double>(used - 1) / static_cast<double>(x.size() - 1);
  return tot > 0 && base < 1.0 ? std::max(0.0, (b / tot - base) / (1.0 - base)) : kNaN;
}

} // namespace

void Acc::merge(const Acc &o) {
  in += o.in, inv += o.inv, nan += o.nan, ninf += o.ninf, pinf += o.pinf, n += o.n, zero += o.zero, cage_n += o.cage_n, cage_miss += o.cage_miss;
  sum += o.sum, sq += o.sq, lo = std::min(lo, o.lo), hi = std::max(hi, o.hi), ints = ints && o.ints;
  smp.insert(smp.end(), o.smp.begin(), o.smp.end());
}
double Acc::sd() const {
  if (n < 2)
    return kNaN;
  const double m = mean();
  return std::sqrt(std::max(0.0, (sq - static_cast<double>(n) * m * m) / static_cast<double>(n - 1)));
}

Scan::Scan(const ViewEnv &e, bool f, const std::vector<std::string> &raws) : env(e), factor(f) {
  const Engine::FeatureTable &ft = *env.fsc.ft;
  resolve_feats(raws, env, feats);
  for (size_t i = factor ? 1 : 0; i < feats.size(); ++i)
    if (FeatSpec &x = feats[i]; x.err.empty())
      if (const int r = x.e.root().op; r >= 0 && (fx::cs_root(r) || r == fx::kTsRoot))
        x.err = "exprs 里不收根式 / 候选名 (因子放 factor; 想对照另一个候选, 放它的根的输入)";
  std::vector<Term> leaves, es;
  int k = 0;
  for (size_t i = 0; i < feats.size(); ++i) {
    const FeatSpec &x = feats[i];
    Term e{.tag = factor && i == 0 ? std::string("根的输入") : "E" + std::to_string(++k), .raw = x.raw, .feat = static_cast<int>(i), .err = x.err};
    if (x.err.empty())
      for (const fx::Node &n : x.e.nodes) {
        if (n.op >= 0 || n.target)
          continue;
        const auto it = std::ranges::find(leaves, n.feat, &Term::raw);
        Term &l = it != leaves.end() ? *it : leaves.emplace_back(Term{.raw = n.feat, .leaf = true, .id = ft.x.index.at(n.feat)});
        if (l.used.find(e.tag) == std::string::npos)
          l.used += (l.used.empty() ? "" : " / ") + e.tag;
      }
    es.push_back(std::move(e));
  }
  for (size_t i = 0; i < leaves.size(); ++i)
    leaves[i].tag = "L" + std::to_string(i + 1);
  items = std::move(leaves);
  items.insert(items.end(), std::make_move_iterator(es.begin()), std::make_move_iterator(es.end()));
}

void Scan::settle() {
  for (Term &it : items)
    if (!it.leaf && it.err.empty())
      it.err = feats[static_cast<size_t>(it.feat)].err;
}

std::vector<size_t> Scan::exprs() const {
  std::vector<size_t> v;
  for (size_t i = 0; i < items.size(); ++i)
    if (!items[i].leaf)
      v.push_back(i);
  return v;
}

std::vector<Item> Scan::expr_items() const {
  std::vector<Item> v;
  for (const Term &it : items)
    if (!it.leaf && !(factor && it.feat == 0))
      v.emplace_back(it.tag + " `" + it.raw + "`" + (it.err.empty() ? "" : " (没算成: " + it.err + ")"));
  return v;
}

std::vector<ViewRes::Dist> Scan::dists() const {
  std::vector<ViewRes::Dist> v;
  for (const Term &it : items)
    if (!it.leaf && it.err.empty()) {
      ViewRes::Dist d{it.tag, {}, it.acc.lo, it.acc.hi};
      std::vector<double> sorted = it.acc.smp;
      std::sort(sorted.begin(), sorted.end());
      d.hist = hist_of(sorted, d.lo, d.hi);
      v.push_back(std::move(d));
    }
  return v;
}

bool Scan::has_daily_leaf() const {
  const Engine::FeatureTable &ft = *env.fsc.ft;
  return ft.seg > 1 && std::ranges::any_of(items, [&](const Term &it) { return it.leaf && ft.x.leaves[it.id].level == L_1day; });
}

void Scan::chunk(const ChunkView &cv, Engine::FactorFlow &F) {
  const int A = cv.blk.s.A, n_stat = cv.t_hi - cv.t_lo, seg = cv.blk.s.g.S, nt = F.S.ex.threads();
  const uint8_t *gate = cv.blk.y.gate;
  w_rows = cv.w_rows();
  const Px px(cv.blk, cv.bm, bit(Close) | bit(LimUp) | bit(LimDn) | bit(Ind) | bit(Shares), env.ctx->open);
  for (int r = 0; r < n_stat; ++r)
    for (int a = 0; a < A; ++a)
      gate_cells += gate[static_cast<size_t>(cv.t_lo + r) * static_cast<size_t>(A) + static_cast<size_t>(a)];
  const size_t stride = std::max<size_t>(1, static_cast<size_t>(cv.w_rows()) * static_cast<size_t>(A) / kSample);
  std::vector<const factor::check::Plane *> pls(items.size(), nullptr);
  for (size_t i = 0; i < items.size(); ++i) {
    Term &it = items[i];
    if (it.leaf)
      pls[i] = cv.blk.x.find(it.id);
    else if (it.err.empty())
      pls[i] = cv.feat_pl[static_cast<size_t>(it.feat)];
    if (!it.leaf && !pls[i] && it.err.empty())
      it.err = "没算成";
  }
  // 1) 分布账目 (按统计行全核并行)
  for (size_t i = 0; i < items.size(); ++i) {
    const factor::check::Plane *pl = pls[i];
    if (!pl)
      continue;
    std::vector<Acc> ta(static_cast<size_t>(nt));
    const bool leaf = items[i].leaf;
    F.S.ex.rows(n_stat, [&](int r0, int r1, int tid) {
      Acc &q = ta[static_cast<size_t>(tid)];
      for (int r = r0; r < r1; ++r) {
        const int t = cv.t_lo + r;
        const size_t base = static_cast<size_t>(t) * static_cast<size_t>(A), gu = static_cast<size_t>(cv.u0 + r) * static_cast<size_t>(A);
        for (int a = 0; a < A; ++a) {
          const size_t k = base + static_cast<size_t>(a);
          if (!gate[k])
            continue;
          ++q.in;
          if (!pl->m[k]) {
            ++q.inv;
            continue;
          }
          const double v = pl->v[k];
          if (std::isnan(v)) {
            ++q.nan;
            continue;
          }
          if (std::isinf(v)) {
            ++(v > 0 ? q.pinf : q.ninf);
            continue;
          }
          ++q.n, q.zero += v == 0.0, q.sum += v, q.sq += v * v, q.lo = std::min(q.lo, v), q.hi = std::max(q.hi, v);
          q.ints = q.ints && v == std::round(v);
          if ((gu + static_cast<size_t>(a)) % stride == 0)
            q.smp.push_back(v);
          if (leaf)
            if (const double up = px(LimUp, t, a), dn = px(LimDn, t, a); std::isfinite(up) && std::isfinite(dn) && up > 0 && dn > 0)
              ++q.cage_n, q.cage_miss += v < dn * 0.995 || v > up * 1.005;
        }
      }
    });
    for (const Acc &q : ta)
      items[i].acc.merge(q);
  }
  // 2) 表达式: 方差分解 (+ 结构: 记忆 / 平稳 / 截面中位数)
  std::vector<int> lags;
  for (int L = 1; L <= kLags; ++L)
    lags.push_back(L);
  lags.push_back(seg);
  const int g_days = stat_days(seg), days_stat = n_stat / seg, astep = std::max(1, A / 50);
  for (const size_t i : exprs()) {
    Term &it = items[i];
    const factor::check::Plane *pl = pls[i];
    if (!pl)
      continue;
    if (!it.bounded && it.acc.smp.size() >= 20) {
      std::vector<double> tmp = it.acc.smp;
      std::sort(tmp.begin(), tmp.end());
      it.lo_c = quant(tmp, 0.01), it.hi_c = quant(tmp, 0.99), it.bounded = true;
    }
    if (it.sa.empty()) {
      it.sa.assign(static_cast<size_t>(A), 0.0), it.na.assign(static_cast<size_t>(A), 0);
      if (!factor)
        it.lag.assign(lags.size(), std::vector<Term::Lag>(static_cast<size_t>(A)));
      it.med.assign(static_cast<size_t>(cv.w_rows()), kNaN);
    }
    const auto ok = [&](size_t k) { return gate[k] && pl->m[k] && std::isfinite(pl->v[k]); };
    const auto cl = [&](size_t k) { return std::clamp(static_cast<double>(pl->v[k]), it.lo_c, it.hi_c); };
    std::vector<double> t_sx(static_cast<size_t>(nt), 0.0), t_sxx(static_cast<size_t>(nt), 0.0), t_dsq(static_cast<size_t>(nt), 0.0);
    std::vector<size_t> t_n(static_cast<size_t>(nt), 0), t_st(static_cast<size_t>(nt), 0), t_ok(static_cast<size_t>(nt), 0);
    F.S.ex.rows(A, [&](int a0, int a1, int tid) {
      const size_t ut = static_cast<size_t>(tid);
      math::stationary::ADFWorkspace aw;
      math::stationary::KPSSWorkspace kw;
      std::vector<float> ys;
      for (int a = a0; a < a1; ++a) {
        const size_t ua = static_cast<size_t>(a);
        for (int d = 0; d < days_stat; ++d) {
          double ds = 0.0;
          int dn = 0;
          for (int r = 0; r < seg; ++r) {
            const int t = cv.t_lo + d * seg + r, u = cv.u0 + d * seg + r;
            const size_t k = static_cast<size_t>(t) * static_cast<size_t>(A) + ua;
            if (!ok(k))
              continue;
            const double x = cl(k);
            it.sa[ua] += x, ++it.na[ua], ds += x, ++dn;
            t_sx[ut] += x, t_sxx[ut] += x * x, ++t_n[ut];
            if (factor)
              continue;
            for (size_t li = 0; li < lags.size(); ++li) {
              const int L = lags[li];
              if (u < L || t < L)
                continue;
              const size_t k0 = static_cast<size_t>(t - L) * static_cast<size_t>(A) + ua;
              if (!ok(k0))
                continue;
              const double y = cl(k0);
              Term::Lag &g = it.lag[li][ua];
              g.xy += x * y, g.x += x, g.y += y, g.xx += x * x, g.yy += y * y, ++g.n;
            }
          }
          if (dn > 0)
            t_dsq[ut] += ds * ds / dn;
        }
        if (factor || a % astep != 0)
          continue;
        for (int d = 0; d + g_days <= days_stat; d += g_days) {
          ys.clear();
          for (int t = cv.t_lo + d * seg; t < cv.t_lo + (d + g_days) * seg; ++t)
            if (const size_t k = static_cast<size_t>(t) * static_cast<size_t>(A) + ua; ok(k))
              ys.push_back(pl->v[k]);
          if (ys.size() < static_cast<size_t>(kStatRows))
            continue;
          const auto ad = math::stationary::adf_test(ys, 4, aw);
          const auto kp = math::stationary::kpss_test(ys, -1, kw);
          if (ad.valid && kp.valid)
            ++t_st[ut], t_ok[ut] += ad.pvalue < 0.05f && kp.pvalue > 0.05f;
        }
      }
    });
    for (size_t q = 0; q < static_cast<size_t>(nt); ++q)
      it.sx += t_sx[q], it.sxx += t_sxx[q], it.day_sq += t_dsq[q], it.nv += t_n[q], it.st_n += t_st[q], it.st_ok += t_ok[q];
    if (factor)
      continue;
    F.S.ex.rows(n_stat, [&](int r0, int r1, int) {
      std::vector<double> cs;
      for (int r = r0; r < r1; ++r) {
        const size_t base = static_cast<size_t>(cv.t_lo + r) * static_cast<size_t>(A);
        cs.clear();
        for (int a = 0; a < A; ++a)
          if (ok(base + static_cast<size_t>(a)))
            cs.push_back(pl->v[base + static_cast<size_t>(a)]);
        if (cs.size() >= 5) {
          const auto mid = cs.begin() + static_cast<std::ptrdiff_t>(cs.size() / 2);
          std::nth_element(cs.begin(), mid, cs.end());
          it.med[static_cast<size_t>(cv.u0 + r - cv.w0)] = *mid;
        }
      }
    });
  }
  if (factor)
    return;
  // 3) 结构 · 资产 (抽样行)
  const int rstep = row_step(std::max(1, cv.w_rows() / kAssetRows), seg);
  RankScratch rs;
  for (int r = 0; r < n_stat; ++r) {
    const int u = cv.u0 + r, t = cv.t_lo + r;
    if ((u - cv.w0) % rstep != 0)
      continue;
    const size_t base = static_cast<size_t>(t) * static_cast<size_t>(A);
    const int month = cv.dates[static_cast<size_t>(u / seg)] / 100;
    for (const size_t i : exprs()) {
      Term &it = items[i];
      const factor::check::Plane *pl = pls[i];
      if (!pl)
        continue;
      std::vector<double> xs, mc;
      std::vector<int> ind, ia;
      for (int a = 0; a < A; ++a)
        if (const size_t k = base + static_cast<size_t>(a); gate[k] && pl->m[k] && std::isfinite(pl->v[k]))
          xs.push_back(pl->v[k]), ind.push_back(std::max(0, static_cast<int>(std::lround(px(Ind, t, a))))), mc.push_back(px(Close, t, a) * px(Shares, t, a)), ia.push_back(a);
      const size_t n = xs.size();
      if (n < static_cast<size_t>(3 * kMinCs))
        continue;
      std::vector<int> ig(n);
      for (size_t q = 0; q < n; ++q)
        ig[q] = std::clamp(ind[q], 0, static_cast<int>(fund::SW2021_L1_COUNT) - 1);
      if (const double e = explained(xs, ig, static_cast<int>(fund::SW2021_L1_COUNT)); std::isfinite(e))
        it.ind += e, ++it.ind_n;
      std::vector<double> mcv;
      std::vector<double> mx;
      for (size_t q = 0; q < n; ++q)
        if (std::isfinite(mc[q]))
          mcv.push_back(mc[q]), mx.push_back(xs[q]);
      if (mcv.size() >= static_cast<size_t>(3 * kMinCs)) {
        rs.rank_into(mcv, rs.a);
        std::vector<int> g(mcv.size());
        for (size_t q = 0; q < mcv.size(); ++q)
          g[q] = std::min(4, static_cast<int>(rs.a[q] * 5.0 / static_cast<double>(mcv.size())));
        if (const double e = explained(mx, g, 5); std::isfinite(e))
          it.mcap += e, ++it.mcap_n;
      }
      // 两端常驻: 本行两端 5% 与 kResident 日前同一行两端 5% 的重合
      if (const int t0 = t - kResident * seg; t0 >= 0) {
        const size_t b0 = static_cast<size_t>(t0) * static_cast<size_t>(A);
        std::vector<double> now(static_cast<size_t>(A), kNaN), was(static_cast<size_t>(A), kNaN);
        std::vector<double> tmp, ws;
        std::vector<int> wi;
        ranks(pl, gate, base, A, now, rs, tmp, wi);
        ranks(pl, gate, b0, A, was, rs, ws, wi);
        size_t ends = 0, kept = 0;
        const auto end_of = [](double rk, size_t m) { const double q = rk / static_cast<double>(m - 1) + 0.5; return q >= 0.95 ? 1 : q <= 0.05 ? -1 : 0; };
        const size_t m_now = static_cast<size_t>(std::ranges::count_if(now, [](double x) { return std::isfinite(x); }));
        const size_t m_was = static_cast<size_t>(std::ranges::count_if(was, [](double x) { return std::isfinite(x); }));
        if (m_now > 20 && m_was > 20)
          for (int a = 0; a < A; ++a)
            if (std::isfinite(was[static_cast<size_t>(a)]))
              if (const int e = end_of(was[static_cast<size_t>(a)], m_was); e != 0) {
                ++ends;
                kept += std::isfinite(now[static_cast<size_t>(a)]) && end_of(now[static_cast<size_t>(a)], m_now) == e;
              }
        if (ends)
          it.res_hit += static_cast<double>(kept) / static_cast<double>(ends), ++it.res_n;
      }
      // 最偏行业: 行业截面中位数 − 全体中位数
      std::vector<double> all = xs;
      const double med_all = median_of(all);
      std::map<int, std::vector<double>> by;
      for (size_t q = 0; q < n; ++q)
        if (ind[q] > 0)
          by[ind[q]].push_back(xs[q]);
      for (auto &[g, v] : by) {
        Term::Bias &b = it.bias[g];
        const double d = median_of(v) - med_all;
        b.diff += d, b.cnt += static_cast<double>(v.size()), ++b.rows, b.month[month] += d;
      }
    }
  }
  // 4) 相关 (抽样锚行, ±kLags 行)
  const std::vector<size_t> ex = exprs();
  const size_t E = ex.size();
  if (E < 2)
    return;
  const size_t P = E * (E - 1) / 2, W = static_cast<size_t>(kLags + 1);
  if (corr.empty())
    corr.assign(P * 2 * W, 0.0), corr_n.assign(P * 2 * W, 0);
  const int cstep = row_step(std::max(1, cv.w_rows() / kAnchors), seg);
  std::vector<int> anchors;
  for (int r = 0; r < n_stat; ++r)
    if ((cv.u0 + r - cv.w0) % cstep == 0 && cv.t_lo + r >= kLags)
      anchors.push_back(cv.t_lo + r);
  std::vector<std::vector<double>> tc(static_cast<size_t>(nt), std::vector<double>(P * 2 * W, 0.0));
  std::vector<std::vector<size_t>> tn(static_cast<size_t>(nt), std::vector<size_t>(P * 2 * W, 0));
  F.S.ex.rows(static_cast<int>(anchors.size()), [&](int i0, int i1, int tid) {
    RankScratch q;
    std::vector<double> xs;
    std::vector<int> ix;
    std::vector<std::vector<std::vector<double>>> rk(E, std::vector<std::vector<double>>(W));
    for (int i = i0; i < i1; ++i) {
      const int t = anchors[static_cast<size_t>(i)];
      for (size_t e = 0; e < E; ++e) {
        const factor::check::Plane *pl = pls[ex[e]];
        for (size_t L = 0; L < W; ++L)
          if (pl)
            ranks(pl, gate, static_cast<size_t>(t - static_cast<int>(L)) * static_cast<size_t>(A), A, rk[e][L], q, xs, ix);
          else
            rk[e][L].assign(static_cast<size_t>(A), kNaN);
      }
      size_t p = 0;
      for (size_t a = 0; a < E; ++a)
        for (size_t b = a + 1; b < E; ++b, ++p)
          for (size_t L = 0; L < W; ++L) {
            const double x0 = pair_corr(rk[b][0], rk[a][L]), x1 = pair_corr(rk[a][0], rk[b][L]); // 行 = 后者 b (b 落后 a L 行) / 行 = a
            const size_t k0 = (p * 2) * W + L, k1 = (p * 2 + 1) * W + L;
            if (std::isfinite(x0))
              tc[static_cast<size_t>(tid)][k0] += x0, ++tn[static_cast<size_t>(tid)][k0];
            if (std::isfinite(x1))
              tc[static_cast<size_t>(tid)][k1] += x1, ++tn[static_cast<size_t>(tid)][k1];
          }
    }
  });
  for (size_t q = 0; q < static_cast<size_t>(nt); ++q)
    for (size_t k = 0; k < corr.size(); ++k)
      corr[k] += tc[q][k], corr_n[k] += tn[q][k];
}

void tensor_part(Page &pg, const std::vector<misc::Ymd> &dates, const Engine::Job &job, const Scan &s, const std::string &cut) {
  const ViewEnv &env = s.env;
  const int seg = env.fsc.ft->seg;
  pg.tensor("评估张量", {{"日", static_cast<double>(dates.size()),
                          misc::dash(dates.front()) + " ~ " + misc::dash(dates.back()) + "; " +
                              (cut.empty() ? std::string("评估期全段") : cut + " 截取, 全段 " + text::thou(static_cast<double>(env.ctx->days.size())) + " 日, 只与同段比")},
                         {"行", static_cast<double>(seg), RowsOf(env.ctx->level, seg, env.ctx->open) + (s.has_daily_leaf() ? "; 日层叶按可见时点投到每行" : "")},
                         {"只", static_cast<double>(job.dm.rs.axis.size()), "进过池的资产; 每行在池 ≈ " + text::thou(static_cast<double>(s.gate_cells) / std::max(1, s.w_rows))}});
}

std::string cat2_of(const Term &it, const Engine::FeatureTable &ft) {
  const Acc &a = it.acc;
  bool cs = false;
  if (it.leaf) {
    const Engine::FeatCol &c = ft.x.leaves[it.id];
    const FeatureMetadata &m = ft.feature->meta(c.tier).features[c.level][c.col];
    if (std::string_view(m.cat_l2) != "AUTO")
      return m.cat_l2;
    cs = m.data_type == FeatureDataType::CS;
  }
  if (a.n == 0)
    return "— (无有效值)";
  if (a.cage_n > 0 && a.cage_miss == 0)
    return "price";
  const double mx = std::max(std::fabs(a.lo), std::fabs(a.hi));
  if (a.ints && mx < 1024.0) {
    std::vector<double> u = a.smp;
    std::sort(u.begin(), u.end());
    u.erase(std::unique(u.begin(), u.end()), u.end());
    return u.size() <= 20 ? "flag (只有 " + std::to_string(u.size()) + " 种取值)" : std::string("flag");
  }
  if (cs && a.lo >= 0.0 && a.hi <= 1.0)
    return "rank";
  if (mx <= 100.0)
    return a.lo >= 0.0 ? "ratio_pos" : a.hi <= 0.0 ? "ratio_neg"
                                                   : "ratio";
  return "raw";
}

std::string stats6(const Acc &a) {
  if (!a.n)
    return "—";
  std::vector<double> v = a.smp;
  const double m = a.mean(), s = a.sd();
  return d2(a.lo) + "," + d2(m - s) + "," + d2(m) + "," + d2(median_of(v)) + "," + d2(m + s) + "," + d2(a.hi);
}

std::string bad5(const Acc &a) {
  const double in = static_cast<double>(a.in);
  return pc0(static_cast<double>(a.inv), in) + "," + pc0(static_cast<double>(a.nan), in) + "," + pc0(static_cast<double>(a.zero), static_cast<double>(a.n)) + "," +
         pc0(static_cast<double>(a.ninf), in) + "," + pc0(static_cast<double>(a.pinf), in) + "%";
}

std::string pdf(const Acc &a, bool centered) {
  if (!a.n || a.smp.empty())
    return "—";
  const int B = centered ? kPdfBins + 1 : kPdfBins;
  const double R = std::max(std::fabs(a.lo), std::fabs(a.hi)), lo = centered ? -R : a.lo, hi = centered ? R : a.hi;
  std::vector<double> h(static_cast<size_t>(B), 0.0);
  for (const double x : a.smp)
    h[static_cast<size_t>(hi > lo ? std::clamp(static_cast<int>((x - lo) / (hi - lo) * B), 0, B - 1) : B / 2)] += 1.0;
  const double mx = *std::max_element(h.begin(), h.end());
  std::string s;
  for (const double c : h)
    s += text::kBar[mx > 0 ? std::clamp(static_cast<int>(c / mx * 7.999), 0, 7) : 0];
  return centered ? s + " [±" + d2(R) + "]" : s;
}

namespace {
struct VarParts {
  double asset = kNaN, day = kNaN, intra = kNaN;
};
VarParts var_of(const Term &it) {
  VarParts o;
  if (!it.nv)
    return o;
  const double mu = it.sx / static_cast<double>(it.nv), tot = it.sxx - static_cast<double>(it.nv) * mu * mu;
  if (!(tot > 0))
    return o;
  double ssa = 0.0, asq = 0.0;
  for (size_t a = 0; a < it.sa.size(); ++a)
    if (it.na[a]) {
      const double ma = it.sa[a] / static_cast<double>(it.na[a]);
      ssa += static_cast<double>(it.na[a]) * (ma - mu) * (ma - mu), asq += it.sa[a] * ma;
    }
  const double ssd = std::max(0.0, it.day_sq - asq);
  o.asset = ssa / tot, o.day = ssd / tot, o.intra = std::max(0.0, tot - ssa - ssd) / tot;
  return o;
}
} // namespace

std::string var3(const Term &it, int seg) {
  const VarParts v = var_of(it);
  if (!std::isfinite(v.asset))
    return "—";
  return fmt("%.0f", v.asset * 100) + "," + fmt("%.0f", v.day * 100) + (seg > 1 ? "," + fmt("%.0f", v.intra * 100) : std::string()) + "%";
}

void dist_parts(Page &pg, const Scan &s) {
  const Engine::FeatureTable &ft = *s.env.fsc.ft;
  const bool factor = s.factor;
  pg.h3("分布").h4("叶").bullets({How({factor ? "根的输入与 exprs 用到的全部特征叶" : "表达式里用到的全部特征叶", "统计在因子层的行上算 (与表达式表同口径)"}),
                                  Read({"Cat2 不同的叶不能直接加减", "dist 双峰 = 混了两类状态"})});
  Tab lt{{"", "叶", "用在", "中文名", "英文名", "TS / CS", "Cat1", "Cat2", "invld,nan,zero,-inf,+inf", "min,-1std,mean,median,+1std,max", "dist(pdf)", "公式"}, {}};
  for (const Term &it : s.items) {
    if (!it.leaf)
      continue;
    const Engine::FeatCol &c = ft.x.leaves[it.id];
    const FeatureMetadata &m = ft.feature->meta(c.tier).features[c.level][c.col];
    const std::string_view c1 = m.cat_l1;
    lt.rows.push_back({it.tag, "`" + it.raw + "`", it.used, m.name_cn, m.name_en, m.data_type == FeatureDataType::CS ? "CS" : "TS", std::string(c1.substr(c1.rfind('/') + 1)), cat2_of(it, ft),
                       bad5(it.acc), stats6(it.acc), pdf(it.acc, false), "$" + std::string(m.formula) + "$"});
  }
  if (lt.rows.empty())
    pg.bullets({"没有算成的表达式, 没有叶可列"});
  else
    pg.table(std::move(lt));
  std::vector<Item> h1{factor ? "根的输入与 exprs 的原值, 每个表达式一行" : "表达式的原值, 每个表达式一行", "格 = 一只票的一行"};
  if (factor)
    h1.emplace_back("根的输入的 dist 以 0 居中画 (横轴 [−R, +R], R = max |x| 写在格后, 11 格, 中格含 0); exprs 照原值 min → max");
  std::vector<Item> r1{"±1std ≪ min / max = 厚尾", "mean ≠ median = 偏态", "方差来自 = 资产间 / 日间 / 日内的嵌套分解 (和 100): 资产间高 = 选股 / 风格, 日内高 = 快变量"};
  if (factor)
    r1.emplace_back("根只排序, 根的输入平移 / 缩放不改分组; 一格独高 = 大片同值并列, 分不出 20 组; 根的输入是 \"信号 × 条件权\" 时峰不在中格 = 信号没以 0 居中");
  pg.h4("表达式").bullets({How(std::move(h1)), Read(std::move(r1))});
  const int seg = ft.seg;
  Tab et{{"表达式", "invld,nan,zero,-inf,+inf", "min,-1std,mean,median,+1std,max", "dist(pdf)", seg > 1 ? "方差来自 资产间,日间,日内" : "方差来自 资产间,日间"}, {}};
  for (const Term &it : s.items) {
    if (it.leaf)
      continue;
    if (!it.err.empty())
      et.rows.push_back({it.tag, "— (没算成, 原因见表达式)", "—", "—", "—"});
    else
      et.rows.push_back({it.tag, bad5(it.acc), stats6(it.acc), pdf(it.acc, factor && it.feat == 0), var3(it, seg)});
  }
  pg.table(std::move(et)).plot(2);
}

namespace {

std::string row_time(int rows, int seg, int open) {
  if (seg == 1)
    return std::to_string(rows) + " 日";
  const double m = 240.0 / (seg - open) * rows;
  if (m >= 240.0)
    return fmt("%.1f 日", static_cast<double>(rows) / seg);
  if (m >= 120.0)
    return fmt("%.1f 小时", m / 60.0);
  return fmt("%.0f 分钟", m);
}

double acf_of(const Term &it, size_t li) {
  double xy = 0, xx = 0, yy = 0;
  for (size_t a = 0; a < it.sa.size(); ++a) {
    const Term::Lag &g = it.lag[li][a];
    if (!it.na[a] || !g.n)
      continue;
    const double ma = it.sa[a] / static_cast<double>(it.na[a]), n = static_cast<double>(g.n);
    xy += g.xy - ma * (g.x + g.y) + n * ma * ma, xx += g.xx - 2 * ma * g.x + n * ma * ma, yy += g.yy - 2 * ma * g.y + n * ma * ma;
  }
  return xx > 0 && yy > 0 ? xy / std::sqrt(xx * yy) : kNaN;
}

// 各切片的中位数
std::vector<double> slice_meds(const std::vector<std::vector<double>> &sl) {
  std::vector<double> v;
  for (std::vector<double> x : sl)
    v.push_back(median_of(std::move(x)));
  return v;
}
// 中位数火花线 + [最低, 最高]
std::string slice_spark(const std::vector<double> &v) {
  const auto [lo, hi] = text::range(v);
  return lo <= hi ? text::bars(v) + " [" + fmt("%.2f", lo) + "," + fmt("%.2f", hi) + "]" : "—";
}

// 日内恒值 (日层恒是)
bool flat_of(const Term &it, int seg) { return seg == 1 || var_of(it).intra < kIntraNone; }

void structure_parts(Page &pg, const Scan &s, const std::vector<misc::Ymd> &dates, ViewRes &R) {
  const ViewEnv &env = s.env;
  const int seg = env.fsc.ft->seg, D = static_cast<int>(dates.size());
  const std::vector<size_t> ex = s.exprs();
  assert(R.keys.size() == ex.size() && "折叠行与表达式一一对应");
  // 时间
  const std::string m0 = misc::dash_ym(dates.front() / 100), m1 = misc::dash_ym(dates.back() / 100);
  pg.h3("结构").h4("时间").bullets({How({"每格 = 各切片截面中位数的火花线 [最低, 最高]", "日内刻度按行末时刻"}), Read({"按月有台阶 = 换了行情", "日内摆幅大 = 共同日内形状"})});
  Tab tt{{"表达式", "按月 (" + m0 + " → " + m1 + ")", "按星期 (周一 → 周五)", "按日内 (竞价行 → 收盘行)"}, {}};
  for (size_t k = 0; k < ex.size(); ++k) {
    const Term &it = s.items[ex[k]];
    if (!it.err.empty() || it.med.empty()) {
      tt.rows.push_back({it.tag, "—", "—", "—"});
      continue;
    }
    std::map<int, std::vector<double>> bm;
    std::vector<std::vector<double>> bw(5), bk(static_cast<size_t>(seg));
    for (int u = 0; u < D * seg && u < static_cast<int>(it.med.size()); ++u) {
      const double x = it.med[static_cast<size_t>(u)];
      if (!std::isfinite(x))
        continue;
      const misc::Ymd d = dates[static_cast<size_t>(u / seg)];
      bm[d / 100].push_back(x);
      if (const int w = misc::weekday_of(d); w < 5)
        bw[static_cast<size_t>(w)].push_back(x);
      bk[static_cast<size_t>(u % seg)].push_back(x);
    }
    std::vector<std::vector<double>> ms;
    for (auto &[m, v] : bm)
      ms.push_back(std::move(v));
    const bool flat = flat_of(it, seg);
    const std::vector<double> km = slice_meds(bk);
    tt.rows.push_back({it.tag, slice_spark(slice_meds(ms)), slice_spark(slice_meds(bw)), flat ? "— (日频)" : slice_spark(km)});
    if (seg > 1) {
      const auto [lo, hi] = text::range(km);
      R.keys[k] += flat ? std::string(" · 日内恒值") : lo <= hi ? " · 日内中位数摆幅 (" + fmt("%.2f", lo) + " ~ " + fmt("%.2f", hi) + ")"
                                                                : std::string();
    }
  }
  pg.table(std::move(tt));
  // 资产
  pg.h4("资产").bullets({How({"排序是不是被固定的一类 / 一批票解释掉", "随机离群看分布 · 表达式",
                              Sub("行业 / 市值解释度", {"每行组均值解释的截面方差占比 (申万一级 / 当行五分组), 对行取均值",
                                                        "已扣空白基准: 纯噪声按 G 组分也解释 (G − 1) / (只数 − 1), 折成 (占比 − 基准) / (1 − 基准), 0 = 不比噪声多"}),
                              Sub("两端常驻", {"两端 5% 的票 " + std::to_string(kResident) + " 日 (同一行) 后仍在同端的比例"}),
                              Sub("最偏行业", {"截面中位数 − 全体中位数, σ (该式全局标准差) 为单位", "|差| ≥ 0.25σ、≥ 30 只、≥ 80% 月同号才写, 每侧 ≤ 2, 否则 —"})}),
                         Read({"解释度高 = 行业 / 市值的影子", "常驻高 = 总是同一批票"})});
  Tab at{{"表达式", "行业解释度", "市值解释度", "两端常驻", "最偏行业"}, {}};
  for (const size_t i : ex) {
    const Term &it = s.items[i];
    const double sd = it.acc.sd();
    struct B {
      int g;
      double z;
    };
    std::vector<B> bs;
    for (const auto &[g, b] : it.bias) {
      if (!b.rows || !(sd > 0))
        continue;
      const double z = b.diff / static_cast<double>(b.rows) / sd, avg_n = b.cnt / static_cast<double>(b.rows);
      size_t same = 0;
      for (const auto &[m, d] : b.month)
        same += (d > 0) == (z > 0);
      if (std::fabs(z) >= 0.25 && avg_n >= 30 && static_cast<double>(same) >= 0.8 * static_cast<double>(b.month.size()))
        bs.push_back({g, z});
    }
    std::sort(bs.begin(), bs.end(), [](const B &a, const B &b) { return a.z > b.z; });
    std::string bias;
    for (size_t k = 0, up = 0; k < bs.size(); ++k)
      if (bs[k].z > 0 && up++ < 2)
        bias += (bias.empty() ? "" : " / ") + std::string(fund::SW2021_L1_NAMES[static_cast<size_t>(bs[k].g)]) + " " + fmt("%+.2f", bs[k].z) + "σ";
    for (size_t k = bs.size(), dn = 0; k-- > 0;)
      if (bs[k].z < 0 && dn++ < 2)
        bias += (bias.empty() ? "" : " / ") + std::string(fund::SW2021_L1_NAMES[static_cast<size_t>(bs[k].g)]) + " " + fmt("%+.2f", bs[k].z) + "σ";
    at.rows.push_back({it.tag, it.ind_n ? text::pct(it.ind / static_cast<double>(it.ind_n)) : "—", it.mcap_n ? text::pct(it.mcap / static_cast<double>(it.mcap_n)) : "—",
                       it.res_n ? text::pct(it.res_hit / static_cast<double>(it.res_n)) : "—", bias.empty() ? "—" : bias});
  }
  pg.table(std::move(at));
  // 记忆
  const std::string near = seg > 1 ? "隔 " + row_time(1, seg, env.ctx->open) : "隔 1 日", far = seg > 1 ? "隔 1 日" : "隔 5 日";
  const int g_days = stat_days(seg);
  pg.h4("记忆").bullets({How({"信号能记多久, 对照持有期 " + HoldRows(env.ctx->hold, seg) + " 看要不要平滑", "去资产均值后算",
                              Sub("半衰期", {"ACF 首次跌破 0.5 的滞后 (扫到 " + std::to_string(kLags) + " 行)"}),
                              Sub("ACF " + near + " / " + far, {"0 (无记忆) ~ 1 (不变)"}),
                              Sub("平稳段占比", {"逐 (资产, " + (g_days == 1 ? std::string("日") : std::to_string(g_days) + " 日") + ") 一段, ADF 拒单位根且 KPSS 不拒平稳的段占比"})}),
                         Read({"半衰期 ≪ 持有期 = 要平滑, ≫ 持有期 = 换手低", "ACF " + far + " 高 = " + (seg > 1 ? "隔夜还记得" : "跨周还记得"), "平稳段占比低 = 有趋势, 时序根 / TsZ 慎用"})});
  Tab mt{{"表达式", "半衰期", "ACF " + near + (seg > 1 ? " (1 行)" : ""), "ACF " + far, "平稳段占比"}, {}};
  for (size_t k = 0; k < ex.size(); ++k) {
    const Term &it = s.items[ex[k]];
    if (!it.err.empty() || it.lag.empty()) {
      mt.rows.push_back({it.tag, "—", "—", "—", "—"});
      continue;
    }
    if (!std::isfinite(acf_of(it, 0))) {
      mt.rows.push_back({it.tag, it.acc.n == 0 ? "— (无有效值)" : "— (各票自身恒值)", "—", "—", "—"});
      continue;
    }
    int half = -1;
    for (int L = 1; L <= kLags && half < 0; ++L)
      if (const double a = acf_of(it, static_cast<size_t>(L - 1)); std::isfinite(a) && a < 0.5)
        half = L;
    const double a1 = acf_of(it, 0), ad = seg > 1 ? acf_of(it, static_cast<size_t>(kLags)) : acf_of(it, 4);
    const bool flat = seg > 1 && flat_of(it, seg);
    const std::string hl = half > 0 ? row_time(half, seg, env.ctx->open) + " (" + std::to_string(half) + " 行)" : "≥ " + row_time(kLags, seg, env.ctx->open) + " (" + std::to_string(kLags) + " 行, 扫描上限)";
    const std::string st = it.st_n ? text::pct(static_cast<double>(it.st_ok) / static_cast<double>(it.st_n)) : "—";
    mt.rows.push_back({it.tag, hl, text::f2(a1), text::f2(ad), flat ? "— (日内恒值)" : st});
    if (!flat)
      R.keys[k] += " · 半衰期 " + hl + " · " + far + " ACF " + text::f2(ad) + (it.st_n ? " · 平稳段 " + st : std::string());
  }
  pg.table(std::move(mt));
  // 相关
  pg.h4("相关").bullets({How({"两个表达式是不是同一份信息, 谁领先谁", "逐行截面 Spearman 的均值",
                              "每格 ρ@±n = ±" + std::to_string(kLags) + " 行内 |ρ| 最大的错位 (+n = 行落后列 n 行); 比 @0 高不到 0.05 记 @0"}),
                         Read({"|ρ| ≥ 0.7 = 大半重合, ≈ 1 = 同一份信息 (单调变换)"})});
  const size_t E = ex.size(), W = static_cast<size_t>(kLags + 1);
  if (E < 2 || s.corr.empty()) {
    pg.bullets({"只给了一个表达式, 没有可比的"});
    return;
  }
  Tab ct{{"表达式"}, {}};
  for (size_t a = 0; a + 1 < E; ++a)
    ct.head.push_back(s.items[ex[a]].tag);
  std::string cl;
  size_t p0 = 0;
  std::vector<std::vector<std::string>> cellv(E, std::vector<std::string>(E));
  for (size_t a = 0; a < E; ++a)
    for (size_t b = a + 1; b < E; ++b, ++p0) {
      const auto at_ = [&](int n) { // 行 b, 列 a: +n = b 落后 a n 行
        const size_t k = n >= 0 ? (p0 * 2) * W + static_cast<size_t>(n) : (p0 * 2 + 1) * W + static_cast<size_t>(-n);
        return s.corr_n[k] ? s.corr[k] / static_cast<double>(s.corr_n[k]) : kNaN;
      };
      const double r0 = at_(0);
      int best = 0;
      double rb = r0;
      for (int n = -kLags; n <= kLags; ++n)
        if (const double x = at_(n); std::isfinite(x) && (!std::isfinite(rb) || std::fabs(x) > std::fabs(rb)))
          rb = x, best = n;
      if (!(std::fabs(rb) - std::fabs(r0) >= 0.05))
        rb = r0, best = 0;
      cellv[b][a] = std::isfinite(rb) ? fmt("%.1f", rb) + "@" + (best > 0 ? "+" : best < 0 ? "-"
                                                                                           : "") +
                                            std::to_string(std::abs(best))
                                      : "—";
      cl += (cl.empty() ? "" : " · ") + s.items[ex[a]].tag + "–" + s.items[ex[b]].tag + " " + cellv[b][a];
    }
  for (size_t b = 1; b < E; ++b) {
    std::vector<Cell> row{s.items[ex[b]].tag};
    for (size_t a = 0; a + 1 < E; ++a)
      row.emplace_back(a < b ? cellv[b][a] : std::string());
    ct.rows.push_back(std::move(row));
  }
  pg.table(std::move(ct));
  R.keys.push_back("相关: " + cl);
}

ResPtr view_feature(const Call &c, Bay &bay, const std::string &cut) {
  const ViewEnv &env = bay.env;
  Scan s(env, false, c.strs("exprs"));
  if (std::ranges::none_of(s.feats, [](const FeatSpec &f) { return f.err.empty(); })) {
    std::string e;
    for (size_t i = 0; i < s.feats.size(); ++i)
      e += (i ? "; " : "") + ("exprs[" + std::to_string(i) + "]: " + s.feats[i].err);
    return Fail(e, s.feats.front().err);
  }
  std::vector<misc::Ymd> dates;
  Engine::Job job;
  std::string err;
  const int seg = env.fsc.ft->seg;
  // 例图: 窗口 = 选点前 span + 后 2 span 行
  const int span = std::max(hold_on(env.ctx->hold, geo_of(seg)).h, kChartCols / 3);
  StreamCfg cfg{.feats = &s.feats,
                .bars = bit(Close) | bit(PreClose) | bit(Amount) | bit(LimUp) | bit(LimDn) | bit(Ind) | bit(Shares),
                .front = std::max({kResident + 1, (kLags + seg - 1) / seg + 1, (span + seg - 1) / seg + 1}),
                .back = (2 * span + seg - 1) / seg + 1};
  Picks picks{kCharts};
  std::mt19937_64 rng(seed_of(text::join(c.strs("exprs"), "\n")));
  // 一块: 统计行里在池的格数 N 定本块前 kCharts 大的键 (次序统计), 键还进得了全局前 kCharts 的才抽格 (在池 · 随机挑的表达式有值 · 窗口在块内) 出图
  const auto sample = [&](const ChunkView &cv) {
    const int T = cv.blk.s.T, A = cv.blk.s.A;
    std::vector<size_t> es;
    for (size_t i = 0; i < s.feats.size(); ++i)
      if (cv.feat_pl[i])
        es.push_back(i);
    if (es.empty())
      return;
    const uint8_t *gate = cv.blk.y.gate;
    size_t N = 0;
    for (size_t k = static_cast<size_t>(cv.t_lo) * static_cast<size_t>(A); k < static_cast<size_t>(cv.t_hi) * static_cast<size_t>(A); ++k)
      N += gate[k];
    const Px px(cv.blk, cv.bm, cfg.bars, env.ctx->open);
    std::uniform_int_distribution<int> pt(cv.t_lo, cv.t_hi - 1), pa(0, A - 1);
    std::uniform_int_distribution<size_t> pe(0, es.size() - 1);
    for (const double key : top_keys(N, kCharts, rng)) {
      if (!picks.want(key))
        break;
      for (int tries = 0; tries < 64; ++tries) {
        const int t = pt(rng), a = pa(rng);
        const size_t i = es[pe(rng)], k = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
        const factor::check::Plane &pl = *cv.feat_pl[i];
        if (!gate[k] || !pl.m[k] || !std::isfinite(pl.v[k]) || t < span || t + 2 * span > T)
          continue;
        const Win w(a, t - span, t + 2 * span);
        Lines L;
        add_price(L, px, w, t);
        add_amount(L, px, w);
        for (const size_t j : es)
          add_expr(L, "E" + std::to_string(j + 1), *cv.feat_pl[j], w, A);
        const int u = cv.u0 + t - cv.t_lo;
        picks.put({.key = key,
                   .u = u,
                   .head = "`" + asset_axis().code(cv.job.dm.rs.axis.global(static_cast<size_t>(a))) + "` " + when_of(cv, env, u) + " · 选点 E" + std::to_string(i + 1) + " = " + text::num(pl.v[k]),
                   .lines = L.done()});
        break;
      }
    }
  };
  const Engine::Lease lease(bay.flow);
  if (!lease)
    return {};
  if (run_stream(env, bay.flow, cfg, dates, job, err, [&](const ChunkView &cv) {
        s.chunk(cv, bay.flow);
        sample(cv);
      }) != Engine::Rc::Ok)
    return Fail(err);
  s.settle();
  auto res = std::make_shared<ViewRes>();
  ViewRes &R = *res;
  R.mode = Mode::ViewFeature;
  tensor_part(R.pg, dates, job, s, cut);
  R.pg.h3("表达式").bullets(s.expr_items());
  for (const Term &it : s.items) {
    if (it.leaf)
      continue;
    if (!it.err.empty()) {
      R.keys.push_back(it.tag + " " + it.raw + ": 没算成");
      continue;
    }
    const VarParts v = var_of(it);
    const char *where = !std::isfinite(v.asset) ? "" : v.asset >= v.day && v.asset >= v.intra ? "资产间"
                                                   : v.day >= v.intra                         ? "日间"
                                                                                              : "日内";
    const double share = std::max({v.asset, v.day, v.intra}), zero = it.acc.n ? static_cast<double>(it.acc.zero) / static_cast<double>(it.acc.n) : 0.0;
    R.keys.push_back(it.tag + " " + it.raw + ": " + cat2_of(it, *env.fsc.ft) + " · 有效 " + text::pct(it.acc.in ? static_cast<double>(it.acc.n) / static_cast<double>(it.acc.in) : kNaN) +
                     (zero >= kZeroNote ? " · 零值 " + fmt("%.1f%%", zero * 100.0) : std::string()) +
                     (std::isfinite(share) ? std::string(" · 方差主要在") + where + " (" + text::pct(share) + ")" : std::string()));
  }
  R.dists = s.dists();
  dist_parts(R.pg, s);
  structure_parts(R.pg, s, dates, R);
  R.pg.h4("例图").bullets({How({"随机抽 " + std::to_string(kCharts) + " 格 (在池且有值; 每格先随机挑一个表达式, 即头行的 选点; 同一组表达式恒抽同一批, 换了式子换一批), 按时间排; 只供对着盘面看表达式在刻画什么, 不代表整体",
                                "窗口 = 选点前 h + 后 2h 行 (h = 本会话持有期的行数, 至少 " + std::to_string(kChartCols / 3) + " 行), 选点在窗口 1/3 处; 至多 " + std::to_string(kChartCols) +
                                    " 列, 宽了每列并几行 (价取列末, 成交额求和, 表达式取列内均值)",
                                price_rule("选点行"), "细线一列一字: 成交额 ▁ → █ = 窗口内秩 · 各表达式 ▁ → █ = 窗口内 min ~ max (写在右侧)",
                                seg > 1 ? "代码 / 日期交 view_stock {code, date} 看那一天" : "代码 / 日期交 view_stock {code, from, to}"}),
                           Read({"选点前后价 / 成交额的共同形态 = 表达式在刻画的行为", "表达式线跟着价同步拐 = 价的影子", "选点处表达式线孤峰 = 一过性的事件"})});
  const std::vector<Chart> cs = picks.by_time();
  if (cs.empty())
    R.pg.line("没有可画的格 (在池有值的格窗口都出了评估期)");
  for (size_t k = 0; k < cs.size(); ++k) {
    std::vector<std::string> v{"#" + std::to_string(k + 1) + " " + cs[k].head};
    v.insert(v.end(), cs[k].lines.begin(), cs[k].lines.end());
    R.pg.lines(std::move(v));
  }
  R.title = "特征 " + std::to_string(s.exprs().size()) + " 个表达式 · " + std::to_string(dates.size()) + " 日";
  return res;
}

} // namespace

} // namespace view

ResPtr View(const Call &c, Bay &bay) {
  std::string err;
  look::Window win;
  if (!look::window_of(c, win, err))
    return Fail(err, "from / to 写法不对");
  if (std::ranges::none_of(bay.env.ctx->days, [&](int d) { return d >= win.ymd0 && d <= win.ymd1; }))
    return Fail("from / to: " + win.text() + " 里没有评估期 (" + misc::dash(bay.env.ctx->first) + " ~ " + misc::dash(bay.env.ctx->last) + ") 的交易日; 在评估期里取一段", "from / to 不在评估期里");
  ViewEnv env = bay.env;
  env.fsc.clip0 = win.ymd0, env.fsc.clip1 = win.ymd1;
  Bay in{env, bay.flow, bay.pipe};
  if (c.str("factor").empty()) {
    if (c.strs("exprs").empty())
      return Fail("exprs: 特征模式 (不给 factor) 须给 1~4 个表达式", "特征模式没给 exprs");
    return view::view_feature(c, in, win.given());
  }
  return view::view_factor(c, in, win.given());
}

Draw SampleViewFeature(Feed &p) {
  std::vector<std::string> xs = p.grid();
  json ex = json::array({xs.empty() ? p.leaf() : p.one(xs), p.sub()});
  if (const std::string d = p.coarse(); !d.empty())
    ex.push_back(d);
  json j = {{"exprs", std::move(ex)}};
  if (p.coin(0.5) && !p.ctx.days.empty())
    j["from"] = misc::dash(p.ctx.days[p.ctx.days.size() / 4]);
  return {.tool = Tool::View, .args = std::move(j)};
}

Draw SampleViewFactor(Feed &p) {
  json ex = json::array();
  for (const std::string &x : p.leaves(1))
    ex.push_back(x);
  if (const std::string d = p.coarse(); !d.empty())
    ex.push_back(d);
  json j = {{"factor", p.factor()}, {"exprs", std::move(ex)}};
  if (p.coin(0.5) && !p.ctx.days.empty())
    j["from"] = misc::dash(p.ctx.days[p.ctx.days.size() / 4]);
  return {.tool = Tool::View, .args = std::move(j)};
}

Draw SampleViewFail(Feed &p) { return {.tool = Tool::View, .args = {{"factor", "CsRank(bar." + p.ctx.grid + ".nonexist)"}}}; }

} // namespace GUI::Agent
