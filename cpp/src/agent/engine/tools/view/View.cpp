// view — 看表达式: 入口 (模式 / from · to 截取) + 流式扫描 Scan (分布 / 方差 / 记忆 / 平稳 / 结构 / 相关) + 特征模式的版式; 因子模式见 Factor.cpp
#include "agent/engine/tools/view/View.hpp"
#include "agent/engine/lab/Lab.hpp"
#include "agent/engine/rig/Feed.hpp"
#include "agent/engine/tools/view/Chart.hpp"
#include "agent/engine/tools/view/Scan.hpp"
#include "data/engine/fund/Axis.hpp"
#include "data/engine/fund/Derive.hpp"
#include "features/engine/schema/Meta.hpp"
#include "lib/base/text/Str.hpp"
#include "lib/math/order/Rank.hpp"

#include "lib/math/stationary/Verdict.hpp"

namespace agent {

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

// 截面秩 (居中; 门控外 / 有值不足 kMinCs = NaN)
int ranks(const factor::HostPlane *pl, const uint8_t *gate, size_t base, int A, std::vector<double> &out) {
  out.assign(static_cast<size_t>(A), kNaN);
  const auto x = [&](size_t a) { const size_t k = base + a; return gate[k] && pl->m[k] ? static_cast<double>(pl->v[k]) : kNaN; };
  return math::rank::value_runs(static_cast<size_t>(A), x, [&](std::span<const uint32_t> ids, int i, int j, int m) {
    if (m >= kMinCs)
      for (const uint32_t a : ids)
        out[a] = math::rank::mid<double>(i, j) - 0.5 * static_cast<double>(m - 1);
  });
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
  merge_from(o);
  mom.merge(o.mom);
  smp.insert(smp.end(), o.smp.begin(), o.smp.end());
}

Scan::Scan(const ViewEnv &e, bool f, const std::vector<std::string> &raws) : env(e), factor(f), features(resolve_features(raws, e)) {
  const alpha::factors::FeatureTable &ft = *env.factor_scope.ft;
  exprs.reserve(features.size());
  for (size_t i = 0; i < features.size(); ++i) {
    FeatureSpec &x = features[i];
    const bool root = factor && i == 0;
    if (!root && x.err.empty())
      if (const int r = x.e.root().op; r >= 0 && (fx::cs_root(r) || r == fx::kTsRoot))
        x.err = "exprs 里不收根式 / 候选名 (因子放 factor; 想对照另一个候选, 放它的根的输入)";
    const Term &term = exprs.emplace_back(Term{x, root ? "根的输入" : "E" + str(factor ? i : i + 1)});
    if (x.err.empty())
      for (const fx::Node &n : x.e.nodes) {
        if (n.op >= 0 || n.target)
          continue;
        const auto it = std::ranges::find(leaves, n.feature, &LeafTerm::raw);
        LeafTerm &l = it != leaves.end() ? *it : leaves.emplace_back(LeafTerm{"L" + str(leaves.size() + 1), n.feature, {}, ft.x.index.at(n.feature)});
        if (!l.used.ends_with(term.tag))
          l.used += (l.used.empty() ? "" : " / ") + term.tag;
      }
  }
}

std::vector<Item> Scan::expr_items() const {
  std::vector<Item> v;
  for (const Term &it : std::span(exprs).subspan(factor))
    v.emplace_back(it.tag + " `" + it.spec.raw + "`" + (it.spec.err.empty() ? "" : " (没算成: " + it.spec.err + ")"));
  return v;
}

std::vector<ViewRes::Dist> Scan::dists() const {
  std::vector<ViewRes::Dist> v;
  for (const Term &it : exprs)
    if (it.spec.err.empty()) {
      ViewRes::Dist d{it.tag, {}, it.acc.val_min, it.acc.val_max};
      std::vector<double> sorted = it.acc.smp;
      std::sort(sorted.begin(), sorted.end());
      d.hist = hist_of(sorted, d.lo, d.hi);
      v.push_back(std::move(d));
    }
  return v;
}

bool Scan::has_daily_leaf() const {
  const alpha::factors::FeatureTable &ft = *env.factor_scope.ft;
  return ft.seg > 1 && std::ranges::any_of(leaves, [&](const LeafTerm &it) { return ft.x.leaves[it.id].level == features::L_1day; });
}

size_t Scan::chunk(const ChunkView &cv, alpha::factors::Lease &F) {
  const int A = cv.job.A(), n_stat = cv.size(), seg = cv.job.seg(), nt = F.S.ex.threads();
  const uint8_t *gate = cv.blk.y.gate;
  const auto pls = cv.feature_pl;
  const size_t cells = std::accumulate(gate + size_t(cv.t_lo) * A, gate + size_t(cv.t_hi) * A, size_t{0});
  gate_cells += cells;
  const size_t stride = std::max<size_t>(1, static_cast<size_t>(cv.job.rows()) * A / kSample);
  const Price price(cv.blk, cv.bm, bit(Close) | bit(LimUp) | bit(LimDn) | bit(Ind) | bit(Shares), env.ctx->open);
  // 行向一趟: 共用分布, 叶另查涨跌停笼, 特征表达式顺收截面中位数。
  const auto distribution = [&](const factor::HostPlane &pl, Acc &acc, bool leaf, std::span<double> med) {
    std::vector<Acc> ta(static_cast<size_t>(nt));
    F.S.ex.rows(n_stat, [&](int r0, int r1, int tid) {
      Acc &q = ta[static_cast<size_t>(tid)];
      std::vector<double> cs;
      if (!med.empty())
        cs.reserve(A);
      for (int r = r0; r < r1; ++r) {
        const int t = cv.t_lo + r;
        const size_t base = static_cast<size_t>(t) * static_cast<size_t>(A), gu = static_cast<size_t>(cv.u0 + r) * static_cast<size_t>(A);
        cs.clear();
        for (int a = 0; a < A; ++a) {
          const size_t k = base + static_cast<size_t>(a);
          if (!gate[k] || !pl.m[k] || !q.add(pl.v[k]))
            continue;
          const float v = pl.v[k];
          if ((gu + static_cast<size_t>(a)) % stride == 0)
            q.smp.push_back(v);
          if (leaf)
            q.cage(v, static_cast<float>(price(LimDn, t, a)), static_cast<float>(price(LimUp, t, a)));
          else if (!med.empty())
            cs.push_back(v);
        }
        if (cs.size() >= 5)
          med[static_cast<size_t>(cv.u0 + r)] = math::median(cs);
      }
    });
    acc.n_total += cells;
    for (const Acc &q : ta)
      acc.merge(q);
  };
  for (LeafTerm &l : leaves)
    if (const auto *pl = cv.blk.x.find(l.id))
      distribution(*pl, l.acc, true, {});

  // 资产向一趟: 方差分解; 特征模式另算记忆与平稳段。
  const int g_days = stat_days(seg), days_stat = n_stat / seg, astep = std::max(1, A / 50);
  for (size_t i = 0; i < exprs.size(); ++i) {
    Term &it = exprs[i];
    const factor::HostPlane *pl = pls[i];
    if (!pl)
      continue;
    if (it.sa.empty()) {
      it.sa.assign(static_cast<size_t>(A), 0.0), it.na.assign(static_cast<size_t>(A), 0);
      if (!factor)
        it.lag.resize(A), it.med.assign(cv.job.rows(), kNaN);
    }
    distribution(*pl, it.acc, false, it.med);
    if (!it.bounded && it.acc.smp.size() >= 20) {
      it.lo_c = math::quantile(it.acc.smp, 0.01);
      it.hi_c = math::quantile(it.acc.smp, 0.99);
      it.bounded = true;
    }
    const auto ok = [&](size_t k) { return gate[k] && pl->m[k] && std::isfinite(pl->v[k]); };
    const auto cl = [&](size_t k) { return std::clamp(static_cast<double>(pl->v[k]), it.lo_c, it.hi_c); };
    struct Partial {
      math::MeanSd clip;
      double day_sq = 0;
      size_t st_n = 0, st_ok = 0;
    };
    std::vector<Partial> parts(static_cast<size_t>(nt));
    const int prefix = std::min({cv.u0, cv.t_lo, std::max(kLags, seg)});
    F.S.ex.rows(A, [&](int a0, int a1, int tid) {
      Partial &part = parts[static_cast<size_t>(tid)];
      std::vector<double> history(factor ? 0 : prefix + n_stat);
      std::vector<float> ys;
      for (int a = a0; a < a1; ++a) {
        const size_t ua = static_cast<size_t>(a);
        // 前带只取评估期内的行。每格只判有效、截尾一次，所有滞后读同一条连续序列。
        if (!factor)
          for (int j = 0; j < prefix; ++j) {
            const size_t k = static_cast<size_t>(cv.t_lo - prefix + j) * A + ua;
            history[j] = ok(k) ? cl(k) : kNaN;
          }
        for (int d = 0; d < days_stat; ++d) {
          double ds = 0.0;
          int dn = 0;
          for (int r = 0; r < seg; ++r) {
            const int t = cv.t_lo + d * seg + r, j = prefix + d * seg + r;
            const size_t k = static_cast<size_t>(t) * static_cast<size_t>(A) + ua;
            const double x = ok(k) ? cl(k) : kNaN;
            if (!factor)
              history[j] = x;
            if (!std::isfinite(x))
              continue;
            it.sa[ua] += x, ++it.na[ua], ds += x, ++dn;
            part.clip.add(x);
            if (factor)
              continue;
            auto &lag = it.lag[ua];
            for (int L = 1; L <= std::min(kLags, j); ++L)
              if (const double y = history[j - L]; std::isfinite(y))
                lag[L - 1].add(x, y);
            if (seg > kLags && j >= seg && std::isfinite(history[j - seg]))
              lag.back().add(x, history[j - seg]);
          }
          if (dn > 0)
            part.day_sq += ds * ds / dn;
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
          if (const math::stationary::Verdict v = math::stationary::verdict(ys); v.valid)
            ++part.st_n, part.st_ok += v.both();
        }
      }
    });
    for (const Partial &p : parts)
      it.clip.merge(p.clip), it.day_sq += p.day_sq, it.st_n += p.st_n, it.st_ok += p.st_ok;
  }
  if (factor)
    return cells;
  // 3) 结构 · 资产 (抽样行)
  const int rstep = row_step(std::max(1, cv.job.rows() / kAssetRows), seg);
  std::vector<double> rmc, now, was;
  for (int r = 0; r < n_stat; ++r) {
    const int u = cv.u0 + r, t = cv.t_lo + r;
    if (u % rstep != 0)
      continue;
    const size_t base = static_cast<size_t>(t) * static_cast<size_t>(A);
    const int month = cv.dates[static_cast<size_t>(u / seg)] / 100;
    for (size_t i = 0; i < exprs.size(); ++i) {
      Term &it = exprs[i];
      const factor::HostPlane *pl = pls[i];
      if (!pl)
        continue;
      std::vector<double> xs, mc;
      std::vector<int> ind;
      for (int a = 0; a < A; ++a)
        if (const size_t k = base + static_cast<size_t>(a); gate[k] && pl->m[k] && std::isfinite(pl->v[k]))
          xs.push_back(pl->v[k]), ind.push_back(std::max(0, static_cast<int>(std::lround(price(Ind, t, a))))), mc.push_back(price(Close, t, a) * price(Shares, t, a));
      const size_t n = xs.size();
      if (n < static_cast<size_t>(3 * kMinCs))
        continue;
      std::vector<int> ig(n);
      for (size_t q = 0; q < n; ++q)
        ig[q] = std::clamp(ind[q], 0, static_cast<int>(data::fund::kSw2021L1Count) - 1);
      if (const double e = explained(xs, ig, static_cast<int>(data::fund::kSw2021L1Count)); std::isfinite(e))
        it.ind += e, ++it.ind_n;
      std::vector<double> mcv;
      std::vector<double> mx;
      for (size_t q = 0; q < n; ++q)
        if (std::isfinite(mc[q]))
          mcv.push_back(mc[q]), mx.push_back(xs[q]);
      if (mcv.size() >= static_cast<size_t>(3 * kMinCs)) {
        math::ranks(mcv, rmc);
        std::vector<int> g(mcv.size());
        for (size_t q = 0; q < mcv.size(); ++q)
          g[q] = std::min(4, static_cast<int>(rmc[q] * 5.0 / static_cast<double>(mcv.size())));
        if (const double e = explained(mx, g, 5); std::isfinite(e))
          it.mcap += e, ++it.mcap_n;
      }
      // 两端常驻: 本行两端 5% 与 kResident 日前同一行两端 5% 的重合
      if (const int t0 = t - kResident * seg; t0 >= 0) {
        const size_t b0 = static_cast<size_t>(t0) * static_cast<size_t>(A);
        const int m_now = ranks(pl, gate, base, A, now), m_was = ranks(pl, gate, b0, A, was);
        size_t ends = 0, kept = 0;
        const auto end_of = [](double rk, size_t m) { const double q = rk / static_cast<double>(m - 1) + 0.5; return q >= 0.95 ? 1 : q <= 0.05 ? -1 : 0; };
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
      const double med_all = it.med[static_cast<size_t>(u)];
      std::map<int, std::vector<double>> by;
      for (size_t q = 0; q < n; ++q)
        if (ind[q] > 0)
          by[ind[q]].push_back(xs[q]);
      for (auto &[g, v] : by) {
        Term::Bias &b = it.bias[g];
        const double d = math::median(v) - med_all;
        b.diff += d, b.n += static_cast<double>(v.size()), ++b.rows, b.month[month] += d;
      }
    }
  }
  // 4) 相关 (抽样锚行, ±kLags 行)
  const size_t E = exprs.size();
  if (E < 2)
    return cells;
  corr.resize(E * (E - 1) / 2);
  const int cstep = row_step(std::max(1, cv.job.rows() / kAnchors), seg);
  std::vector<int> anchors;
  for (int r = 0; r < n_stat; ++r)
    if ((cv.u0 + r) % cstep == 0 && cv.t_lo + r >= kLags)
      anchors.push_back(cv.t_lo + r);
  std::vector<std::vector<Correlation>> parts(static_cast<size_t>(nt), std::vector<Correlation>(corr.size()));
  F.S.ex.rows(static_cast<int>(anchors.size()), [&](int i0, int i1, int tid) {
    // 相邻锚行的窗口重叠时只给新行排秩。
    constexpr int W = kLags + 1;
    std::vector<std::array<std::vector<double>, W>> rk(E);
    int next = 0;
    for (int i = i0; i < i1; ++i) {
      const int t = anchors[static_cast<size_t>(i)];
      for (size_t e = 0; e < E; ++e)
        if (pls[e])
          for (int j = std::max(next, t - kLags); j <= t; ++j)
            ranks(pls[e], gate, static_cast<size_t>(j) * A, A, rk[e][j % W]);
      next = t + 1;
      size_t p = 0;
      for (size_t a = 0; a < E; ++a)
        for (size_t b = a + 1; b < E; ++b, ++p) {
          if (!pls[a] || !pls[b])
            continue;
          Correlation &v = parts[tid][p];
          v[kLags].add(math::pearson(rk[b][t % W], rk[a][t % W], kMinCs));
          for (int L = 1; L <= kLags; ++L) {
            v[kLags + L].add(math::pearson(rk[b][t % W], rk[a][(t - L) % W], kMinCs));
            v[kLags - L].add(math::pearson(rk[a][t % W], rk[b][(t - L) % W], kMinCs));
          }
        }
    }
  });
  for (const auto &part : parts)
    for (size_t p = 0; p < corr.size(); ++p)
      for (size_t k = 0; k < corr[p].size(); ++k)
        corr[p][k].merge(part[p][k]);
  return cells;
}

void tensor_part(Page &pg, const Stream &stream, const Scan &s, const std::string &cut) {
  const ViewEnv &env = s.env;
  const auto dates = stream.dates();
  const int seg = stream.job.seg();
  pg.tensor("评估张量", {{"日", static_cast<double>(dates.size()),
                          base::dash(dates.front()) + " ~ " + base::dash(dates.back()) + "; " +
                              (cut.empty() ? std::string("评估期全段") : cut + " 截取, 全段 " + base::thou(static_cast<double>(env.ctx->days.size())) + " 日, 只与同段比")},
                         {"行", static_cast<double>(seg), rows_of(env.ctx->level, seg, env.ctx->open) + (s.has_daily_leaf() ? "; 日层叶按可见时点投到每行" : "")},
                         {"只", static_cast<double>(stream.job.A()), "进过池的资产; 每行在池 ≈ " + base::thou(static_cast<double>(s.gate_cells) / stream.job.rows())}});
}

static std::string cat2_of(const Acc &a, const features::ColMeta *meta = nullptr) {
  bool cs = false;
  if (meta) {
    if (features::cat2_manual(*meta))
      return meta->cat_l2;
    cs = meta->data_type == features::FeatureDataType::CS;
  }
  if (a.n_valid == 0)
    return "— (无有效值)";
  const features::Cat2 c = features::cat2_detect(a, cs);
  if (c != features::Cat2::Flag)
    return features::kCat2Names[static_cast<size_t>(c)];
  std::vector<double> u = a.smp;
  std::sort(u.begin(), u.end());
  u.erase(std::unique(u.begin(), u.end()), u.end());
  return u.size() <= 20 ? "flag (只有 " + std::to_string(u.size()) + " 种取值)" : std::string("flag");
}

std::string stats6(const Acc &a, std::string (*num)(double)) {
  if (!a.n_valid)
    return "—";
  std::vector<double> v = a.smp;
  const double m = a.mom.mean(), s = a.mom.sd();
  return num(a.val_min) + "," + num(m - s) + "," + num(m) + "," + num(math::median(v)) + "," + num(m + s) + "," + num(a.val_max);
}

std::string bad5(const Acc &a) {
  const double in = static_cast<double>(a.n_total);
  return pc0(static_cast<double>(a.n_invalid()), in) + "," + pc0(static_cast<double>(a.n_nan), in) + "," + pc0(static_cast<double>(a.n_zero), static_cast<double>(a.n_valid)) + "," +
         pc0(static_cast<double>(a.n_neg_inf), in) + "," + pc0(static_cast<double>(a.n_pos_inf), in) + "%";
}

std::string pdf(const Acc &a, bool centered) {
  if (!a.n_valid || a.smp.empty())
    return "—";
  const int B = centered ? kPdfBins + 1 : kPdfBins;
  const double R = std::max(std::fabs(a.val_min), std::fabs(a.val_max)), lo = centered ? -R : a.val_min, hi = centered ? R : a.val_max;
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
  const math::MeanSd &c = it.clip;
  if (!c.n)
    return o;
  const double mu = c.mean(), tot = c.sq - static_cast<double>(c.n) * mu * mu;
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
  const alpha::factors::FeatureTable &ft = *s.env.factor_scope.ft;
  const bool factor = s.factor;
  pg.h3("分布").h4("叶").bullets({how_of({factor ? "根的输入与 exprs 用到的全部特征叶" : "表达式里用到的全部特征叶", "统计在因子层的行上算 (与表达式表同口径)"}),
                                  read_of({"Cat2 不同的叶不能直接加减", "dist 双峰 = 混了两类状态"})});
  Tab lt{{"", "叶", "用在", "中文名", "英文名", "TS / CS", "Cat1", "Cat2", "invld,nan,zero,-inf,+inf", "min,-1std,mean,median,+1std,max", "dist(pdf)", "公式"}, {}};
  for (const LeafTerm &it : s.leaves) {
    const alpha::factors::FeatureCol &c = ft.x.leaves[it.id];
    const features::ColMeta &m = features::meta::features(c.tier, c.level)[c.col];
    const std::string_view c1 = m.cat_l1;
    lt.rows.push_back({it.tag, "`" + it.raw + "`", it.used, m.name_cn, m.name_en, m.data_type == features::FeatureDataType::CS ? "CS" : "TS", std::string(c1.substr(c1.rfind('/') + 1)), cat2_of(it.acc, &m),
                       bad5(it.acc), stats6(it.acc, d2), pdf(it.acc, false), "$" + std::string(m.formula) + "$"});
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
  pg.h4("表达式").bullets({how_of(std::move(h1)), read_of(std::move(r1))});
  const int seg = ft.seg;
  Tab et{{"表达式", "invld,nan,zero,-inf,+inf", "min,-1std,mean,median,+1std,max", "dist(pdf)", seg > 1 ? "方差来自 资产间,日间,日内" : "方差来自 资产间,日间"}, {}};
  for (size_t i = 0; i < s.exprs.size(); ++i) {
    const Term &it = s.exprs[i];
    if (!it.spec.err.empty())
      et.rows.push_back({it.tag, "— (没算成, 原因见表达式)", "—", "—", "—"});
    else
      et.rows.push_back({it.tag, bad5(it.acc), stats6(it.acc, d2), pdf(it.acc, factor && i == 0), var3(it, seg)});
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

// 第 li 个滞后的池内自相关: 各资产按自身全段均值去中心, 离差积和跨资产相加
double acf_of(const Term &it, size_t li) {
  double xy = 0, xx = 0, yy = 0;
  for (size_t a = 0; a < it.sa.size(); ++a) {
    const math::PairSums &g = it.lag[a][li];
    if (!it.na[a] || !g.n)
      continue;
    const double ma = it.sa[a] / static_cast<double>(it.na[a]);
    xy += g.cxy(ma, ma), xx += g.cxx(ma), yy += g.cyy(ma);
  }
  return xx > 0 && yy > 0 ? xy / std::sqrt(xx * yy) : kNaN;
}

// 各切片的中位数
std::vector<double> slice_meds(const std::vector<std::vector<double>> &sl) {
  std::vector<double> v;
  for (std::vector<double> x : sl)
    v.push_back(math::median(x));
  return v;
}
// 中位数火花线 + [最低, 最高]
std::string slice_spark(const std::vector<double> &v) {
  const auto [lo, hi] = text::range(v);
  return lo <= hi ? text::bars(v) + " [" + fmt("%.2f", lo) + "," + fmt("%.2f", hi) + "]" : "—";
}

// 日内恒值 (日层恒是)
bool flat_of(const Term &it, int seg) { return seg == 1 || var_of(it).intra < kIntraNone; }

void structure_parts(Page &pg, const Scan &s, std::span<const base::Ymd> dates, ViewRes &R) {
  const ViewEnv &env = s.env;
  const int seg = env.factor_scope.ft->seg, D = static_cast<int>(dates.size());
  const auto &ex = s.exprs;
  assert(R.keys.size() == ex.size() && "折叠行与表达式一一对应");
  // 时间
  const std::string m0 = base::dash_ym(dates.front() / 100), m1 = base::dash_ym(dates.back() / 100);
  pg.h3("结构").h4("时间").bullets({how_of({"每格 = 各切片截面中位数的火花线 [最低, 最高]", "日内刻度按行末时刻"}), read_of({"按月有台阶 = 换了行情", "日内摆幅大 = 共同日内形状"})});
  Tab tt{{"表达式", "按月 (" + m0 + " → " + m1 + ")", "按星期 (周一 → 周五)", "按日内 (竞价行 → 收盘行)"}, {}};
  for (size_t k = 0; k < ex.size(); ++k) {
    const Term &it = ex[k];
    if (!it.spec.err.empty() || it.med.empty()) {
      tt.rows.push_back({it.tag, "—", "—", "—"});
      continue;
    }
    std::map<int, std::vector<double>> bm;
    std::vector<std::vector<double>> bw(5), bk(static_cast<size_t>(seg));
    for (int u = 0; u < D * seg && u < static_cast<int>(it.med.size()); ++u) {
      const double x = it.med[static_cast<size_t>(u)];
      if (!std::isfinite(x))
        continue;
      const base::Ymd d = dates[static_cast<size_t>(u / seg)];
      bm[d / 100].push_back(x);
      if (const int w = base::weekday_of(d); w < 5)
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
  pg.h4("资产").bullets({how_of({"排序是不是被固定的一类 / 一批票解释掉", "随机离群看分布 · 表达式",
                                 nest("行业 / 市值解释度", {"每行组均值解释的截面方差占比 (申万一级 / 当行五分组), 对行取均值",
                                                            "已扣空白基准: 纯噪声按 G 组分也解释 (G − 1) / (只数 − 1), 折成 (占比 − 基准) / (1 − 基准), 0 = 不比噪声多"}),
                                 nest("两端常驻", {"两端 5% 的票 " + std::to_string(kResident) + " 日 (同一行) 后仍在同端的比例"}),
                                 nest("最偏行业", {"截面中位数 − 全体中位数, σ (该式全局标准差) 为单位", "|差| ≥ 0.25σ、≥ 30 只、≥ 80% 月同号才写, 每侧 ≤ 2, 否则 —"})}),
                         read_of({"解释度高 = 行业 / 市值的影子", "常驻高 = 总是同一批票"})});
  Tab at{{"表达式", "行业解释度", "市值解释度", "两端常驻", "最偏行业"}, {}};
  for (const Term &it : ex) {
    const double sd = it.acc.mom.sd();
    struct B {
      int g;
      double z;
    };
    std::vector<B> bs;
    for (const auto &[g, b] : it.bias) {
      if (!b.rows || !(sd > 0))
        continue;
      const double z = b.diff / static_cast<double>(b.rows) / sd, mean_n = b.n / static_cast<double>(b.rows);
      size_t same = 0;
      for (const auto &[m, d] : b.month)
        same += (d > 0) == (z > 0);
      if (std::fabs(z) >= 0.25 && mean_n >= 30 && static_cast<double>(same) >= 0.8 * static_cast<double>(b.month.size()))
        bs.push_back({g, z});
    }
    std::sort(bs.begin(), bs.end(), [](const B &a, const B &b) { return a.z > b.z; });
    std::string bias;
    for (size_t k = 0, up = 0; k < bs.size(); ++k)
      if (bs[k].z > 0 && up++ < 2)
        bias += (bias.empty() ? "" : " / ") + std::string(data::fund::kSw2021L1Names[static_cast<size_t>(bs[k].g)]) + " " + fmt("%+.2f", bs[k].z) + "σ";
    for (size_t k = bs.size(), dn = 0; k-- > 0;)
      if (bs[k].z < 0 && dn++ < 2)
        bias += (bias.empty() ? "" : " / ") + std::string(data::fund::kSw2021L1Names[static_cast<size_t>(bs[k].g)]) + " " + fmt("%+.2f", bs[k].z) + "σ";
    at.rows.push_back({it.tag, it.ind_n ? text::pct(it.ind / static_cast<double>(it.ind_n)) : "—", it.mcap_n ? text::pct(it.mcap / static_cast<double>(it.mcap_n)) : "—",
                       it.res_n ? text::pct(it.res_hit / static_cast<double>(it.res_n)) : "—", bias.empty() ? "—" : bias});
  }
  pg.table(std::move(at));
  // 记忆
  const std::string near = seg > 1 ? "隔 " + row_time(1, seg, env.ctx->open) : "隔 1 日", far = seg > 1 ? "隔 1 日" : "隔 5 日";
  const int g_days = stat_days(seg);
  pg.h4("记忆").bullets({how_of({"信号能记多久, 对照持有期 " + hold_cell(env.ctx->hold, seg) + " 看要不要平滑", "去资产均值后算",
                                 nest("半衰期", {"ACF 首次跌破 0.5 的滞后 (扫到 " + std::to_string(kLags) + " 行)"}),
                                 nest("ACF " + near + " / " + far, {"0 (无记忆) ~ 1 (不变)"}),
                                 nest("平稳段占比", {"逐 (资产, " + (g_days == 1 ? std::string("日") : std::to_string(g_days) + " 日") + ") 一段, ADF 拒单位根且 KPSS 不拒平稳的段占比"})}),
                         read_of({"半衰期 ≪ 持有期 = 要平滑, ≫ 持有期 = 换手低", "ACF " + far + " 高 = " + (seg > 1 ? "隔夜还记得" : "跨周还记得"), "平稳段占比低 = 有趋势, 时序根 / TsZ 慎用"})});
  Tab mt{{"表达式", "半衰期", "ACF " + near + (seg > 1 ? " (1 行)" : ""), "ACF " + far, "平稳段占比"}, {}};
  for (size_t k = 0; k < ex.size(); ++k) {
    const Term &it = ex[k];
    if (!it.spec.err.empty() || it.lag.empty()) {
      mt.rows.push_back({it.tag, "—", "—", "—", "—"});
      continue;
    }
    const double a1 = acf_of(it, 0);
    if (!std::isfinite(a1)) {
      mt.rows.push_back({it.tag, it.acc.n_valid == 0 ? "— (无有效值)" : "— (各票自身恒值)", "—", "—", "—"});
      continue;
    }
    int half = a1 < 0.5 ? 1 : -1;
    for (int L = 2; L <= kLags && half < 0; ++L)
      if (const double a = acf_of(it, static_cast<size_t>(L - 1)); std::isfinite(a) && a < 0.5)
        half = L;
    const double ad = acf_of(it, seg == 1 ? 4 : std::min(seg - 1, kLags));
    const bool flat = seg > 1 && flat_of(it, seg);
    const std::string hl = half > 0 ? row_time(half, seg, env.ctx->open) + " (" + std::to_string(half) + " 行)" : "≥ " + row_time(kLags, seg, env.ctx->open) + " (" + std::to_string(kLags) + " 行, 扫描上限)";
    const std::string st = it.st_n ? text::pct(static_cast<double>(it.st_ok) / static_cast<double>(it.st_n)) : "—";
    mt.rows.push_back({it.tag, hl, text::f2(a1), text::f2(ad), flat ? "— (日内恒值)" : st});
    if (!flat)
      R.keys[k] += " · 半衰期 " + hl + " · " + far + " ACF " + text::f2(ad) + (it.st_n ? " · 平稳段 " + st : std::string());
  }
  pg.table(std::move(mt));
  // 相关
  pg.h4("相关").bullets({how_of({"两个表达式是不是同一份信息, 谁领先谁", "逐行截面 Spearman 的均值",
                                 "每格 ρ@±n = ±" + std::to_string(kLags) + " 行内 |ρ| 最大的错位 (+n = 行落后列 n 行); 比 @0 高不到 0.05 记 @0"}),
                         read_of({"|ρ| ≥ 0.7 = 大半重合, ≈ 1 = 同一份信息 (单调变换)"})});
  const size_t E = ex.size();
  if (E < 2 || s.corr.empty()) {
    pg.bullets({"只给了一个表达式, 没有可比的"});
    return;
  }
  Tab ct{{"表达式"}, {}};
  for (size_t a = 0; a + 1 < E; ++a)
    ct.head.push_back(ex[a].tag);
  std::string cl;
  size_t p0 = 0;
  std::vector<std::vector<std::string>> cellv(E, std::vector<std::string>(E));
  for (size_t a = 0; a < E; ++a)
    for (size_t b = a + 1; b < E; ++b, ++p0) {
      const Correlation &v = s.corr[p0];
      const double r0 = v[kLags].mean();
      int best = 0;
      double rb = r0;
      for (int n = -kLags; n <= kLags; ++n)
        if (const double x = v[kLags + n].mean(); std::isfinite(x) && (!std::isfinite(rb) || std::fabs(x) > std::fabs(rb)))
          rb = x, best = n;
      if (!(std::fabs(rb) - std::fabs(r0) >= 0.05))
        rb = r0, best = 0;
      cellv[b][a] = std::isfinite(rb) ? fmt("%.1f", rb) + "@" + (best > 0 ? "+" : best < 0 ? "-"
                                                                                           : "") +
                                            std::to_string(std::abs(best))
                                      : "—";
      cl += (cl.empty() ? "" : " · ") + ex[a].tag + "–" + ex[b].tag + " " + cellv[b][a];
    }
  for (size_t b = 1; b < E; ++b) {
    std::vector<Cell> row{ex[b].tag};
    for (size_t a = 0; a + 1 < E; ++a)
      row.emplace_back(a < b ? cellv[b][a] : std::string());
    ct.rows.push_back(std::move(row));
  }
  pg.table(std::move(ct));
  R.keys.push_back("相关: " + cl);
}

ResPtr view_feature(const Call &c, Bay &bay, const std::string &cut) {
  const ViewEnv &env = bay.env;
  const auto raws = c.strs("exprs");
  if (raws.empty())
    return fail("exprs: 特征模式 (不给 factor) 须给 1~4 个表达式", "特征模式没给 exprs");
  Scan s(env, false, raws);
  if (std::ranges::none_of(s.features, [](const FeatureSpec &f) { return f.err.empty(); })) {
    std::string e;
    for (size_t i = 0; i < s.features.size(); ++i)
      e += (i ? "; " : "") + ("exprs[" + std::to_string(i) + "]: " + s.features[i].err);
    return fail(e, s.features.front().err);
  }
  const int seg = env.factor_scope.ft->seg;
  // 例图: 窗口 = 选点前 span + 后 2 span 行
  const int span = std::max(hold_on(env.ctx->hold, factor::geo_of(seg)).h, kChartCols / 3);
  StreamCfg cfg{.features = s.features,
                .bars = bit(Close) | bit(PreClose) | bit(Amount) | bit(LimUp) | bit(LimDn) | bit(Ind) | bit(Shares),
                .front = std::max({kResident + 1, (kLags + seg - 1) / seg + 1, (span + seg - 1) / seg + 1}),
                .back = (2 * span + seg - 1) / seg + 1};
  Picks picks{kCharts};
  std::mt19937_64 rng(seed_of(base::str::join(raws, "\n")));
  // 一块: 统计行里在池的格数 N 定本块前 kCharts 大的键 (次序统计), 键还进得了全局前 kCharts 的才抽格 (在池 · 随机挑的表达式有值 · 窗口在块内) 出图
  const auto sample = [&](const ChunkView &cv, size_t N) {
    const int T = cv.blk.s.T, A = cv.blk.s.A;
    std::vector<size_t> es;
    for (size_t i = 0; i < s.features.size(); ++i)
      if (cv.feature_pl[i])
        es.push_back(i);
    if (es.empty())
      return;
    const uint8_t *gate = cv.blk.y.gate;
    const Price price(cv.blk, cv.bm, cfg.bars, env.ctx->open);
    std::uniform_int_distribution<int> pt(cv.t_lo, cv.t_hi - 1), pa(0, A - 1);
    std::uniform_int_distribution<size_t> pe(0, es.size() - 1);
    for (const double key : top_keys(N, kCharts, rng)) {
      if (!picks.want(key))
        break;
      for (int tries = 0; tries < 64; ++tries) {
        const int t = pt(rng), a = pa(rng);
        const size_t i = es[pe(rng)], k = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
        const factor::HostPlane &pl = *cv.feature_pl[i];
        if (!gate[k] || !pl.m[k] || !std::isfinite(pl.v[k]) || t < span || t + 2 * span > T)
          continue;
        const Win w(a, t - span, t + 2 * span);
        Lines L;
        add_price(L, price, w, t);
        add_amount(L, price, w);
        for (const size_t j : es)
          add_expr(L, "E" + std::to_string(j + 1), *cv.feature_pl[j], w, A);
        const int u = cv.u0 + t - cv.t_lo;
        picks.put({.key = key,
                   .u = u,
                   .head = "`" + data::fund::asset_axis().code(cv.job.dm.rs.axis.global(static_cast<size_t>(a))) + "` " + when_of(cv, env, u) + " · 选点 E" + std::to_string(i + 1) + " = " + text::num(pl.v[k]),
                   .lines = L.done()});
        break;
      }
    }
  };
  alpha::factors::Lease F(bay.flow);
  if (!F)
    return {};
  Stream stream(F, env, cfg);
  if (!stream.run([&](const ChunkView &cv) { sample(cv, s.chunk(cv, F)); }))
    return fail(stream.err);
  auto res = std::make_shared<ViewRes>();
  ViewRes &R = *res;
  R.mode = Mode::ViewFeature;
  tensor_part(R.pg, stream, s, cut);
  R.pg.h3("表达式").bullets(s.expr_items());
  for (const Term &it : s.exprs) {
    if (!it.spec.err.empty()) {
      R.keys.push_back(it.tag + " " + it.spec.raw + ": 没算成");
      continue;
    }
    const VarParts v = var_of(it);
    const char *where = !std::isfinite(v.asset) ? "" : v.asset >= v.day && v.asset >= v.intra ? "资产间"
                                                   : v.day >= v.intra                         ? "日间"
                                                                                              : "日内";
    const double share = std::max({v.asset, v.day, v.intra}), zero = it.acc.n_valid ? static_cast<double>(it.acc.n_zero) / static_cast<double>(it.acc.n_valid) : 0.0;
    R.keys.push_back(it.tag + " " + it.spec.raw + ": " + cat2_of(it.acc) + " · 有效 " + text::pct(it.acc.n_total ? static_cast<double>(it.acc.n_valid) / static_cast<double>(it.acc.n_total) : kNaN) +
                     (zero >= kZeroNote ? " · 零值 " + fmt("%.1f%%", zero * 100.0) : std::string()) +
                     (std::isfinite(share) ? std::string(" · 方差主要在") + where + " (" + text::pct(share) + ")" : std::string()));
  }
  R.dists = s.dists();
  dist_parts(R.pg, s);
  structure_parts(R.pg, s, stream.dates(), R);
  R.pg.h4("例图").bullets({how_of({"随机抽 " + std::to_string(kCharts) + " 格 (在池且有值; 每格先随机挑一个表达式, 即头行的 选点; 同一组表达式恒抽同一批, 换了式子换一批), 按时间排; 只供对着盘面看表达式在刻画什么, 不代表整体",
                                   "窗口 = 选点前 h + 后 2h 行 (h = 本会话持有期的行数, 至少 " + std::to_string(kChartCols / 3) + " 行), 选点在窗口 1/3 处; 至多 " + std::to_string(kChartCols) +
                                       " 列, 宽了每列并几行 (价取列末, 成交额求和, 表达式取列内均值)",
                                   price_rule("选点行"), "细线一列一字: 成交额 ▁ → █ = 窗口内秩 · 各表达式 ▁ → █ = 窗口内 min ~ max (写在右侧)",
                                   seg > 1 ? "代码 / 日期交 view_stock {code, date} 看那一天" : "代码 / 日期交 view_stock {code, from, to}"}),
                           read_of({"选点前后价 / 成交额的共同形态 = 表达式在刻画的行为", "表达式线跟着价同步拐 = 价的影子", "选点处表达式线孤峰 = 一过性的事件"})});
  const std::vector<Chart> cs = picks.by_time();
  if (cs.empty())
    R.pg.line("没有可画的格 (在池有值的格窗口都出了评估期)");
  for (size_t k = 0; k < cs.size(); ++k) {
    std::vector<std::string> v{"#" + std::to_string(k + 1) + " " + cs[k].head};
    v.insert(v.end(), cs[k].lines.begin(), cs[k].lines.end());
    R.pg.lines(std::move(v));
  }
  R.title = "特征 " + std::to_string(s.exprs.size()) + " 个表达式 · " + std::to_string(stream.job.days()) + " 日";
  return res;
}

} // namespace

} // namespace view

ResPtr run_view(const Call &c, Bay &bay) {
  std::string err;
  stream::Window win;
  if (!stream::window_of(c, win, err))
    return fail(err, "from / to 写法不对");
  if (std::ranges::none_of(bay.env.ctx->days, [&](int d) { return d >= win.ymd0 && d <= win.ymd1; }))
    return fail("from / to: " + win.text() + " 里没有评估期 (" + base::dash(bay.env.ctx->first) + " ~ " + base::dash(bay.env.ctx->last) + ") 的交易日; 在评估期里取一段", "from / to 不在评估期里");
  bay.env.factor_scope.clip0 = win.ymd0, bay.env.factor_scope.clip1 = win.ymd1;
  return c.str("factor").empty() ? view::view_feature(c, bay, win.given()) : view::view_factor(c, bay, win.given());
}

template <>
Draw sample<Mode::ViewFeature>(Feed &p) {
  std::vector<std::string> xs = p.grid();
  json ex = json::array({xs.empty() ? p.leaf() : p.one(xs), p.sub()});
  if (const std::string d = p.coarse(); !d.empty())
    ex.push_back(d);
  json j = {{"exprs", std::move(ex)}};
  if (p.coin(0.5) && !p.ctx.days.empty())
    j["from"] = base::dash(p.ctx.days[p.ctx.days.size() / 4]);
  return {.tool = Tool::View, .args = std::move(j)};
}

template <>
Draw sample<Mode::ViewFactor>(Feed &p) {
  json ex = json::array();
  for (const std::string &x : p.leaves(1))
    ex.push_back(x);
  if (const std::string d = p.coarse(); !d.empty())
    ex.push_back(d);
  json j = {{"factor", p.factor()}, {"exprs", std::move(ex)}};
  if (p.coin(0.5) && !p.ctx.days.empty())
    j["from"] = base::dash(p.ctx.days[p.ctx.days.size() / 4]);
  return {.tool = Tool::View, .args = std::move(j)};
}

template <>
Draw sample<Mode::ViewFail>(Feed &p) { return {.tool = Tool::View, .args = {{"factor", "CsRank(bar." + p.ctx.grid + ".nonexist)"}}}; }

} // namespace agent
