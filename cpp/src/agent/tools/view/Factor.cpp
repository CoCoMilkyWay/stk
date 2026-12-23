// view 的因子模式 (与特征模式对仗: 扫描 → 收尾 → 各节): 因子作业一趟 Eval (分块; 全部持有期, 与 Run 同一份 EvalStat / 调仓缓冲 + 本持有期的超额日净值 + 逐行 rIC)
//   + 流式观察核一趟 FactorScan (本持有期: 分布 / 时段与月份 / 尾部 / 对照 / 两端持仓 / 例图)
//   → 表达式 / 总览 / 分布 / 收益 (期限 · 尾部 · 时间) / 对照 (参照) / 持仓 (总体 · 盘面标签 · 开仓前后 · 调仓 · 例图) → 版式; 各节自带折叠的那一行
#include "agent/base/Config.hpp"
#include "agent/tools/view/Chart.hpp"
#include "agent/tools/view/Scan.hpp"
#include "agent/tools/view/View.hpp"

#include "lib/factor/stat/Book.hpp"
#include "lib/math/fit/Lsq.hpp"

#include <functional>
#include <random>

namespace agent::view {

namespace {

namespace st = factor::stat;
using text::bp2;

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

double cluster_se(const math::MeanSd &all, const std::map<int, math::MeanSd> &by) {
  if (all.n < 2)
    return kNaN;
  const double m = all.mean();
  double v = 0.0;
  for (const auto &[d, x] : by)
    v += (x.sum - static_cast<double>(x.n) * m) * (x.sum - static_cast<double>(x.n) * m);
  return by.size() >= 2 ? std::sqrt(v) / static_cast<double>(all.n) : kNaN;
}

// 累计对数的界: 近 0 写 0
std::string cum3(double x) { return std::fabs(x) < 5e-4 ? std::string("0") : text::fmt("%+.3f", x); }
// 金额段: 万元整亿写亿
std::string amount_text(int wan) { return wan >= 10000 && wan % 10000 == 0 ? std::to_string(wan / 10000) + " 亿" : base::thou(wan) + " 万"; }
// 要点里的时段名: 竞价段只写 "竞价"
std::string part_short(const Slot &p) { return p.k0 == 0 && p.k1 > 0 && p.name.ends_with("竞价") ? std::string("竞价") : p.name; }
// 缓冲本的写法: 持仓率 · N
std::string book_name(int r, int n) { return "前 " + text::fmt("%g%%", st::kBufRatios[r] * 100) + " · N " + text::fmt("%g", st::buf_n(n)); }
using text::plain;

// 要点的影子 / 条件只看 |rIC| 过此数的 (rIC ≈ 0 时掉了几成 / 差几倍都没有意义)
constexpr double kRicFloor = 0.005;
constexpr int kMonthDays = 10;
constexpr size_t kEndCells = 100;
std::string held_n(double x) { return x < 1.0 ? text::fmt("%.1f", x) : text::fmt("%.0f", x); }

// 盘面标签 (持仓节列这几类)
constexpr Tag kShowTags[] = {Tag::NearUp, Tag::NearDn, Tag::Up, Tag::Down, Tag::High, Tag::Low, Tag::Surge};

struct CellRec {
  int a, u;
  float ex;
  uint32_t mk;
};
struct EvRec {
  int d0;
  std::array<float, 8> v;
};

// ============================================================================
// 1) 因子作业: 全部持有期的 EvalStat (与 Run 同一份) + 本持有期的超额日净值线 + 逐行 rIC → 期限表
// ============================================================================
// 一个持有期在期限表里的一行: 多空本 ⇄ 缓冲多头 (净年化最高的有效本) 各一份账目; 统计行 < 3 的不评
struct Horizon {
  const st::HoldStat *x = nullptr;
  st::Pnl ls, buf;
  int br = -1, bn = -1; // 缓冲多头的本 (br < 0 = 无有效本)
};

struct Eval {
  alpha::factors::EvalStat est;
  std::vector<base::Ymd> dates;             // 评估期交易日
  std::vector<float> ls;                    // [日] 本持有期整组超额 LS 的日收益 (毛)
  Acc ric;                                  // 本持有期的逐行 rIC
  const st::HoldStat *H = nullptr;          // 本持有期的统计 (空 = 没有)
  std::array<Horizon, rule::kHoldCount> hs; // 各持有期
  int best_h = -1, best_b = -1;             // 年化最高的多空 / 缓冲多头所在持有期
};

// 没成 = 坏因写进 why
alpha::factors::Rc eval_of(alpha::factors::Lease &F, const ViewEnv &env, const FactorSpec &factor, Eval &ev, std::string &why) {
  const alpha::factors::FactorRef f0{factor.e.canon, factor.frame, st::Ret::Excess};
  alpha::factors::ForestPass<alpha::factors::DayProbes> fp(env.fsc, env.fsc.ft->y.holds, alpha::factors::Roots(*env.fsc.ft, std::span(&f0, 1)), [&](alpha::factors::DayProbes &q) {
    q.at<alpha::factors::NavP>().only = env.ctx->hold;
    q.at<alpha::factors::IcPdfP>().land = true;
  });
  alpha::factors::Job job;
  const alpha::factors::Rc rc = alpha::factors::eval_job(F, env.fsc, fp, job);
  if (rc != alpha::factors::Rc::Ok) {
    why = fp.why(0, rc, job);
    return rc;
  }
  fp.fill(0, job, ev.est);
  ev.dates = job.dm.stat_dates();
  if (!(ev.H = ev.est.find_hold(env.ctx->hold)))
    return rc;
  const alpha::factors::DayProbes &q = fp.probes(0);
  const alpha::factors::LedgerLines &nav = q.at<alpha::factors::NavP>().out; // [kNavExcess][日] 本持有期的超额线
  assert(nav.P > 0 && static_cast<size_t>(nav.P) == ev.dates.size() && "有统计即有日净值");
  const float *ls = nav.at(alpha::factors::kNavLayers); // 超额线序: 整组超额 LS 紧随超额分层
  ev.ls.assign(ls, ls + nav.P);
  const int T = job.rows();
  const float *rr = q.at<alpha::factors::IcPdfP>().line.data() + static_cast<size_t>(ev.H - ev.est.hold) * static_cast<size_t>(T); // [hd][评估期行]
  for (int t = 0; t < T; ++t) {
    ++ev.ric.n_total;
    if (ev.ric.add(rr[t]))
      ev.ric.smp.push_back(rr[t]);
  }
  const rule::Fee &fee = env.ctx->fee;
  const rule::AmountId amount = env.ctx->cost.amount;
  for (int h = 0; h < rule::kHoldCount; ++h) {
    Horizon &m = ev.hs[static_cast<size_t>(h)];
    const st::HoldStat *x = ev.est.find_hold(static_cast<rule::HoldId>(h));
    if (!x || x->n < 3)
      continue;
    m.x = x, m.ls = st::pnl(*x, st::ls_period(*x), ev.est.turn_of(*x).lv[0], amount, fee);
    const alpha::factors::BufStat &bs = ev.est.buf_of(*x);
    for (int r = 0; r < st::kBufRowN; ++r)
      for (int n = 0; n < st::kBufs; ++n)
        if (const st::Pnl b = st::pnl(*x, st::per_period(*x, bs.ret[r][n]), bs.flow[r][n], amount, fee); bs.hold[r][n] >= alpha::factors::kBufMinHold && (m.br < 0 || b.ann() > m.buf.ann()))
          m.br = r, m.bn = n, m.buf = b;
    if (ev.best_h < 0 || m.ls.ann() > ev.hs[static_cast<size_t>(ev.best_h)].ls.ann())
      ev.best_h = h;
    if (m.br >= 0 && (ev.best_b < 0 || m.buf.ann() > ev.hs[static_cast<size_t>(ev.best_b)].buf.ann()))
      ev.best_b = h;
  }
  return rc;
}

// ============================================================================
// 2) 流式观察核 (本持有期): 根的输入 + exprs 的分布 (Scan) · 时段 / 月份 / 尾部 · 对照 · 两端持仓 · 例图
// ============================================================================
// 对照的累加 (抽样行; 线程内各一份, 块后并起)
struct Contrast {
  math::MeanSd fric, r2, rric;                                // 同抽的因子 rIC / 全部一起扣的 R² / 全部一起剥后 rIC
  std::vector<math::MeanSd> corr, bric, sric;                 // [参照] 与因子 ρ / 自身 rIC / 剥后 rIC
  std::vector<std::array<math::MeanSd, 3>> third, top3, bot3; // [参照][三等分] rIC / G20 端每期超额 / G1 端每期超额
  st::Sum orig, rest;                                         // 剥前 / 全部一起剥后的近似分层
  explicit Contrast(size_t M = 0) : corr(M), bric(M), sric(M), third(M), top3(M), bot3(M) {}
  void merge(const Contrast &q) {
    fric.merge(q.fric), r2.merge(q.r2), rric.merge(q.rric), orig.merge(q.orig), rest.merge(q.rest);
    for (size_t j = 0; j < corr.size(); ++j) {
      corr[j].merge(q.corr[j]), bric[j].merge(q.bric[j]), sric[j].merge(q.sric[j]);
      for (size_t th = 0; th < 3; ++th)
        third[j][th].merge(q.third[j][th]), top3[j][th].merge(q.top3[j][th]), bot3[j][th].merge(q.bot3[j][th]);
    }
  }
};

std::vector<std::string> inputs_of(const FactorSpec &factor, const std::vector<std::string> &exprs) {
  std::vector<std::string> v{fx::to_str(factor.e, factor.e.root().args[0])};
  v.insert(v.end(), exprs.begin(), exprs.end());
  return v;
}

struct FactorScan {
  const ViewEnv &env;
  const Eval &ev;
  const FactorSpec &factor;
  const std::string cut; // 截取用的参数 (空 = 不截)
  const int seg;
  Scan s; // 根的输入 + exprs
  // 时段 / 月份
  std::vector<Slot> ps;
  std::vector<int> pr;
  st::Sum all;
  std::vector<st::Sum> by_tod;
  std::map<int, st::Sum> by_month;
  // 对照: exprs + 内置参照
  std::vector<std::string> b_names;
  std::vector<int> ret_lags;
  std::vector<size_t> refs; // 进对照的 exprs (s.features 下标)
  std::vector<std::string> names;
  const int lag; // 对照行往前要够: 近 30 行 / 前 5 日 (日层前 20 日)
  Contrast ct;
  // 持仓: 两端真持有的格 + 段首事件 (开仓前后的时点) + 池内格的盘面标签 (抽样)
  std::array<std::vector<CellRec>, 2> cells;
  std::array<std::vector<EvRec>, 2> evs;
  const int hold_rows;
  std::vector<std::pair<std::string, int>> pts;
  std::array<size_t, kTagCount> base_tags{};
  size_t nb = 0;
  std::mt19937_64 rng{7};
  // 例图的持仓口径: 本会话的缓冲多头 (没有有效本取 前 5% · N 0 = G20) 逐票滞回; 目标段长按该本的年换手
  const Horizon &me;
  const int cr, cn;
  const double cturn;
  const HoldBook hb;
  const int strong;
  std::array<Picks, 2> picks{Picks{kCharts / 2}, Picks{kCharts / 2}};
  std::array<size_t, 2> n_seg{};
  const uint64_t salt;
  // 收尾 (settle): 各节共用的量与判断
  double mono = 0, med = 0, ric = 0;
  st::Pnl ls;                 // 多空本的每期账目 (会话口径段)
  std::vector<double> groups; // 20 组每期超额
  double sg = 1.0;            // 判断方向: 非候选名 (按原样排序) 的 mono < 0 时各门槛反向判
  std::string weak;           // mono 远弱于全期的时段
  std::vector<std::pair<int, const st::Sum *>> months;
  std::vector<int> tails; // 两端每行只数与上一截不同的截
  double t2 = 0, t3 = 0;  // 次极端 / 最极端一截的毛多空

  FactorScan(const ViewEnv &env, const Eval &ev, const FactorSpec &factor, const std::vector<std::string> &exprs, std::string cut);
  StreamCfg cfg();
  void chunk(const ChunkView &cv, alpha::factors::Lease &F);
  void settle();
  double tail_ls(int j) const { return (all.tail_of(0, j) - all.tail_of(1, j)) / 2; }
  bool split(size_t j) const; // 条件: 参照 j 的三等分高 / 低 rIC 差 2 倍
  void overview(ViewRes &R) const;
  void returns(ViewRes &R) const;
  void contrast(ViewRes &R) const;
  void holdings(ViewRes &R) const;
};

FactorScan::FactorScan(const ViewEnv &e, const Eval &v, const FactorSpec &f, const std::vector<std::string> &exprs, std::string c)
    : env(e), ev(v), factor(f), cut(std::move(c)), seg(e.fsc.ft->seg), s(e, true, inputs_of(f, exprs)), ps(parts_of(seg, e.ctx->open, e.ctx->clock)), pr(part_of_row(ps, seg)), by_tod(ps.size()),
      lag(seg > 1 ? std::max(6 * seg, 31) : 21), hold_rows(hold_on(e.ctx->hold, factor::geo_of(seg)).h), me(v.hs[static_cast<size_t>(e.ctx->hold)]),
      cr(me.br >= 0 ? me.br : static_cast<int>(std::ranges::find(st::kBufRatios, 0.05) - std::begin(st::kBufRatios))), cn(me.br >= 0 ? me.bn : 0),
      cturn(st::turn_ann(*v.H, v.est.buf_of(*v.H).flow[cr][cn])), hb(cr, cn, cturn, seg), strong(st::rank_thr(1.0 - kChartTail)), salt(seed_of(f.e.canon)) {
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
  mono = H.mono, med = ev.est.roll_of(H).med, ric = H.ric.mean;
  ls = st::pnl(H, st::ls_period(H), ev.est.turn_of(H).lv[0], env.ctx->cost.amount, env.ctx->fee);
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
  // 持仓段: 同一资产按行排
  for (std::vector<CellRec> &cs : cells)
    std::sort(cs.begin(), cs.end(), [](const CellRec &x, const CellRec &y) { return x.a != y.a ? x.a < y.a : x.u < y.u; });
}

bool FactorScan::split(size_t j) const {
  const double lo = ct.third[j][0].mean(), hi = ct.third[j][2].mean(), big = std::max(std::fabs(lo), std::fabs(hi));
  return std::isfinite(lo) && std::isfinite(hi) && big >= kRicFloor && std::min(std::fabs(lo), std::fabs(hi)) * 2 < big;
}

// ============================================================================
// 3) 各节
// ============================================================================
// ---- 总览: 覆盖 · 20 组 · LS 累计 · 成本按金额段 · 要点 + 逐行 rIC 的分布 ----
void FactorScan::overview(ViewRes &R) const {
  const st::HoldStat &H = *ev.H;
  const rule::TurnFlow &f = ev.est.turn_of(H).lv[0];
  const std::vector<double> &g = groups;
  R.groups = g;
  double mid = 0.0;
  for (int k = 5; k < 15; ++k)
    mid += g[static_cast<size_t>(k)] / 10.0;
  // LS 累计 (净, 对数): 日收益 − 日均成本 (与 Inspect 净线同: 毛 − 均摊换手成本)
  const double day_cost = ls.cost * ls.ppy / rule::kDaysPerYear;
  double lc = 0.0, peak = 0.0, dd = 0.0;
  int dd0 = 0, dd1 = 0, pk = 0;
  std::map<int, double> month_end;
  for (int d = 0; d < static_cast<int>(ev.ls.size()); ++d) {
    lc += std::log1p(static_cast<double>(ev.ls[static_cast<size_t>(d)]) - day_cost);
    R.ls.push_back(lc), R.ls_ticks.push_back(base::dash(ev.dates[static_cast<size_t>(d)]));
    month_end[ev.dates[static_cast<size_t>(d)] / 100] = lc;
    if (lc > peak)
      peak = lc, pk = d;
    if (lc - peak < dd)
      dd = lc - peak, dd0 = pk, dd1 = d;
  }
  std::vector<double> mcum;
  for (const auto &[m, v] : month_end)
    mcum.push_back(v);
  std::string costs;
  for (int a = 0; a < rule::kAmtCount; ++a) {
    const rule::AmountId id = static_cast<rule::AmountId>(a);
    const st::Pnl p = st::pnl(H, ls.gross, f, id, env.ctx->fee);
    costs += (costs.empty() ? "" : " · ") + amount_text(amount_wan(id)) + " " + text::ubp2(p.cost) + "bp → " + (costs.empty() ? "净多空 " : "") + bp2(p.net()) + "bp";
  }
  // 要点; 候选名已定向, 不随 (本段) mono 的号反判
  const char *lower = sg > 0 ? "低" : "高";
  std::vector<Item> notes;
  if (seg > 1 && !weak.empty())
    notes.emplace_back("时段: " + weak + ", 远" + lower + "于全期 " + text::f2(mono) + " (收益 · 时间)");
  std::vector<double> m_mono;
  for (const auto &[m, x] : months)
    if (x->ok())
      m_mono.push_back(x->mono());
  std::vector<double> m_sort = m_mono;
  const double m_mid = m_mono.empty() ? kNaN : math::median(m_sort);
  std::vector<std::pair<double, int>> bad_m;
  for (const auto &[m, x] : months)
    if (x->ok() && sg * (m_mid - x->mono()) > 0.3)
      bad_m.emplace_back(sg * x->mono(), m);
  std::sort(bad_m.begin(), bad_m.end());
  if (!bad_m.empty()) {
    std::vector<std::string> worst;
    for (size_t i = 0; i < std::min<size_t>(4, bad_m.size()); ++i)
      worst.push_back(base::dash_ym(bad_m[i].second) + " " + text::f2(sg * bad_m[i].first));
    notes.emplace_back("月份: " + std::to_string(bad_m.size()) + " / " + std::to_string(m_mono.size()) + " 个月 mono 比各月中位 " + text::f2(m_mid) + " " + lower + " 0.3 以上, 最差 " + base::str::join(worst, " · ") +
                       (bad_m.size() > 4 ? " …" : "") + " (收益 · 时间)");
  }
  if (sg * t3 < sg * t2)
    notes.emplace_back("尾部: 最极端一截毛多空 " + bp2(t3) + "bp 比上一截 " + bp2(t2) + "bp 回落 (收益 · 尾部)");
  for (size_t j = 0; j < names.size(); ++j) {
    if (ct.fric.n && std::fabs(ct.fric.mean()) >= kRicFloor && ct.sric[j].mean() / ct.fric.mean() < 0.7)
      notes.emplace_back("影子: " + names[j] + " 剥后 rIC " + text::r3(ct.fric.mean()) + " → " + text::r3(ct.sric[j].mean()) + ", 掉 " + text::pct(1.0 - ct.sric[j].mean() / ct.fric.mean()) + " (对照 · 参照)");
    if (split(j))
      notes.emplace_back("条件: " + names[j] + " 低 1/3 rIC " + text::r3(ct.third[j][0].mean()) + ", 高 1/3 " + text::r3(ct.third[j][2].mean()) + " (对照 · 参照)");
  }
  if (ls.gross > 0 && (ls.cost > 0.5 * ls.gross || ls.net() <= 0))
    notes.emplace_back("成本: 成本吃掉毛多空的 " + text::pct(ls.cost / ls.gross) + " (收益 · 期限)");
  if (notes.empty())
    notes.emplace_back("无");
  const std::string ric6 = stats6(ev.ric, text::r3);
  R.pg.h3("总览")
      .bullets({how_of({"每期 = 一行建的那批仓从开仓到平仓", "超额 = 减同一行的池内均值, 毛多空 = (G20 − G1) / 2", "有值 = 有值格 / 在池格, 可秩 = 可秩格 / 有值格 (并列不超一组)",
                        "触发 = 有仓行 / 可评行, 利用 = 每端只数 / 满仓只数", "要点只列过门槛的现象, 每条指向出处",
                        "门槛: 时段 mono 比全期低 0.3 · 月份 mono 比各月中位低 0.3 · 尾部最极端一截回落 · 只剥某参照 rIC 掉 30% · 三等分高 / 低 rIC 差 2 倍 · 成本占毛多空 50%",
                        "影子 / 条件只看 |rIC| ≥ " + text::num(kRicFloor) + " 的 (rIC ≈ 0 时比例无意义)", "非候选名 (按原样排序) 的 mono < 0 时各门槛按反向判: 更负 = 更强; 候选名已定向, 不反判"}),
                read_of({"中段偏离 0 = 只有两端有用", "逐行 rIC 的 median ≪ mean = 靠少数行撑着", "可秩 / 利用远低于 100% = 并列多或建不满仓, 分组不可信"}),
                "覆盖: 有值 " + text::pct(ev.est.valid_pct / 100.0) + " · 可秩 " + text::pct(ev.est.rank_pct / 100.0) + " · 触发 " + text::pct(st::trigger_of(H)) + " · 利用 " + text::pct(st::util_of(H)),
                "20 组每期超额 G1 → G20 " + text::bars(g) + " [G1 " + bp2(g.front()) + ", G20 " + bp2(g.back()) + "] · 中段 G6–G15 均值 " + bp2(mid) + "bp",
                "LS 累计 (净, 对数) " + base::dash_ym(ev.dates.front() / 100) + " → " + base::dash_ym(ev.dates.back() / 100) + " " + text::bars(mcum) + " [" + cum3(*std::ranges::min_element(mcum)) + ", " +
                    cum3(*std::ranges::max_element(mcum)) + "] · 最大回撤 " + text::fmt("%.1f%%", (std::exp(dd) - 1.0) * 100.0) +
                    (dd < 0 ? " (" + base::dash(ev.dates[static_cast<size_t>(dd0)]) + " ~ " + base::dash(ev.dates[static_cast<size_t>(dd1)]) + ")" : std::string()),
                "成本按金额段 (每期): " + costs, nest("要点", std::move(notes))})
      .table({{"分布", "min,-1std,mean,median,+1std,max", "dist(pdf)"}, {{"逐行 rIC", ric6, pdf(ev.ric, false)}}})
      .plot(0)
      .plot(1);
}

// ---- 收益: 期限 · 尾部 · 时间; 折叠 = 收益一行 + 弱处一行 ----
void FactorScan::returns(ViewRes &R) const {
  Page &pg = R.pg;
  const st::HoldStat &H = *ev.H;
  const std::vector<double> &g = groups;
  const std::string level = env.ctx->level;
  // 算不出统计的提醒: 有统计的行太少 / 每端只数太少 (因子本身的原因, 照给收益)
  pg.h3("收益");
  std::vector<Item> warn;
  if (const double okr = H.n_all ? static_cast<double>(H.n) / static_cast<double>(H.n_all) : 0.0; okr < kOkRows)
    warn.emplace_back("提醒: 有统计的行 " + base::thou(H.n) + " / 共 " + base::thou(H.n_all) + " 行 (截面上取值并列太多或有值格太少, 多数行分不出 20 组)");
  if (H.end_n < kEndMin && H.cap >= kEndMin)
    warn.emplace_back("提醒: 每端每行平均 " + held_n(H.end_n) + " 只 (满仓 " + text::fmt("%.0f", H.cap) + " 只, < " + std::to_string(kEndMin) + "), 并列多或建不满, 分组的数噪声大");
  if (!warn.empty())
    pg.bullets(std::move(warn));
  pg.h4("期限").bullets({how_of({"同一因子换持有期重算", "持有期: Nm = N 分钟后同价点平; close = 当日收盘撮合平; T+1开 = 次日开盘撮合平; T+N = N 日后同一行平",
                                 "close / T+1开 整开整平从不交接, 成本按两侧撮合价算", "因子层 (" + level + ") 上不成立的持有期 (短于或不整除行长) 不列; 统计不足 3 行的写 —",
                                 "中位 mono = 滚动窗 (评估期 / " + std::to_string(st::kRollParts) + ") mono 的中位, Search 打分用, 全期 mono 门槛用", "rAC = 因子秩隔一个持有期的截面自相关",
                                 "两条线: 多空 = ½ (G20 做多 − G1 做多), 两本各半资金; 缓冲多头 = 该持有期调仓缓冲 (持仓 · 调仓) 里净多头最高的一本 (日均持仓 ≥ " +
                                     text::num(alpha::factors::kBufMinHold) + " 只), 写成 持仓率 · N",
                                 "每期格 = 毛 − 成本 = 净 (bp, 成本金额段 " + amount_name(env.ctx->cost.amount) + "); 年化 = 每期净 × 每年期数; 年换手 = 单边倍数 (多空 = 两端均)", "SR = 多空日净值 Sharpe, β = 多空对市场",
                                 "每期数随持有期变长自然变大, 不同持有期按年化比", "本会话 = 会话作用域的持有期, 其余各节都按它算", "* = 该列年化最高"}),
                         read_of({"* 所在 = 收益到位的节奏", "* 不在本会话 = 信号节奏与持有期不配, 调表达式的平滑窗口", "短期限净为负 = 换手吃光", "长期限 mono 回落 = 信号衰减",
                                  "rAC 低 = 成员换得快, 换手高", "β 偏离 0 = 多空带了市场方向", "缓冲多头远好于多空 = 收益在头部, 或缓冲省下的成本多"})});
  const auto per = [](const st::Pnl &p) { return Cell(bp2(p.gross) + " − " + text::ubp2(p.cost) + " = " + bp2(p.net()), p.net()); };
  Tab tt{{"持有期", "mono", "中位 mono", "rIC", "rICIR", "rAC", "多空 每期 bp", "多空 年化", "多空 SR", "多空 β", "多空 年换手", "缓冲多头 本", "缓冲多头 每期 bp", "缓冲多头 年化",
          "缓冲多头 年换手"},
         {}};
  for (int h = 0; h < rule::kHoldCount; ++h) {
    const rule::HoldId id = static_cast<rule::HoldId>(h);
    const Horizon &m = ev.hs[static_cast<size_t>(h)];
    if (!hold_ok(id, factor::geo_of(seg)))
      continue;
    if (!m.x) {
      tt.rows.push_back({hold_name(id), "—", "—", "—", "—", "—", "—", "—", "—", "—", "—", "—", "—", "—", "—"});
      continue;
    }
    const st::HoldStat &x = *m.x;
    std::string label = hold_cell(id, seg);
    if (id == env.ctx->hold)
      label.insert(label.size() - 1, ", 本会话");
    std::vector<Cell> row{label, Cell(text::r3(x.mono), x.mono), Cell(text::r3(ev.est.roll_of(x).med), ev.est.roll_of(x).med), Cell(text::r4(x.ric.mean), x.ric.mean), text::f2(x.ric.ir), text::f2(x.rac.mean),
                          per(m.ls), Cell((h == ev.best_h ? "*" : "") + text::chg1(m.ls.ann()), m.ls.ann()), Cell(text::fmt("%+.1f", x.sharpe), x.sharpe), text::fmt("%+.2f", x.beta),
                          base::thou(m.ls.turn())};
    if (m.br < 0)
      row.insert(row.end(), {"— (没有日均持仓 ≥ " + text::num(alpha::factors::kBufMinHold) + " 只的本)", "—", "—", "—"});
    else
      row.insert(row.end(), {book_name(m.br, m.bn), per(m.buf), Cell((h == ev.best_b ? "*" : "") + text::chg1(m.buf.ann()), m.buf.ann()), base::thou(m.buf.turn())});
    tt.rows.push_back(std::move(row));
  }
  pg.table(std::move(tt));
  // 尾部
  Tab tl{{"截取", "占截面", "每端每行只数", "G20 端每期超额 bp", "G1 端每期超额 bp", "毛多空 bp"},
         {{"整组", text::fmt("%g%%", 100.0 / kGroups), held_n(H.end_n), Cell(bp2(g.back()), g.back()), Cell(bp2(g.front()), g.front()), Cell(bp2(ls.gross), ls.gross)}}};
  for (const int j : tails) {
    const double fr = st::tail_frac(j), a0 = all.tail_of(0, j), a1 = all.tail_of(1, j);
    tl.rows.push_back({"组内最极端 " + text::fmt("%g%%", fr * 100), text::fmt("%g%%", fr * 100.0 / kGroups), held_n(all.tail_held(0, j)), Cell(bp2(a0), a0), Cell(bp2(a1), a1), Cell(bp2(tail_ls(j)), tail_ls(j))});
  }
  pg.h4("尾部").bullets({how_of({"两端组内按池内秩再截更极端的一截", "两端每行只数都与上一截相同的截不列 (落在同几只票上)"}), read_of({"越极端越强 = 信号在极值", "最极端一截回落 = 极值处是噪声", "随截取不单调 = 极值处不稳, 收益别指望尾部"})}).table(std::move(tl));
  // 时间
  std::vector<double> mm;
  std::vector<std::string> neg;
  for (const auto &[m, x] : months) {
    mm.push_back(x->mono());
    if (sg * x->mono() < 0)
      neg.push_back(base::dash_ym(m));
  }
  assert(!months.empty() && "有统计即有行");
  std::vector<double> mm_s = mm;
  const std::string rev = sg > 0 ? "mono < 0" : "mono > 0 (与全期反号)";
  std::vector<Item> how{seg > 1 ? "日内按时段 (行的覆盖段; 每段 " + std::to_string(part_rows(seg, env.ctx->open)) + " 行, 竞价 " + std::to_string(env.ctx->open) + " 行; 日数见评估张量), 跨日按月"
                                : std::string("日层只按月, 不切日内时段"),
                        "各月每月一字; 交易日不足 " + std::to_string(kMonthDays) + " 日的月 (首尾残月) 不计"};
  if (factor.frame == st::Frame::Ts)
    how.emplace_back("端组占用 = G20 / G1 各自每行平均只数占全池之比, 均匀 = " + text::pct(1.0 / kGroups) + (seg > 1 ? " (时段表一列)" : ""));
  std::vector<Item> tb{how_of(std::move(how)), read_of({"某时段 mono 低 = 该段失效", "与因子方向反号的月份 (下面列出) 连成片 = 只在部分行情成立"}),
                       "各月 mono " + base::dash_ym(months.front().first) + " → " + base::dash_ym(months.back().first) + " " + text::bars(mm, mm.size()) + " · 各月 mono 的中位 " + text::r3(math::median(mm_s)) + " · " + rev +
                           " 的月份 " + std::to_string(neg.size()) + " 个" + (neg.empty() ? "" : " (" + base::str::join(neg, " · ") + ")")};
  const auto occupy = [](const st::Sum &x) {
    if (!x.ok() || x.h.cap <= 0)
      return std::string("—");
    const double pool = x.h.cap / x.ok() * kGroups;
    return text::pct(x.held(kG20) / pool) + " / " + text::pct(x.held(kG1) / pool);
  };
  if (seg == 1 && factor.frame == st::Frame::Ts)
    tb.emplace_back("端组占用 G20 / G1: " + occupy(all));
  pg.h4("时间").bullets(std::move(tb));
  if (seg > 1) {
    Tab tp{{"时段", "mono", "毛多空 bp", "rIC", "20 组 G1 → G20"}, {}};
    if (factor.frame == st::Frame::Ts)
      tp.head.push_back("端组占用 G20 / G1");
    for (size_t i = 0; i < ps.size(); ++i) {
      const st::Sum &x = by_tod[i];
      std::vector<Cell> row{ps[i].name, Cell(text::r3(x.mono()), x.mono()), Cell(bp2(x.ls_of()), x.ls_of()), Cell(text::r4(x.ric_mean()), x.ric_mean()), x.ok() ? text::bars(groups_of(x)) : "—"};
      if (factor.frame == st::Frame::Ts)
        row.emplace_back(occupy(x));
      tp.rows.push_back(std::move(row));
    }
    pg.table(std::move(tp));
  }
  // 折叠
  const double tf = st::tail_frac(tails.back());
  std::vector<double> chain{ls.gross}; // 整组 → 各截 的毛多空
  for (const int j : tails)
    chain.push_back(tail_ls(j));
  const bool stronger = sg > 0 ? std::ranges::is_sorted(chain) : std::ranges::is_sorted(chain, std::ranges::greater{});
  const char *tail_kind = stronger ? "越极端越强" : sg * t3 < sg * t2 ? "最极端一截回落"
                                                                      : "随截取不单调";
  R.keys.push_back("收益: 全期 mono " + text::r3(mono) + " · 中位 mono " + text::r3(med) + " · rIC " + text::r4(ric) + " · rAC " + text::f2(H.rac.mean) + " · 每期毛多空 " + bp2(ls.gross) + "bp · 净多空 " +
                   bp2(ls.net()) + "bp" +
                   (ev.best_h >= 0 ? " (年化最高: 多空 " + hold_name(static_cast<rule::HoldId>(ev.best_h)) + (ev.best_b >= 0 ? " · 缓冲多头 " + hold_name(static_cast<rule::HoldId>(ev.best_b)) : std::string()) + "; 本会话 " + hold_name(env.ctx->hold) + ")"
                                   : std::string()) +
                   "; 尾部" + tail_kind + " (整组 " + bp2(ls.gross) + "bp → 最极端 " + text::fmt("%g%%", tf * 100) + " 毛多空 " + bp2(t3) + "bp)");
  std::vector<std::string> w2;
  if (!weak.empty())
    w2.push_back(weak);
  if (!neg.empty())
    w2.push_back(base::str::join(neg, " / ") + " " + rev);
  for (size_t j = 0; j < names.size(); ++j)
    if (split(j))
      w2.push_back(plain(names[j]) + " 高 1/3 rIC " + text::r3(ct.third[j][2].mean()) + " (低 1/3 " + text::r3(ct.third[j][0].mean()) + ")");
  if (!w2.empty())
    R.keys.push_back("弱处: " + base::str::join(w2, " · "));
}

// ---- 对照: 参照; 折叠 = 影子一行 ----
void FactorScan::contrast(ViewRes &R) const {
  const size_t M = names.size();
  R.pg.h3("对照").h4("参照").bullets({how_of({"参照 = 内置 (" + base::str::join(b_names, " / ") + ") + exprs", "ρ 按因子方向", "下表与剥后分层在同一组抽样行上算",
                                              nest("剥后 rIC", {"因子秩对它的秩逐行截面回归, 残差与收益秩的协方差按因子秩 σ 归一 (= rIC 里它解释不掉的那份; 同一份信息 → 0)", "末行全部一起扣"}),
                                              nest("三等分 rIC", {"按它的值逐行分低 / 中 / 高三段"}),
                                              nest("三等分两端", {"同一三段里, 真持有于因子 G20 / G1 的格每期超额 (与 20 组同一份持仓, 计可成交); 落进的格不足 " + std::to_string(kEndCells) + " 个写 —"}),
                                              nest("全部一起剥后分层", {"全部参照一起扣掉后的残差重排秩, 再分 20 组"})}),
                                      read_of({"剥后 rIC 掉得多 = 它的影子", "三等分 rIC 差得多 = 只在某段成立", "三等分两端某段 G20 为负 / G1 为正 = 该端在这类票上判反, 端弱就看它被哪个参照的哪一段拖累",
                                               "全部一起剥后仍分层 = 有新信息, 塌了 = 参照的影子; R² 近 1 时残差只剩很小的差异被重排放大, 以剥后 rIC 为准"}),
                                      "因子 rIC " + text::r4(ric) + (cut.empty() ? " (全期)" : " (本段)") + "; 同抽 " + base::thou(static_cast<double>(ct.fric.n)) + " 行, 同抽的因子 rIC " + text::r4(ct.fric.mean()) +
                                          "; 全部一起扣 R² " + text::f2(ct.r2.mean()),
                                      "全部一起剥后分层: mono " + text::f2(ct.orig.mono()) + " → " + text::f2(ct.rest.mono()) + " · 毛多空 " + bp(ct.orig.ls_of()) + " → " + bp(ct.rest.ls_of()) + "bp"});
  Tab rt{{"参照", "与因子 ρ", "自身 rIC", "剥后 rIC", "低 1/3 rIC", "中 1/3 rIC", "高 1/3 rIC", "G20 低 / 中 / 高 bp", "G1 低 / 中 / 高 bp"}, {}};
  const auto end1 = [](const math::MeanSd &x) { return x.n >= kEndCells ? bp2(x.mean()) : std::string("—"); };
  const auto ends3 = [&](const std::array<math::MeanSd, 3> &v) { return end1(v[0]) + " / " + end1(v[1]) + " / " + end1(v[2]); };
  for (size_t j = 0; j < M; ++j)
    rt.rows.push_back({names[j], Cell(text::f2(ct.corr[j].mean()), ct.corr[j].mean()), text::r3(ct.bric[j].mean()), text::r3(ct.sric[j].mean()), text::r3(ct.third[j][0].mean()), text::r3(ct.third[j][1].mean()),
                       text::r3(ct.third[j][2].mean()), ends3(ct.top3[j]), ends3(ct.bot3[j])});
  rt.rows.push_back({"全部一起剥", "—", "—", text::r3(ct.rric.mean()), "—", "—", "—", "—", "—"});
  R.pg.table(std::move(rt));
  if (!ct.fric.n)
    return;
  std::vector<size_t> order(M);
  std::iota(order.begin(), order.end(), size_t{0});
  std::ranges::sort(order, [&](size_t x, size_t y) { return ct.sric[x].mean() < ct.sric[y].mean(); });
  std::string eat;
  for (size_t k = 0; k < std::min<size_t>(2, M); ++k)
    eat += (k ? " 与 " : "") + plain(names[order[k]]) + " (剩 " + text::r4(ct.sric[order[k]].mean()) + ")";
  R.keys.push_back("影子: 剥全部参照 rIC " + text::r4(ct.fric.mean()) + " → " + text::r4(ct.rric.mean()) + (eat.empty() ? std::string() : "; 单剥吃得最多的是 " + eat));
}

// ---- 持仓: 总体 · 盘面标签 · 开仓前后 · 调仓 · 例图; 折叠 = 持仓一行 ----
void FactorScan::holdings(ViewRes &R) const {
  Page &pg = R.pg;
  const st::HoldStat &H = *ev.H;
  const rule::Fee &fee = env.ctx->fee;
  struct Trade {
    int a, u1, n;
    double ex;
  };
  std::array<std::vector<Trade>, 2> trades;
  for (int e2 = 0; e2 < 2; ++e2)
    for (const CellRec &x : cells[static_cast<size_t>(e2)]) {
      std::vector<Trade> &ts = trades[static_cast<size_t>(e2)];
      if (!ts.empty() && ts.back().a == x.a && ts.back().u1 + 1 == x.u && ts.back().u1 / seg == x.u / seg)
        ts.back().ex = (ts.back().ex * ts.back().n + x.ex) / (ts.back().n + 1), ts.back().u1 = x.u, ++ts.back().n;
      else
        ts.push_back({x.a, x.u, 1, x.ex});
    }
  Tab ot{{"端", "段超额 均值 / 中位 bp", "段超额 p10 / p90 bp", "段判对率", "最低 10% 段占负超额", "最高 10% 段占正超额"}, {}};
  for (int e2 = 0; e2 < 2; ++e2) {
    const std::vector<Trade> &ts = trades[static_cast<size_t>(e2)];
    const char *nm = e2 == 0 ? "G20" : "G1";
    if (ts.empty()) {
      ot.rows.push_back({nm, "本端没有真持有过的格 (本端从未分出组: 截面上取值并列太多或有值格太少, 建不了仓)", "—", "—", "—", "—"});
      continue;
    }
    std::vector<double> ex, contrib;
    math::MeanSd m;
    size_t right = 0;
    double gain = 0, loss = 0;
    for (const Trade &t : ts)
      ex.push_back(t.ex), m.add(t.ex), right += e2 == 0 ? t.ex > 0 : t.ex < 0, contrib.push_back(t.ex * t.n), (t.ex * t.n > 0 ? gain : loss) += t.ex * t.n;
    std::sort(ex.begin(), ex.end()), std::sort(contrib.begin(), contrib.end());
    const size_t tenth = std::max<size_t>(1, ts.size() / 10);
    double worst = 0, best = 0;
    for (size_t i = 0; i < tenth; ++i)
      worst += std::min(0.0, contrib[i]), best += std::max(0.0, contrib[contrib.size() - 1 - i]);
    ot.rows.push_back({nm, bp2(m.mean()) + " / " + bp2(math::quantile_sorted<double>(ex, 0.5)), bp(math::quantile_sorted<double>(ex, 0.1)) + " / " + bp(math::quantile_sorted<double>(ex, 0.9)), text::pct(static_cast<double>(right) / static_cast<double>(ts.size())),
                       loss < 0 ? text::pct(worst / loss) : "—", gain > 0 ? text::pct(best / gain) : "—"});
  }
  pg.h3("持仓").h4("总体").bullets({how_of({"同一资产同日相邻行连成一段", "两端各算: G20 超额为正 = 判对, G1 超额为负 = 判对"}), read_of({"两端判对率 / 超额差得多 = 机制不对称", "前 10% 的段占比高 = 靠少数大段"})}).table(std::move(ot));
  Tab gt{{"标签", "池内格占比", "G20 提升", "G20 带 / 不带 bp", "G1 提升", "G1 带 / 不带 bp"}, {}};
  std::array<std::pair<const char *, double>, 2> fav{{{nullptr, 1.0}, {nullptr, 1.0}}}; // 各端提升最高 (> 1) 的标签
  std::vector<std::string> tag_defs;
  for (const Tag tg : kShowTags) {
    const int j = static_cast<int>(tg);
    if (!(tg == Tag::Surge && seg == 1))
      tag_defs.emplace_back(kTags[j].cn);
    if (tg == Tag::Surge && seg == 1) {
      gt.rows.push_back({kTags[j].brief, "— (日层不适用)", "—", "—", "—", "—"});
      continue;
    }
    const double fb = nb ? static_cast<double>(base_tags[static_cast<size_t>(j)]) / static_cast<double>(nb) : kNaN;
    std::vector<Cell> row{kTags[j].brief, text::fmt("%.1f%%", fb * 100)};
    for (int e2 = 0; e2 < 2; ++e2) {
      const std::vector<CellRec> &cs = cells[static_cast<size_t>(e2)];
      double ws = 0, wn = 0, os = 0, on = 0;
      for (const CellRec &x : cs)
        (x.mk >> j & 1u ? (ws += x.ex, wn += 1) : (os += x.ex, on += 1));
      const double fs_ = cs.empty() ? kNaN : wn / static_cast<double>(cs.size());
      row.emplace_back(fb > 0 && std::isfinite(fs_) ? text::f2(fs_ / fb) : "—");
      if (fb > 0 && std::isfinite(fs_) && fs_ / fb > fav[static_cast<size_t>(e2)].second)
        fav[static_cast<size_t>(e2)] = {kTags[j].brief, fs_ / fb};
      row.emplace_back(bp2(wn ? ws / wn : kNaN) + " / " + bp2(on ? os / on : kNaN));
    }
    gt.rows.push_back(std::move(row));
  }
  pg.h4("盘面标签")
      .bullets({how_of({"本端真持有格 vs 池内全部格", "标签: " + base::str::join(tag_defs, " · "), "提升 = 本端格占比 ÷ 池内格占比", "带 / 不带 = 带该标签的格与其余格的超额"}), read_of({"提升 > 1 = 偏爱这类格", "带 / 不带差得多 = 收益来源", "两端偏爱相反 = 对称的反转 / 动量"})})
      .table(std::move(gt));
  Tab rp{{"时点", "G20 累计超额 bp ± 标准误", "G1 累计超额 bp ± 标准误"}, {}};
  std::array<std::vector<std::string>, 2> col;
  std::array<std::pair<double, double>, 2> path{{{kNaN, kNaN}, {kNaN, kNaN}}}; // 各端最早的开仓前点 / 持有期末
  for (int e2 = 0; e2 < 2; ++e2) {
    const std::vector<EvRec> &es = evs[static_cast<size_t>(e2)];
    const size_t step = std::max<size_t>(1, es.size() / kEvents);
    for (size_t j = 0; j < pts.size(); ++j) {
      math::MeanSd m;
      std::map<int, math::MeanSd> by;
      for (size_t i = 0; i < es.size(); i += step)
        if (std::isfinite(es[i].v[j]))
          m.add(es[i].v[j]), by[es[i].d0].add(es[i].v[j]);
      if (j == 0)
        path[static_cast<size_t>(e2)].first = m.mean();
      if (j + 1 == pts.size())
        path[static_cast<size_t>(e2)].second = m.mean();
      col[static_cast<size_t>(e2)].push_back(pts[j].second == 0 ? std::string("0") : m.n ? text::fmt("%+.1f", m.mean() * 1e4) + " ± " + text::fmt("%.1f", cluster_se(m, by) * 1e4)
                                                                                         : "—");
    }
  }
  for (size_t j = 0; j < pts.size(); ++j)
    rp.rows.push_back({pts[j].first, col[0][j], col[1][j]});
  pg.h4("开仓前后")
      .bullets({how_of({"全池平均, 零点 = 开仓行收盘价", "两端各等距抽 " + base::thou(static_cast<double>(kEvents)) + " 段", "开仓前的点 = 该点到开仓的累计超额, 开仓后的点 = 开仓到该点的累计超额"}),
                read_of({"前逆后顺 = 反转", "前后同向 = 动量", "期末前走平 = 持有期偏长"})})
      .table(std::move(rp));
  const alpha::factors::BufStat &bs = ev.est.buf_of(H);
  const int br = me.br, bn = me.bn;
  pg.h4("调仓");
  Tab bt{{"持仓率 \\ 每期 bp"}, {}};
  for (int n = 0; n < st::kBufs; ++n)
    bt.head.push_back("N " + text::fmt("%g", st::buf_n(n)));
  const double inpool = static_cast<double>(H.cap) * kGroups;
  for (int r = 0; r < st::kBufRowN; ++r) {
    std::vector<Cell> row{"前 " + text::fmt("%g%%", st::kBufRatios[r] * 100) + " (满仓 " + base::thou(st::kBufRatios[r] * inpool) + " 只)"};
    for (int n = 0; n < st::kBufs; ++n) {
      const st::Pnl p = st::pnl(H, st::per_period(H, bs.ret[r][n]), bs.flow[r][n], env.ctx->cost.amount, fee);
      row.emplace_back(std::string(r == br && n == bn ? "*" : "") + bp(p.gross) + " − " + text::fmt("%.1f", p.cost * 1e4) + " = " + bp(p.net()) + " (" + base::thou(p.turn()) + ")", p.net());
    }
    bt.rows.push_back(std::move(row));
  }
  pg.bullets({how_of({"只做多", "满仓 = M × 池内只数; 已持有的跌出留仓线 (秩分位 < (1 − M)(1 − N/2)) 才卖, 留仓优先占位, 空位按秩补秩分位进前 M 的票, 过线的不足即部分空仓",
                      "N 越大缓冲越宽, 只降换手不拉宽持仓", "锚点型持有期 (close / T+1开) 每批整建整平从不交接, 各 N 同一份", "格 = 每期毛 − 成本 = 净, 括号内年换手倍数",
                      "* = 日均持仓 ≥ " + text::num(alpha::factors::kBufMinHold) + " 只的本里净最高 (= 期限表本会话行的缓冲多头)",
                      "前 5% · N 0 = 不缓冲的 G20"}),
              read_of({"矩阵应平滑 (沿行 / 列单调或单峰), 格间忽高忽低或孤峰 = 因子没做干净 (噪声大 / 靠少数票)", "往上净涨 = 信号在头部", "往右成本降而毛不降 = 缓冲白赚", "毛随 N 明显降 = 信号衰减快, 不宜久留"})})
      .table(std::move(bt));
  // 例图: 两端各按权重随机留的持仓段, 按时间排; 代码 / 开平时点照抄进 view_stock / view_book
  pg.h4("例图").bullets(
      {how_of({"两端各按权重随机抽 " + std::to_string(kCharts / 2) + " 段持仓 (同一因子恒抽同一批, 换了因子换一批), 按时间排; 只供对着盘面看机制, 不代表整体",
               "持仓 = 本会话持有期的缓冲多头 (调仓的 * 格; 没有有效本取 前 5% · N 0 = G20), 逐票逐行滞回 (不计满仓与封板): 秩分位进前 M 开, 跌破留仓线 (1 − M)(1 − N/2) 平; G1 端按反秩镜像",
               "入选: 段内秩分位到过最极端的 " + text::pct(kChartTail) + "; 权重 = exp(−½ (ln(段长 / 目标段长) / " + text::num(kChartSigma) + ")²), 目标段长 = 一年行数 ÷ 该本年换手, 段长超 2 倍目标的不入选",
               "窗口 = 持仓段前后各 max(段长, (" + std::to_string(kChartCols) + " − 段长) / 2) 行 (段短时一行一列); 至多 " + std::to_string(kChartCols) +
                   " 列, 宽了每列并几行 (价取列末, 成交额求和, 分位 / 表达式取列内均值, 持仓过半记)",
               "头行: 开 = 秩进线的行 (收盘建仓), 平 = 跌出的行; 收益 = 开 → 平的后复权涨跌, 超额 = 同段减池内均值",
               price_rule("开仓行"),
               "细线一列一字: 持仓 + / − = 该列在 G20 / G1 端的本里 (按上一行的秩) · 成交额 ▁ → █ = 窗口内秩 · 因子分位 ▁ → █ = 0 ~ 1 · exprs ▁ → █ = 窗口内 min ~ max (写在右侧)",
               seg > 1 ? "代码 / 开平时刻交 view_stock {code, date, rows} (至多 " + std::to_string(kStockRows) + " 行) 或 view_book {code, date, time}" : std::string("代码 / 开平日期交 view_stock {code, from, to}")}),
       read_of({"开仓前已大涨 / 大跌 = 追涨 / 抄底", "持仓段内先逆后顺 = 开早了", "平仓后接着同向走 = 平早了", "成交额在开仓处放大 = 信号伴随放量", "两端形态互为镜像 = 同一机制的两面"}),
       "本 " + book_name(cr, cn) + (br < 0 ? " (本会话没有有效的缓冲多头)" : "") + " · 年换手 " + base::thou(cturn) + " → 目标段长 " + base::thou(hb.target) + " 行 (上限 " + base::thou(hb.cap) + " 行); 入选 G20 " +
           base::thou(static_cast<double>(n_seg[0])) + " 段 · G1 " + base::thou(static_cast<double>(n_seg[1])) + " 段"});
  for (int e2 = 0; e2 < 2; ++e2) {
    const char *nm = e2 == 0 ? "G20" : "G1";
    const std::vector<Chart> cs = picks[static_cast<size_t>(e2)].by_time();
    if (cs.empty())
      pg.line(std::string(nm) + ": 没有入选的持仓段 (段内秩分位没到过最极端的一截, 或段都超长 / 窗口出了评估期)");
    for (size_t k = 0; k < cs.size(); ++k) {
      std::vector<std::string> v{std::string(nm) + " #" + std::to_string(k + 1) + " " + cs[k].head};
      v.insert(v.end(), cs[k].lines.begin(), cs[k].lines.end());
      pg.lines(std::move(v));
    }
  }
  // 折叠: 两端开仓前 → 期末 (前逆后顺 = 反转) · 各端偏爱的标签 · 缓冲最优格
  std::vector<std::string> hold;
  const auto turn = [&](size_t e) { return path[e].first * path[e].second < 0; };
  if (std::isfinite(path[0].first) && std::isfinite(path[1].first)) {
    const std::string kind = turn(0) && turn(1) ? "两端对称反转" : !turn(0) && !turn(1) ? "两端动量"
                                                               : turn(0)                ? "G20 反转 / G1 动量"
                                                                                        : "G20 动量 / G1 反转";
    hold.push_back(kind + " (G20 " + pts.front().first.substr(0, pts.front().first.find(" (")) + " " + bp(path[0].first) + "bp → 期末 " + bp(path[0].second) + "bp; G1 " + bp(path[1].first) + "bp → " +
                   bp(path[1].second) + "bp)");
  }
  std::string likes;
  for (size_t e = 0; e < 2; ++e)
    if (fav[e].first)
      likes += (likes.empty() ? "" : ", ") + std::string(e == 0 ? "G20" : "G1") + " 偏向" + fav[e].first + " (" + (likes.empty() ? "提升 " : "") + text::f2(fav[e].second) + ")";
  if (!likes.empty())
    hold.push_back(likes);
  hold.push_back(br < 0 ? "缓冲多头没有日均持仓 ≥ " + text::num(alpha::factors::kBufMinHold) + " 只的本" : "缓冲多头最优 " + book_name(br, bn) + " 每期净 " + bp(me.buf.net()) + "bp");
  R.keys.push_back("持仓: " + base::str::join(hold, " · "));
}

} // namespace

ResPtr view_factor(const Call &c, Bay &bay, const std::string &cut) {
  const ViewEnv &env = bay.env;
  std::string err;
  FactorSpec factor;
  if (!resolve_factor(c.str("factor"), env, factor, err))
    return fail(err, factor.why);
  factor.cells = true, factor.only_end = kAllGroups;
  alpha::factors::Lease F(bay.flow);
  if (!F)
    return {};
  Eval ev;
  const alpha::factors::Rc rc = eval_of(F, env, factor, ev, err);
  if (bay.cancelled())
    return {};
  if (rc != alpha::factors::Rc::Ok)
    return fail("factor: 没算成: " + err, "没算成: " + base::str::head(err, 30));
  if (!ev.H)
    return fail("factor: 本持有期 (" + hold_name(env.ctx->hold) + ") 没有统计", "本持有期没有统计");
  FactorScan sc(env, ev, factor, c.strs("exprs"), cut);
  std::vector<base::Ymd> dates;
  alpha::factors::Job job;
  if (run_stream(env, F, sc.cfg(), dates, job, err, [&](const ChunkView &cv) { sc.chunk(cv, F); }) != alpha::factors::Rc::Ok)
    return fail(err);
  sc.settle();
  auto res = std::make_shared<ViewRes>();
  ViewRes &R = *res;
  R.mode = Mode::ViewFactor;
  tensor_part(R.pg, dates, job, sc.s, cut);
  R.pg.h3("表达式")
      .bullets({factor_line(factor, "因子值越大 = 预期收益越高", false),
                factor.frame == st::Frame::Ts ? "评估口径: 时序 (根 `TsRankRoll`, 按各资产在自身近 N 行里的分位分 20 组)"
                                              : "评估口径: 截面 (根 `" + std::string(fx::kOps[factor.e.root().op].name) + "`, 每行池内分 20 组)"})
      .bullets(sc.s.expr_items());
  sc.overview(R);
  dist_parts(R.pg, sc.s);
  sc.returns(R);
  sc.contrast(R);
  sc.holdings(R);
  R.dists = sc.s.dists();
  R.title = factor.label + " · mono " + text::r3(sc.mono) + " · 中位 mono " + text::r3(sc.med) + " · 净多空 " + bp2(sc.ls.net()) + "bp";
  return res;
}

} // namespace agent::view
