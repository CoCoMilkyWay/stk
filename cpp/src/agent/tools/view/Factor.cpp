// view 的因子模式 (与特征模式对仗: 扫描 → 收尾 → 各节): 因子作业一趟 Eval (分块; 全部持有期, 与 Run 同一份 EvalStat / 调仓缓冲 + 本持有期的超额日净值 + 逐行 rIC)
//   + 流式观察核一趟 FactorScan (本持有期: 分布 / 时段与月份 / 尾部 / 对照 / 两端持仓 / 例图)
//   → 表达式 / 总览 / 分布 / 收益 (期限 · 尾部 · 时间) / 对照 (参照) / 持仓 (总体 · 盘面标签 · 开仓前后 · 调仓 · 例图) → 版式; 各节自带折叠的那一行
#include "agent/tools/view/Factor.hpp"

#include <cassert>
#include <span>

namespace agent::view {

namespace {

namespace st = factor::stat;
using detail::Eval;
using detail::FactorScan;
using detail::Horizon;
using text::bp2;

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
  const int hi = ev.est.index_of(env.ctx->hold);
  if (hi < 0)
    return rc;
  ev.H = &ev.est.by_hold[static_cast<size_t>(hi)];
  const alpha::factors::DayProbes &q = fp.probes(0);
  const alpha::factors::LedgerLines &nav = q.at<alpha::factors::NavP>().out; // [kNavExcess][日] 本持有期的超额线
  assert(nav.P > 0 && static_cast<size_t>(nav.P) == ev.dates.size() && "有统计即有日净值");
  const float *ls = nav.at(alpha::factors::kNavLayers); // 超额线序: 整组超额 LS 紧随超额分层
  ev.ls.assign(ls, ls + nav.P);
  const int T = job.rows();
  const float *rr = q.at<alpha::factors::IcPdfP>().line.data() + static_cast<size_t>(hi) * static_cast<size_t>(T);
  for (int t = 0; t < T; ++t) {
    ++ev.ric.n_total;
    if (ev.ric.add(rr[t]))
      ev.ric.smp.push_back(rr[t]);
  }
  const rule::Fee &fee = env.ctx->fee;
  const rule::AmountId amount = env.ctx->cost.amount;
  for (const alpha::factors::HoldEval &x : ev.est.by_hold) {
    if (x.n < 3 && x.hold != env.ctx->hold)
      continue;
    const int h = static_cast<int>(x.hold);
    Horizon &m = ev.hs[static_cast<size_t>(h)];
    m.ls = x.ls_pnl(amount, fee);
    const auto g = x.grid(amount, fee);
    if (x.hold == env.ctx->hold)
      ev.grid = g;
    if (x.n < 3)
      continue;
    m.x = &x;
    if (const auto b = g.best(); b.r >= 0)
      m.br = b.r, m.bn = b.n, m.buf = g.at(b).pnl;
    if (ev.best_h < 0 || m.ls.ann() > ev.hs[static_cast<size_t>(ev.best_h)].ls.ann())
      ev.best_h = h;
    if (m.br >= 0 && (ev.best_b < 0 || m.buf.ann() > ev.hs[static_cast<size_t>(ev.best_b)].buf.ann()))
      ev.best_b = h;
  }
  return rc;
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
