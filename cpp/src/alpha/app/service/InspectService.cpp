// InspectService — include 因子 CPU 后端头 (eval/Cpu.hpp → TS/CS Cpu.hpp, stat/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/app/service/InspectService.hpp"
#include "lib/state/SharedData.hpp"

#include "alpha/factors/Engine.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/factor/stat/Cpu.hpp"
#include "lib/rule/Annual.hpp"

#include <algorithm>
#include <cassert>
#include <numeric>
#include <string>
#include <vector>

namespace alpha::app {

namespace {

// 池内秩 ⇄ 不看池的秩, 各落 [评估期行][A]
struct RxP : factors::LandCellsP<uint16_t> {
  static constexpr uint8_t need(bool) { return factors::kNeedRx; }
  void close(const factors::Ctx &c, const factors::RootView &v) {
    const factor::stat::Span &s = c.b.s;
    std::copy(v.rx + static_cast<size_t>(s.t_lo) * s.A, v.rx + static_cast<size_t>(s.t_hi()) * s.A, at(c)); // rx 已定向
  }
};
struct RxAllP : factors::LandCellsP<uint16_t> {
  static constexpr uint8_t need(bool) { return factors::kNeedMask | factors::kNeedX; }
  void close(const factors::Ctx &c, const factors::RootView &v) {
    const factor::stat::Span &s = c.b.s;
    const size_t o = static_cast<size_t>(s.t_lo) * s.A;
    const factor::stat::Plane x{v.x.v + o, v.x.m + o};
    factor::stat::cpu::rank_x(c.ex, x, x.m, c.m, factor::stat::Span{s.t_hi() - s.t_lo, s.A, s.g}, at(c), *c.w);
  }
};

// 池等权逐行收益 → Realize 逐行期线 [hd][评估期行] (块上标签的池基准 mk: 池内全部有标签的格各自做多的等权批收益; 与因子无关, 与 NavP 同一净值引擎) → 各持有期的池均年化
struct PoolP : factors::LinesP {
  static constexpr factors::Bytes bytes(int H) { return {.row = static_cast<double>(sizeof(float)) * H}; }
  void init(const factors::Job &j) {
    lines(j, j.hd().n, 1, [&](int i) { return j.hd().k[i]; });
  }
  void close(const factors::Ctx &c, const factors::RootView &) {
    const factor::stat::Span &s = c.b.s;
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      const rule::Hold hd = c.m.at.on(c.L.hd.k[hi], s.g);
      const float *mk = c.L.l[hi].mk;
      for (int t = s.t_lo; t < s.t_hi(); ++t)
        if (hd.opens(t))
          add(hi, t, mk[t]);
    }
  }
};

using InspectProbes = factors::EvalProbes<RxP, RxAllP, factors::NavP, PoolP>; // 各图那一趟
using TodProbes = factors::Probes<factors::IcPdfP>;                           // 择时每行一批那一趟: 只要日内 rIC

base::Ymd oos_of(const factors::FactorScope &sc) { return sc.clip_fit ? sc.clip1 : 0; }

} // namespace

bool make_inspect_req(const state::SharedData &data, std::shared_ptr<const factors::FeatureTable> ft, const std::string &pool, int years, const InspectAsk &ask, bool gpu,
                      InspectRequest &req) {
  assert(factors::inspectable(ask.row) && "Inspect 只接有效权重行");
  req = InspectRequest{};
  req.spec.f = factors::factor_ref(ask.row);
  req.spec.f.at = ask.pin;
  req.spec.row = ask.row.key;
  req.reload = ask.reload;
  const bool ok = factors::make_factor_scope(!data.asset.items.empty(), data.cfg.cost, std::move(ft), pool, ask.oos ? 0 : years, gpu, req.scope);
  if (ask.oos)
    req.scope.clip1 = oos_end(ask.row), req.scope.clip_fit = true;
  return ok;
}

factors::Rc inspect_factor(const InspectRequest &req, factors::Lease &F, InspectResult &res) {
  TRACE_N("InspectEvaluate");
  const factors::FactorScope &sc = req.scope;
  const factors::FeatureTable &ft = *sc.ft;
  const rule::Holds &hd = ft.y.holds;
  const factors::FactorRef &f = req.spec.f;
  const bool tm = factors::timed(f.frame, ft.seg);
  assert((tm || f.at == rule::HoldRows{}) && "钉调仓时刻只在择时口径");
  if (req.reload)
    F.S.clear();

  // 只这一个因子的条目: 每行一批 f0 ⇄ 按调仓时刻 fa (择时口径第二趟定)
  const factors::FactorRef f0{.expr = f.expr, .frame = f.frame, .ret = f.ret};
  factors::Job j;
  factors::Rc rc;
  { // 作业按各图那一趟的需求开 (整期一块: 装不下即封顶年数; 调仓时刻不入需求)
    factors::Need n = factors::ForestPass<InspectProbes>(sc, hd, factors::Roots(ft, std::span(&f0, 1))).need();
    n.bands.whole = true;
    rc = factors::open_job(F, sc, std::move(n), j);
  }
  // 择时口径同一作业两趟: 每行一批 → 日内 rIC (全部开仓行) → 各持有期调仓时刻 (钉住的照钉) ⇄ 各图只在该时刻调仓
  factors::FactorRef fa = f0;
  fa.at = f.at;
  factors::Tod stat_tod;
  std::string why;
  if (rc == factors::Rc::Ok && tm) {
    factors::ForestPass<TodProbes> p(sc, hd, factors::Roots(ft, std::span(&f0, 1)));
    rc = factors::run_job(F, j, p);
    if (rc == factors::Rc::Ok) {
      fa.at = p.peak(0, f.at);
      stat_tod = std::move(p.probes(0).at<factors::IcPdfP>().tod);
    } else {
      why = p.why(0, rc, j);
    }
  }
  factors::ForestPass<InspectProbes> p(sc, hd, factors::Roots(ft, std::span(&fa, 1)), [](InspectProbes &q) { q.at<factors::IcPdfP>().land = true; }); // 逐行 rIC 落地 (与小图同一份暂存)
  if (rc == factors::Rc::Ok)
    rc = factors::run_job(F, j, p);
  if (factors::aborted(rc))
    return rc;

  res.oos = oos_of(sc);
  res.key = inspect_key(sc.lv, sc.pool, sc.years, res.oos, req.spec.row, f);
  res.row = req.spec.row;
  res.lv = sc.lv;
  res.frame = f.frame;
  if (rc != factors::Rc::Ok) {
    res.error = why.empty() ? p.why(0, rc, j) : why;
    return rc;
  }
  InspectProbes &q = p.probes(0);
  if (tm)
    q.at<factors::IcPdfP>().tod = std::move(stat_tod); // 日内 rIC 取每行一批那一趟的 (全部开仓行)
  const factors::Domain &dm = j.dm;
  res.dates = dm.stat_dates();
  res.read_scope = dm.rs;
  p.fill(0, j, res);
  res.ric = std::move(q.at<factors::IcPdfP>().line);
  res.rx = std::move(q.at<RxP>().out);
  res.rx_all = std::move(q.at<RxAllP>().out);
  res.nav = std::move(q.at<factors::NavP>().out);
  std::copy_n(q.at<factors::IcPdfP>().pdf, res.n_hold(), res.ic_agg);
  const factors::Tod &tod = q.at<factors::IcPdfP>().tod;
  res.tod_ic.resize(static_cast<size_t>(res.n_hold()) * static_cast<size_t>(tod.S));
  for (int hi = 0; hi < res.n_hold(); ++hi)
    for (int s = 0; s < tod.S; ++s)
      res.tod_ic[static_cast<size_t>(hi) * static_cast<size_t>(tod.S) + static_cast<size_t>(s)] = tod.mean(hi, s);
  res.alpha_dist = std::move(q.at<factors::AlphaP>().d);
  const factors::LedgerLines &pool = q.at<PoolP>().out;
  for (int hi = 0; hi < res.n_hold(); ++hi) {
    const float *v = pool.at(hi);
    res.pool_ann[hi] = static_cast<float>(rule::per_year(std::accumulate(v, v + pool.P, 0.0), static_cast<double>(res.dates.size())));
  }
  return factors::Rc::Ok;
}

bool InspectService::run(InspectRequest &req) {
  edit([&] { msg.clear(); });
  const factors::FactorScope &sc = req.scope;
  if (const std::shared_ptr<const InspectResult> res = base::latest(*this); !req.reload && res && res->key == inspect_key(sc.lv, sc.pool, sc.years, oos_of(sc), req.spec.row, req.spec.f))
    return true;
  factors::Lease F = lease();
  if (!F)
    return false;
  auto fresh = std::make_shared<InspectResult>();
  if (!settle(inspect_factor(req, F, *fresh)))
    return false;
  fresh->gen = ++gen_;
  post(std::move(fresh));
  return true;
}

} // namespace alpha::app
