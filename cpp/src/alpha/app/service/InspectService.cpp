// InspectService — include 因子 CPU 后端头 (eval/Cpu.hpp → TS/CS Cpu.hpp, stat/reduce/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/app/service/InspectService.hpp"
#include "alpha/engine/cost/Model.hpp"
#include "shared/app/SharedData.hpp"

#include "alpha/engine/factors/evaluate/Engine.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/factor/stat/reduce/Cpu.hpp"
#include "lib/rule/Annual.hpp"

#include <algorithm>
#include <cassert>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace alpha::app {

std::string inspect_key(factors::FactorLevelId lv, const std::string &pool, int years, base::Ymd oos, const std::string &row, const factors::FactorRef &f) {
  std::string k = std::string(factors::factor_level(lv).name) + "|" + row + "|" + f.expr + "|" + factor::stat::ret_token(f.ret) + "|" + pool + "|" +
                  (oos ? "oos" + std::to_string(oos) : std::to_string(years) + "y") + "|c" + std::to_string(cost::cur_gen());
  for (int h = 0; h < rule::kHoldCount; ++h)
    if (f.at.r[h] >= 0)
      k += "|" + std::string(hold_token(static_cast<rule::HoldId>(h))) + "@" + std::to_string(f.at.r[h]);
  return k;
}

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
    factor::stat::cpu::evaluate(c.ex, x, x.m, c.m, {s.rows(), s.A, s.g}, {}, {.rx = at(c)}, c.work.rank);
  }
};

// 整期一块, 逐行 rIC 直写图线。
struct RicP : factors::ProbeBase {
  static constexpr uint8_t need(bool) { return factors::kNeedRic; }
  std::vector<float> out;
  void open(const factors::Ctx &c, factor::stat::StatOut &dst) {
    assert(!dst.ric && c.b.k == 0 && c.b.last);
    out = std::move(c.work.ric);
    out.resize(static_cast<size_t>(c.L.hd.n) * c.b.s.rows());
    dst.ric = out.data();
  }
};

// 池均年化只需期内已实现的批收益和。
struct PoolP : factors::ProbeBase {
  double sum[rule::kHoldCount] = {};
  int rows = 0;
  void init(const factors::Job &j) { rows = j.rows(); }
  void close(const factors::Ctx &c, const factors::RootView &) {
    const factor::stat::Span &s = c.b.s;
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      const rule::Hold hd = c.hd(hi);
      const double span = hd.span();
      const float *mk = c.L.l[hi].mk;
      for (int t = s.t_lo; t < s.t_hi(); ++t)
        if (hd.opens(t) && hd.exit(c.b.u0 + t) < rows)
          sum[hi] += mk[t] / span;
    }
  }
};

using InspectProbes = factors::RunProbes<RxP, RxAllP, RicP, factors::NavP, PoolP>;
using TodProbes = factors::Probes<factors::TodP>;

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
      stat_tod = std::move(p.probes(0).at<factors::TodP>().tod);
      fa.at = factors::peak_rows(stat_tod, hd, f.at);
    } else {
      why = p.why(0, rc, j);
    }
  }
  factors::ForestPass<InspectProbes> p(sc, hd, factors::Roots(ft, std::span(&fa, 1)));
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
  const factors::Tod &tod = tm ? stat_tod : p.tod(0);
  const factors::Domain &dm = j.dm;
  res.dates = dm.stat_dates();
  res.read_scope = dm.rs;
  p.fill(0, j, res, &tod);
  res.rx = std::move(q.at<RxP>().out);
  res.rx_all = std::move(q.at<RxAllP>().out);
  res.ric = std::move(q.at<RicP>().out);
  res.nav = std::move(q.at<factors::NavP>().out);
  std::copy_n(q.at<factors::IcPdfP>().pdf, res.n_hold(), res.ic_agg);
  res.tod_ic.resize(static_cast<size_t>(res.n_hold()) * static_cast<size_t>(tod.S));
  for (int hi = 0; hi < res.n_hold(); ++hi)
    for (int s = 0; s < tod.S; ++s)
      res.tod_ic[static_cast<size_t>(hi) * static_cast<size_t>(tod.S) + static_cast<size_t>(s)] = tod.mean(hi, s);
  res.alpha_dist = std::move(q.at<factors::AlphaP>().d);
  for (int hi = 0; hi < res.n_hold(); ++hi)
    res.pool_ann[hi] = static_cast<float>(rule::per_year(q.at<PoolP>().sum[hi], static_cast<double>(res.dates.size())));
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
