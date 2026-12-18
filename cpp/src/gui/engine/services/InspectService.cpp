// InspectService — 见头文件. include 因子 CPU 后端头 (EvalCpu → TS/CS Cpu.hpp, Stat/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "gui/engine/services/InspectService.hpp"

#include "define/Annual.hpp"
#include "factor/Stat/Cpu.hpp"
#include "gui/engine/Engine.hpp"
#include "misc/profiler.hpp"

#include <algorithm>
#include <cassert>
#include <numeric>
#include <string>
#include <vector>

namespace GUI::Engine {

namespace {

// 池内秩 ⇄ 不看池的秩, 各落 [评估期行][A]
struct RxP : LandCellsP<uint16_t> {
  static constexpr uint8_t need(bool) { return kNeedRx; }
  void close(const Ctx &c, const RootView &v) {
    const factor::stat::Span &s = c.b.s;
    std::copy(v.rx + static_cast<size_t>(s.t_lo) * s.A, v.rx + static_cast<size_t>(s.t_hi()) * s.A, at(c)); // rx 已定向
  }
};
struct RxAllP : LandCellsP<uint16_t> {
  static constexpr uint8_t need(bool) { return kNeedMask | kNeedX; }
  void close(const Ctx &c, const RootView &v) {
    const factor::stat::Span &s = c.b.s;
    const size_t o = static_cast<size_t>(s.t_lo) * s.A;
    const factor::stat::Plane x{v.x.v + o, v.x.m + o};
    factor::cpu::stat::rank_x(c.ex, x, x.m, c.m, factor::stat::Span{s.t_hi() - s.t_lo, s.A, s.g}, at(c), *c.w);
  }
};

// 池等权逐行收益 → Realize 逐行期线 [hd][评估期行] (块上标签的池基准 mk: 池内全部有标签的格各自做多的等权批收益; 与因子无关, 与 NavP 同一净值引擎) → 各持有期的池均年化
struct PoolP : LinesP {
  static constexpr Bytes bytes(int H) { return {.row = static_cast<double>(sizeof(float)) * H}; }
  void init(const Job &j) {
    lines(j, j.hd().n, 1, [&](int i) { return j.hd().k[i]; });
  }
  void close(const Ctx &c, const RootView &) {
    const factor::stat::Span &s = c.b.s;
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      const Hold hd = c.m.at.on(c.L.hd.k[hi], s.g);
      const float *mk = c.L.l[hi].mk;
      for (int t = s.t_lo; t < s.t_hi(); ++t)
        if (hd.opens(t))
          add(hi, t, mk[t]);
    }
  }
};

using InspectProbes = EvalProbes<RxP, RxAllP, NavP, PoolP>; // 各图那一趟
using TodProbes = Probes<IcPdfP>;                           // 择时每行一批那一趟: 只要日内 rIC

} // namespace

bool MakeInspectRequest(const SharedData &data, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, const InspectAsk &ask, bool gpu,
                        InspectRequest &req) {
  assert(inspectable(ask.row) && "Inspect 只接有效权重行");
  req = InspectRequest{};
  req.spec.f = factor_ref(ask.row);
  req.spec.f.at = ask.pin;
  req.spec.row = ask.row.key;
  req.reload = ask.reload;
  return MakeFactorScope(data, std::move(ft), pool, years, gpu, req.scope);
}

Rc InspectFactor(const InspectRequest &req, Lease &F, InspectResult &res) {
  TraceN("InspectEvaluate");
  const FactorScope &sc = req.scope;
  const FeatureTable &ft = *sc.ft;
  const Holds &hd = ft.y.holds;
  const FactorRef &f = req.spec.f;
  const bool tm = timed(f.frame, ft.seg);
  assert((tm || f.at == HoldRows{}) && "钉调仓时刻只在择时口径");
  if (req.reload)
    F.S.clear();

  // 只这一个因子的条目: 每行一批 f0 ⇄ 按调仓时刻 fa (择时口径第二趟定)
  const FactorRef f0{.expr = f.expr, .frame = f.frame, .ret = f.ret};
  Job j;
  Rc rc;
  { // 作业按各图那一趟的需求开 (整期一块: 装不下即封顶年数; 调仓时刻不入需求)
    Need n = ForestPass<InspectProbes>(sc, hd, Roots(ft, std::span(&f0, 1))).need();
    n.bands.whole = true;
    rc = open_job(F, sc, std::move(n), j);
  }
  // 择时口径同一作业两趟: 每行一批 → 日内 rIC (全部开仓行) → 各持有期调仓时刻 (钉住的照钉) ⇄ 各图只在该时刻调仓
  FactorRef fa = f0;
  fa.at = f.at;
  Tod stat_tod;
  std::string why;
  if (rc == Rc::Ok && tm) {
    ForestPass<TodProbes> p(sc, hd, Roots(ft, std::span(&f0, 1)));
    rc = run_job(F, j, p);
    if (rc == Rc::Ok) {
      stat_tod = std::move(p.probes(0).at<IcPdfP>().tod);
      fa.at = peak_rows(stat_tod, hd, f.at);
    } else {
      why = p.why(0, rc, j);
    }
  }
  ForestPass<InspectProbes> p(sc, hd, Roots(ft, std::span(&fa, 1)), [](InspectProbes &q) { q.at<IcPdfP>().land = true; }); // 逐行 rIC 落地 (与小图同一份暂存)
  if (rc == Rc::Ok)
    rc = run_job(F, j, p);
  if (aborted(rc))
    return rc;

  res.key = inspect_key(sc.lv, sc.pool, sc.years, req.spec.row, f);
  res.row = req.spec.row;
  res.lv = sc.lv;
  res.frame = f.frame;
  if (rc != Rc::Ok) {
    res.error = why.empty() ? p.why(0, rc, j) : why;
    return rc;
  }
  InspectProbes &q = p.probes(0);
  if (tm)
    q.at<IcPdfP>().tod = std::move(stat_tod); // 日内 rIC 取每行一批那一趟的 (全部开仓行)
  const Domain &dm = j.dm;
  res.dates = dm.stat_dates();
  res.read_scope = dm.rs;
  p.fill(0, j, res);
  res.ric = std::move(q.at<IcPdfP>().line);
  res.rx = std::move(q.at<RxP>().out);
  res.rx_all = std::move(q.at<RxAllP>().out);
  res.nav = std::move(q.at<NavP>().out);
  std::copy_n(q.at<IcPdfP>().pdf, res.n_hold, res.ic_agg);
  const Tod &tod = q.at<IcPdfP>().tod;
  res.tod_ic.resize(static_cast<size_t>(res.n_hold) * static_cast<size_t>(tod.S));
  for (int hi = 0; hi < res.n_hold; ++hi)
    for (int s = 0; s < tod.S; ++s)
      res.tod_ic[static_cast<size_t>(hi) * static_cast<size_t>(tod.S) + static_cast<size_t>(s)] = tod.mean(hi, s);
  res.alpha_dist = std::move(q.at<AlphaP>().d);
  const LedgerLines &pool = q.at<PoolP>().out;
  for (int hi = 0; hi < res.n_hold; ++hi) {
    const float *v = pool.at(hi);
    res.pool_ann[hi] = static_cast<float>(per_year(std::accumulate(v, v + pool.P, 0.0), static_cast<double>(res.dates.size())));
  }
  return Rc::Ok;
}

bool InspectService::run(InspectRequest &req) {
  {
    std::lock_guard<std::mutex> lock(mutex);
    message.clear();
  }
  publish();
  const FactorScope &sc = req.scope;
  if (const std::shared_ptr<const InspectResult> res = latest(*this); !req.reload && res && res->key == inspect_key(sc.lv, sc.pool, sc.years, req.spec.row, req.spec.f))
    return true;
  Lease F = lease();
  if (!F)
    return false;
  auto fresh = std::make_shared<InspectResult>();
  if (!settle(InspectFactor(req, F, *fresh)))
    return false;
  fresh->gen = ++gen_;
  {
    std::lock_guard<std::mutex> lock(mutex);
    result = std::move(fresh);
  }
  publish();
  return true;
}

} // namespace GUI::Engine
