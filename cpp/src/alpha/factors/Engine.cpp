// Engine — engine_space / plan_forest / check_lift; include 因子 CPU 后端头, 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/factors/Engine.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <deque>
#include <map>
#include <memory>
#include <string>

namespace alpha::factors {

EngineSpace &engine_space(Store &S) {
  if (!S.exec())
    S.set_exec(std::make_unique<EngineSpace>(S.ex));
  return *static_cast<EngineSpace *>(S.exec());
}

namespace {

std::string out_of_dom(base::exec::ForkJoin &ex, const factor::HostPlane &p, factor::Dom dom) {
  const size_t n = p.v.size();
  std::vector<size_t> first(static_cast<size_t>(ex.threads()), n);
  ex.rows(static_cast<int>(n), [&](int i0, int i1, int tid) {
    for (size_t i = static_cast<size_t>(i0); i < static_cast<size_t>(i1); ++i)
      if (p.m[i] && !factor::expr::dom_holds(dom, p.v[i])) {
        first[static_cast<size_t>(tid)] = i;
        return;
      }
  });
  const size_t i = *std::min_element(first.begin(), first.end());
  if (i == n)
    return {};
  char buf[64];
  std::snprintf(buf, sizeof(buf), "%g", static_cast<double>(p.v[i]));
  return buf;
}

} // namespace

int plan_forest(base::exec::ForkJoin &ex, const Block &c, const Forest &F, std::span<std::string> why, std::vector<uint8_t> &need) {
  const factor::Dag &d = F.d;
  assert(!d.roots.empty() && d.features.size() == F.leaves.size());
  assert(why.size() == d.roots.size() && "why = 各根的已知坏因 (空 = 未坏)");
  const size_t N = d.nodes.size();
  std::vector<std::string> err(N);
  for (size_t i = 0; i < N; ++i) {
    const factor::DagNode &nd = d.nodes[i];
    if (nd.op < 0 || nd.fu.n > 0)
      continue;
    const factor::expr::OpInfo &o = factor::expr::kOps[nd.op];
    assert(nd.n_in == o.arity || factor::expr::nary(o));
    for (int s = 0; s < nd.n_in && err[i].empty(); ++s) {
      const factor::DagNode &g = d.nodes[static_cast<size_t>(nd.in[s])];
      const factor::Dom in = factor::expr::in_of(o, s);
      if (g.op >= 0 || !factor::dom_strict(in))
        continue;
      const size_t f = static_cast<size_t>(g.feature);
      const Leaf *lf = c.x.find(F.leaves[f]);
      assert(lf && "叶不在块上 (Job::x)");
      const auto [it, fresh] = lf->dom.try_emplace(in);
      if (fresh)
        it->second = out_of_dom(ex, *lf, in);
      if (!it->second.empty())
        err[i] = std::string(o.name) + " 第 " + std::to_string(s + 1) + " 元要求 " + factor::dom_name(in) + ", 特征 " + d.features[f] + " 含越界值 " + it->second;
    }
  }
  need.assign(N, 0);
  int good = 0;
  for (size_t k = 0; k < d.roots.size(); ++k) {
    if (!why[k].empty())
      continue;
    const std::vector<int> &sub = F.sub[k];
    for (const int i : sub)
      if (!err[static_cast<size_t>(i)].empty()) {
        why[k] = err[static_cast<size_t>(i)];
        break;
      }
    if (!why[k].empty())
      continue;
    ++good;
    for (const int i : sub)
      need[static_cast<size_t>(i)] = 1;
  }
  return good;
}

void check_lift(Lease &F, const FactorScope &lifted, std::span<const std::string> exprs) {
  const FeatureTable &lt = *lifted.ft;
  if (exprs.empty() || lt.lift.P == 1)
    return;
  FactorScope orig = lifted;
  orig.ft = table_of(*lt.feature, lifted.lv);
  const FeatureTable &ot = *orig.ft;
  std::deque<factor::expr::Expr> el, eo; // 纯表达式根 (不带方向) 两表各一份
  Roots rl, ro;
  for (const std::string &s : exprs) {
    rl.add_plain(el.emplace_back(lt.reparse(factor::expr::unsigned_of(s))));
    ro.add_plain(eo.emplace_back(ot.reparse(factor::expr::unsigned_of(s))));
  }
  const size_t E = exprs.size();
  ForestPass<Probes<>> po(orig, rule::Holds::of({ot.y.holds.k[0]}), std::move(ro));
  Job jo;
  if (open_job(F, orig, po.need(), jo) != Rc::Ok)
    return;
  const size_t n = jo.dm.stat_days(), k = std::min(kLiftCheckDays, n), A = static_cast<size_t>(jo.A());
  const Days win{n - k, n};
  const base::Ymd cut = jo.dm.dates[jo.dm.warm + n - k];
  const int S = ot.seg;
  struct Plane {
    std::vector<float> v;
    std::vector<uint8_t> m;
  };
  std::map<base::Ymd, std::vector<Plane>> want; // 原层: 日期 → [式] 当日 [lv 行][A]
  if (run_job(F, jo, po, [&](const Block &c) {
                for (size_t e = 0; e < E; ++e) {
                  const factor::HostPlane *p = po.plane(F, static_cast<int>(e));
                  if (!p)
                    continue;
                  for (int t = c.s.t_lo; t < c.s.t_hi(); ++t) {
                    const base::Ymd d = jo.dm.dates[c.ck.d0 + static_cast<size_t>(t / S)];
                    if (d < cut)
                      continue;
                    std::vector<Plane> &es = want[d];
                    es.resize(E);
                    Plane &w = es[e];
                    w.v.resize(static_cast<size_t>(S) * A), w.m.resize(static_cast<size_t>(S) * A);
                    const size_t src = static_cast<size_t>(t) * A, dst = static_cast<size_t>(t % S) * A;
                    std::copy_n(p->v.data() + src, A, w.v.data() + dst);
                    std::copy_n(p->m.data() + src, A, w.m.data() + dst);
                  }
                } }, win) != Rc::Ok)
    return;
  ForestPass<Probes<>> pl(lifted, rule::Holds::of({lt.y.holds.k[0]}), std::move(rl));
  Job jl;
  if (open_job(F, lifted, pl.need(), jl) != Rc::Ok)
    return;
  assert(jl.dm.rs.axis.ids == jo.dm.rs.axis.ids && jl.dm.stat_dates() == jo.dm.stat_dates() && "提频对拍: 两作用域的资产轴 / 评估期须同");
  const int G = lt.seg;
  run_job(
      F, jl, pl,
      [&](const Block &c) {
        for (size_t e = 0; e < E; ++e) {
          const factor::HostPlane *p = pl.plane(F, static_cast<int>(e));
          for (int t = c.s.t_lo; t < c.s.t_hi(); ++t) {
            const int m = t % G;
            const auto it = want.find(jl.dm.dates[c.ck.d0 + static_cast<size_t>(t / G)]);
            if (!lt.lift.end(m) || it == want.end() || it->second[e].m.empty())
              continue;
            const Plane &w = it->second[e];
            const size_t g = static_cast<size_t>(t) * A, o = static_cast<size_t>(lt.lift.row(m)) * A;
            [[maybe_unused]] bool same = p != nullptr; // 原层好的根在提频表上也须好
            for (size_t a = 0; same && a < A; ++a)
              same = p->m[g + a] == w.m[o + a] && (!w.m[o + a] || p->v[g + a] == w.v[o + a]);
            assert(same && "提频对拍: lv 行末的提频值与原层不等");
          }
        }
      },
      win);
}

} // namespace alpha::factors
