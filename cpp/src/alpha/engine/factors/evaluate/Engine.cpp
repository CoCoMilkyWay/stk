// Engine — engine_space / plan_forest; include 因子 CPU 后端头, 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/engine/factors/evaluate/Engine.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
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
  const factor::expr::Dag &d = F.d;
  assert(!d.roots.empty() && d.features.size() == F.leaves.size());
  assert(why.size() == d.roots.size() && "why = 各根的已知坏因 (空 = 未坏)");
  const size_t N = d.nodes.size();
  std::vector<std::string> err(F.guards.empty() ? 0 : N);
  for (const auto &[i, arg, f, dom] : F.guards) {
    if (!err[i].empty())
      continue;
    const Leaf *lf = c.x.find(F.leaves[f]);
    assert(lf && "叶不在块上 (Job::x)");
    const auto [it, fresh] = lf->dom.try_emplace(dom);
    if (fresh)
      it->second = out_of_dom(ex, *lf, dom);
    if (!it->second.empty())
      err[i] = std::string(factor::expr::kOps[d.nodes[i].op].name) + " 第 " + std::to_string(arg + 1) + " 元要求 " + factor::dom_name(dom) + ", 特征 " + d.features[f] + " 含越界值 " + it->second;
  }
  need.assign(N, 0);
  int good = 0;
  for (size_t k = 0; k < d.roots.size(); ++k) {
    if (!why[k].empty())
      continue;
    const std::vector<int> &sub = F.sub[k];
    if (!err.empty())
      for (const int i : sub)
        if (!err[i].empty()) {
          why[k] = err[i];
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

} // namespace alpha::factors
