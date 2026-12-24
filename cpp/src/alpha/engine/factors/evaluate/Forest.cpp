#include "alpha/engine/factors/evaluate/Forest.hpp"
#include "lib/factor/search/Space.hpp"
#include <algorithm>
#include <cassert>
#include <utility>

namespace alpha::factors {

Forest plant_forest(const FeatureTable &ft, std::span<const Root> rs, bool need_x, std::span<const factor::expr::Expr *const> plain) {
  assert(!rs.empty() || !plain.empty());
  std::vector<factor::expr::DagRoot> es;
  es.reserve(rs.size() + plain.size());
  for (const Root &x : rs) {
    const auto &root = x.e->root();
    assert(root.op >= 0 && root.n_args >= 1 && "因子根须是归一算子");
    // 同一池内 CsRank 保序、保并列、保掩码。Stat 直接排原值; 要池外分位时仍须先算根值。
    constexpr int rank = factor::expr::op_index("CsRank");
    const bool direct = !need_x && root.op == rank && x.m.f == factor::stat::Frame::Cs;
    es.push_back({*x.e, direct ? root.args[0] : 0});
  }
  for (const factor::expr::Expr *e : plain)
    es.push_back({*e});
  Forest o{.d = factor::expr::build_forest(es, !plain.empty()), .r = {rs.begin(), rs.end()}};
  o.leaves = ft.x.ids(o.d.features);
  o.at.resize(o.d.nodes.size());
  for (int i = 0; i < static_cast<int>(o.d.nodes.size()); ++i) {
    const auto &node = o.d.nodes[i];
    if (node.op < 0 || node.fu.n)
      continue;
    const auto &op = factor::expr::kOps[node.op];
    assert(node.n_in == op.arity || factor::expr::nary(op));
    for (int j = 0; j < node.n_in; ++j) {
      const auto &in = o.d.nodes[node.in[j]];
      const auto dom = factor::expr::in_of(op, j);
      if (in.op < 0 && factor::dom_strict(dom))
        o.guards.push_back({i, j, in.feature, dom});
    }
  }
  for (size_t k = 0; k < o.r.size(); ++k) {
    const int i = o.d.roots[k];
    o.r[k].alpha = es[k].node ? i : o.d.nodes[i].in[0];
    o.at[static_cast<size_t>(i)].push_back(static_cast<int>(k));
  }
  for (const int i : o.d.roots)
    o.sub.push_back(o.d.subtree(i));
  return o;
}

Roots::Roots(const FeatureTable &ft, std::span<const FactorRef> refs) {
  for (const FactorRef &x : refs)
    add(ft, x);
}

int Roots::add(factor::expr::Expr e, const factor::stat::Mode &m) {
  assert(plain.empty() && "因子根在纯表达式根之前");
  size_t k = 0;
  while (k < r.size() && (r[k].e->canon != e.canon || !(r[k].m == m)))
    ++k;
  if (k == r.size())
    r.push_back({&es.emplace_back(std::move(e)), m});
  of.push_back(static_cast<int>(k));
  return static_cast<int>(of.size() - 1);
}

int Roots::add(const FeatureTable &ft, const FactorRef &x) {
  factor::expr::Expr e = ft.reparse(x.expr);
  const factor::stat::Mode m{x.frame, factor::expr::dir_of(e), x.ret, x.at};
  return add(std::move(e), m);
}

int Roots::add_plain(const factor::expr::Expr &e) {
  assert(!e.neg && "纯表达式根只取平面, 不带方向");
  plain.push_back(&e);
  of.push_back(static_cast<int>(r.size() + plain.size() - 1));
  return static_cast<int>(of.size() - 1);
}

int Roots::look(int seg) const {
  int look = 0;
  for (const Root &x : r)
    look = std::max(look, factor::search::space::lookback(*x.e, seg));
  for (const factor::expr::Expr *e : plain)
    look = std::max(look, factor::search::space::lookback(*e, seg));
  return look;
}

std::vector<Forest> Roots::plant(const FeatureTable &ft, int batch, bool need_x) const {
  const size_t R = r.size(), b = static_cast<size_t>(batch), n = std::max((R + b - 1) / b, plain.empty() ? size_t{0} : size_t{1});
  std::vector<Forest> fs;
  for (size_t i = 0; i < n; ++i) {
    const size_t b0 = i * b;
    fs.push_back(plant_forest(ft, std::span<const Root>(r).subspan(b0, std::min(b, R - b0)), need_x,
                              i + 1 == n ? std::span<const factor::expr::Expr *const>(plain) : std::span<const factor::expr::Expr *const>{}));
  }
  return fs;
}

} // namespace alpha::factors
