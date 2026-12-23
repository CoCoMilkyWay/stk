#include "lib/factor/expr/Shape.hpp"

#include <cstdio>
#include <cstdlib>
#include <utility>

namespace factor::expr {

std::string operand_tex(const OpInfo &o) {
  static constexpr const char *kVar[3] = {"x", "y", "z"};
  std::string s;
  if (nary(o)) {
    s += R"tex(x_1, \dots, x_N \in )tex";
    s += dom_tex(o.in[0]);
    s += R"tex(\; (2 \le N \le )tex" + std::to_string(kLrN) + ")";
  }
  for (int i = 0; i < o.arity;) {
    int j = i + 1;
    while (j < o.arity && o.in[j] == o.in[i])
      ++j;
    if (!s.empty())
      s += ",\\; ";
    for (int k = i; k < j; ++k)
      s += (k > i ? ", " : "") + std::string(kVar[k]);
    s += " \\in ";
    s += dom_tex(o.in[i]);
    i = j;
  }
  bool in_params = false; // 元 → 参数用 ";\;", 参数之间用 ",\;"
  const auto sep = [&] {
    if (!s.empty())
      s += in_params ? ",\\; " : ";\\; ";
    in_params = true;
  };
  if (has_d(o.t)) {
    sep();
    s += R"tex(d{=}⟨d⟩ \in \mathbb{Z}_{+})tex";
  }
  if (o.kdom == KDom::TOD) {
    sep();
    s += kdom_tex(o.kdom);
  } else if (has_k(o.kdom)) {
    sep();
    s += R"tex(k{=}⟨k⟩ \in )tex";
    s += kdom_tex(o.kdom);
  }
  if (has_h(o.t, o.arity)) {
    sep();
    s += R"tex(h{=}⟨h⟩)tex";
  }
  if (has_w(o.t, o.arity)) {
    sep();
    s += R"tex(w{=}⟨w⟩ \in \mathbb{R}^N)tex";
  }
  return s;
}

std::string k_text(double v) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%g", v);
  return buf;
}
float kv_of(double v) { return static_cast<float>(std::strtod(k_text(static_cast<float>(v)).c_str(), nullptr)); }
namespace detail {
// 项之间 ", " 分隔: 序列参数 (不含目标叶) → d → k → k2 → h → w (与 OpTable operand 列同序)
void sep(std::string &s, bool &first) {
  if (!first)
    s += ", ";
  first = false;
}
} // namespace detail

namespace {
// 算子参数段接在序列参数之后; 自由参数打 键[:名], n_w = w 的分量数
void params_text(const OpInfo &o, const Param &p, uint8_t free, const std::string (&tag)[3], int n_w, std::string &s, bool &first) {
  if (declares(o.params, "d")) {
    detail::sep(s, first);
    s += (free & kFreeD) ? "d" + tag_text(tag[0]) : "d=" + std::to_string(p.d);
  }
  if (declares(o.params, "k")) {
    detail::sep(s, first);
    s += (free & kFreeK) ? "k" + tag_text(tag[1]) : "k=" + k_text(p.k);
  }
  if (declares(o.params, "k2")) {
    detail::sep(s, first);
    s += (free & kFreeK2) ? std::string("k2") : "k2=" + k_text(p.k2);
  }
  if (declares(o.params, "h")) {
    detail::sep(s, first);
    s += (free & kFreeH) ? std::string("h") : "h=" + std::string(hold_token(p.h));
  }
  if (declares(o.params, "w")) {
    detail::sep(s, first);
    if (free & kFreeW) {
      s += "w" + tag_text(tag[2]);
    } else {
      s += "w=[";
      for (int a = 0; a < n_w; ++a)
        s += (a ? ", " : "") + k_text(p.w[a]);
      s += ']';
    }
  }
}
} // namespace

namespace detail {
int Shape::of(int i) {
  if (id[static_cast<size_t>(i)] >= 0)
    return id[static_cast<size_t>(i)];
  const Node &n = e_.nodes[static_cast<size_t>(i)];
  std::string key = n.op < 0 ? "@" + n.feature : std::string(kOps[n.op].name) + "(";
  if (n.op >= 0) {
    bool first = true;
    for (int a = 0; a < n.n_args; ++a)
      if (!e_.nodes[static_cast<size_t>(n.args[a])].target)
        sep(key, first), key += std::to_string(of(n.args[a]));
    params_text(kOps[n.op], n.p, n.free, n.tag, n.n_args, key, first);
    key += ')';
  }
  const auto [it, fresh] = m_.emplace(std::move(key), static_cast<int>(rep.size()));
  if (fresh)
    rep.push_back(i);
  return id[static_cast<size_t>(i)] = it->second;
}
} // namespace detail

std::string to_str(const Expr &e, int i) {
  detail::Shape sh(e);
  sh.of(i);
  const size_t S = sh.rep.size();
  std::vector<int> refs(S, 0), label(S, 0);
  std::vector<uint8_t> seen(S, 0);
  const auto count = [&](const auto &self, int n) -> void { // 各结构只数一遍 (同结构的另一节点子结构相同)
    const Node &x = e.nodes[static_cast<size_t>(n)];
    if (std::exchange(seen[static_cast<size_t>(sh.id[static_cast<size_t>(n)])], 1))
      return;
    for (int a = 0; a < x.n_args; ++a)
      if (!e.nodes[static_cast<size_t>(x.args[a])].target)
        ++refs[static_cast<size_t>(sh.id[static_cast<size_t>(x.args[a])])], self(self, x.args[a]);
  };
  count(count, i);
  std::string defs;
  int n_def = 0;
  const auto emit = [&](const auto &self, int n, std::string &s) -> void {
    const Node &x = e.nodes[static_cast<size_t>(n)];
    const size_t id = static_cast<size_t>(sh.id[static_cast<size_t>(n)]);
    if (x.op < 0) {
      s += x.feature;
      return;
    }
    if (label[id]) {
      s += "$" + std::to_string(label[id]);
      return;
    }
    const OpInfo &o = kOps[x.op];
    std::string b = std::string(o.name) + "(";
    bool first = true;
    for (int a = 0; a < x.n_args; ++a)
      if (!e.nodes[static_cast<size_t>(x.args[a])].target)
        detail::sep(b, first), self(self, x.args[a], b);
    params_text(o, x.p, x.free, x.tag, x.n_args, b, first);
    b += ')';
    if (refs[id] < 2) {
      s += b;
      return;
    }
    label[id] = ++n_def;
    defs += "$" + std::to_string(n_def) + " = " + b + "; ";
    s += "$" + std::to_string(n_def);
  };
  std::string root;
  emit(emit, i, root);
  return defs + root;
}

std::string wrapped(const Expr &e, int op) {
  assert(kOps[op].arity == 1 && !kOps[op].params[0] && "只套无参数的一元算子");
  Expr x;
  x.neg = e.neg;
  x.nodes.resize(1);
  x.nodes[0].op = op, x.nodes[0].n_args = 1, x.nodes[0].args[0] = 1;
  for (Node n : e.nodes) {
    for (int a = 0; a < n.n_args; ++a)
      ++n.args[a];
    x.nodes.push_back(std::move(n));
  }
  return canon_of(x);
}

} // namespace factor::expr
