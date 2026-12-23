#include "lib/factor/expr/Expr.hpp"

#include <algorithm>
#include <map>
#include <utility>

namespace factor::expr {

const char *layer_ok(const OpInfo &o, int seg) {
  assert(is_seg(seg));
  if (seg == 1 && o.t == T::EXPAND)
    return "日层每日一行, 段内 expanding (…Cum) 恒是单点; 跨日统计用 …Roll";
  if (seg == 1 && o.kdom == KDom::TOD)
    return "日层每日一行, 无日内时段可选";
  return nullptr;
}

const char *check_params(const OpInfo &o, const Param &p, int seg) {
  assert(is_seg(seg));
  if (has_d(o.t) && (p.d < 1 || p.d > kMaxD))
    return "d 须为 1..kMaxD (255 行) 的整数; 更长的窗口请降到更粗的层上做";
  if (has_d(o.t) && p.d < roll_d_min(o.name))
    return roll_d_min(o.name) == 2 ? "d 须 ≥ 2: 单样本窗恒为中性值" : (roll_d_min(o.name) == 3 ? "d 须 ≥ 3: 偏度要 3 个样本, 更短恒为 0" : "d 须 ≥ 4: 峰度要 4 个样本, 更短恒为 0");
  if (has_h(o.t, o.arity) && !hold_ok(p.h, geo_of(seg)))
    return "h 须为本层合法的持有期 (日内持有期须为本层行宽的整倍数)";
  if (has_w(o.t, o.arity))
    for (const float w : p.w)
      if (!std::isfinite(w))
        return "w 的分量须有限";
  if (has_k(o.kdom)) {
    const float k = p.k;
    if (!std::isfinite(k))
      return "k 须有限";
    switch (o.kdom) {
    case KDom::NONE:
    case KDom::ANY:
      break;
    case KDom::GE0:
      if (!(k >= 0.f))
        return "k 须 ≥ 0";
      break;
    case KDom::GT0:
      if (!(k > 0.f))
        return "k 须 > 0";
      break;
    case KDom::OPEN01:
      if (!(k > 0.f && k < 1.f))
        return "k 须在 (0, 1)";
      break;
    case KDom::OPEN0_CLOSED1:
      if (!(k > 0.f && k <= 1.f))
        return "k 须在 (0, 1]";
      break;
    case KDom::OPEN0_HALF:
      if (!(k > 0.f && k < 0.5f))
        return "k 须在 (0, 1/2)";
      break;
    case KDom::POSINT_GROUP:
      if (!(is_int(k) && k >= 1.f && k <= static_cast<float>(kMaxGroup)))
        return "k 须为 1..kMaxGroup 的整数 (桶数)";
      break;
    case KDom::TOD:
      if (!(is_int(k) && is_int(p.k2) && k >= 0.f && k < p.k2 && p.k2 <= static_cast<float>(seg)))
        return "须 0 ≤ k < k2 ≤ S (本层每段行数), 皆整数";
      break;
    }
  }
  return nullptr;
}

Expr Expr::placeholder() const {
  Expr out = *this;
  for (Node &n : out.nodes) {
    assert(!(n.free & kFreeH) && "h 自由的模板缺目标叶, 先 bind_hold");
    n.free = 0;
  }
  out.canon = canon_of(out);
  return out;
}

bool instance_of(const Expr &t, const Expr &x, std::vector<int> *map, const rule::HoldId *hold) {
  if (x.is_template())
    return false;
  std::vector<int> local, &to = map ? *map : local;
  to.assign(t.nodes.size(), -1);
  const auto same = [&](const auto &self, int i, int j) -> bool {
    to[static_cast<size_t>(i)] = j;
    const Node &a = t.nodes[static_cast<size_t>(i)], &b = x.nodes[static_cast<size_t>(j)];
    // 自由 h 在具体式上多一个末元 (解析器按 h 生成的目标叶)。
    const bool bind = a.free & kFreeH;
    if (a.op != b.op || a.feature != b.feature || a.target != b.target || a.n_args + bind != b.n_args)
      return false;
    if (bind && (!hold || b.p.h != *hold || !x.nodes[b.args[a.n_args]].target))
      return false;
    for (int s = 0; s < a.n_args; ++s)
      if (!self(self, a.args[s], b.args[s]))
        return false;
    if (a.op < 0)
      return true;
    const OpInfo &o = kOps[a.op];
    if (declares(o.params, "d") && !(a.free & kFreeD) && a.p.d != b.p.d)
      return false;
    if (declares(o.params, "k") && !(a.free & kFreeK) && a.p.k != b.p.k)
      return false;
    if (declares(o.params, "k2") && !(a.free & kFreeK2) && a.p.k2 != b.p.k2)
      return false;
    if (declares(o.params, "h") && !(a.free & kFreeH) && a.p.h != b.p.h)
      return false;
    return !(declares(o.params, "w") && !(a.free & kFreeW) && !std::equal(a.p.w, a.p.w + a.n_args, b.p.w));
  };
  if (!same(same, 0, 0))
    return false;
  // 同名参数只占一个搜索维，读回的各处也须同值。
  std::map<std::string_view, const Node *> named[3];
  for (size_t i = 0; i < t.nodes.size(); ++i) {
    const Node &a = t.nodes[i], &b = x.nodes[to[i]];
    for (int k = 0; k < 3; ++k)
      if (!a.tag[k].empty()) {
        const auto [it, fresh] = named[k].try_emplace(a.tag[k], &b);
        const Param &p = it->second->p;
        if (!fresh && (k == 0 ? p.d != b.p.d : k == 1 ? p.k != b.p.k
                                                      : !std::equal(p.w, p.w + b.n_args, b.p.w)))
          return false;
      }
  }
  return true;
}

bool tmpl_ok(const Expr &e, std::string &err) {
  if (e.neg) {
    err = "模板不带方向 (前导 -): 方向由 Search 定, 写进权重";
    return false;
  }
  if (e.n_ops > kMaxOps) {
    err = "写出的算子 " + std::to_string(e.n_ops) + " 个 (复用的只计一次), 上限 " + std::to_string(kMaxOps) + ": 换更直接的叶或写法, 不靠堆成分";
    return false;
  }
  for (size_t i = 0; i < e.nodes.size(); ++i) {
    const Node &n = e.nodes[i];
    if (n.op < 0)
      continue;
    const OpInfo &o = kOps[n.op];
    const auto fixed = [&](const char *key, uint8_t bit) { return declares(o.params, key) && !(n.free & bit); };
    const bool root_d = i == 0 && n.op == kTsRoot, const_k = o.arity == 0 && (o.kdom == KDom::ANY || o.kdom == KDom::GE0);
    const char *key = fixed("d", kFreeD) && !root_d    ? "d"
                      : fixed("k", kFreeK) && !const_k ? "k"
                      : fixed("k2", kFreeK2)           ? "k2"
                      : fixed("w", kFreeW)             ? "w"
                                                       : nullptr;
    if (key) {
      err = std::string(o.name) + " 的 " + key + " 写了数字: 模板参数一律写裸键 " + key + ", 全部交给 Search (不同子式要同一个搜索维写 键:名)";
      return false;
    }
  }
  return true;
}

bool free_hold(const Expr &e) {
  for (const Node &n : e.nodes)
    if (n.free & kFreeH)
      return true;
  return false;
}

std::string bind_hold(const Expr &e, rule::HoldId hold) {
  Expr x = e;
  for (Node &n : x.nodes)
    if (n.free & kFreeH) {
      n.free = static_cast<uint8_t>(n.free & ~kFreeH);
      n.p.h = hold;
    }
  return canon_of(x);
}

namespace {
// 节点值是否沿资产轴 a 变异 (结构推导): 特征叶变异; 算子节点 = 非截面广播 (out ≠ BCAST) 且任一输入变异
//   (无特征叶的纯参数树 → 恒 false; TsTodMask 只看 t_D, 每 t 全资产同值)
bool varies_a(const Expr &e, int i) {
  const Node &n = e.nodes[static_cast<size_t>(i)];
  if (n.op < 0)
    return true;
  if (kOps[n.op].out == Dom::BCAST)
    return false;
  for (int k = 0; k < n.n_args; ++k)
    if (!e.nodes[static_cast<size_t>(n.args[k])].target && varies_a(e, n.args[k]))
      return true;
  return false;
}

} // namespace

// seg = 因子所在层的每段行数 (TS 根的 d = stat::ts_norm_d(seg))
bool root_frame(const Expr &e, int seg, stat::Frame &out, std::string &err) {
  const Node &r = e.root();
  const int nd = stat::ts_norm_d(seg);
  stat::Frame f;
  if (cs_root(r.op)) {
    f = stat::Frame::Cs;
  } else if (r.op == kTsRoot) {
    if (r.free & kFreeD) {
      err = "TS 口径根 TsRankRoll 的 d 是口径定义, 须写死 " + std::to_string(nd) + ", 不能是自由参数";
      return false;
    }
    if (r.p.d != nd) {
      err = "TS 口径根 TsRankRoll 的 d 须为 " + std::to_string(nd) + " (本层 " + std::to_string(nd / seg) + " 个交易日), 现为 " + std::to_string(r.p.d);
      return false;
    }
    f = stat::Frame::Ts;
  } else {
    err = "根须是归一算子: CsRank / CsNormRank / CsZ (截面口径) 或 TsRankRoll(d=" + std::to_string(nd) + ") (时序口径)";
    return false;
  }
  assert(kOps[r.op].arity == 1); // 归一算子都是一元
  const int in = r.args[0];
  const Node &n = e.nodes[static_cast<size_t>(in)];
  if (n.op >= 0 && dom_discrete(kOps[n.op].out)) {
    err = std::string("根的输入 ") + kOps[n.op].name + " 是离散值域 (0/1 掩码 / 符号 / 桶号), 分位只有几个取值 (退化); 先套窗口统计 (如 TsMeanRoll) 再归一";
    return false;
  }
  if (!varies_a(e, in)) {
    err = std::string("根的输入 ") + (n.op >= 0 ? kOps[n.op].name : n.feature.c_str()) + " 沿资产轴不变异 (无特征叶或被截面广播量抹平), 每 t 截面全相同 (退化)";
    return false;
  }
  out = f;
  return true;
}

} // namespace factor::expr
