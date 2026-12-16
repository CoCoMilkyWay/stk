#pragma once

// =============================================================================
// Search 的参数空间 (纯逻辑, 无后端, 无 IO; 点从哪来, 点有多好见 Contract.hpp【目标】): 表达式 → 可搜参数槽 → 统一坐标 + 闭区间 → 低差异采样
// =============================================================================
//   【槽】模板表达式 (Expr.hpp 自由参数: 裸键名 d / k / k2 / w) 每个节点的每个自由参数各一槽 (复用的写法展开后各是各的节点: 各处各自的槽), 裸 w 每个特征元一槽
//     (N 元节点的输出只差方向 (proj) 时首元的权定为 1, 不是槽); 绑定的自由参数 (键:名) 同键同名的各节点合一槽 (首见节点定区间, 其余为 peers, 落值一并写);
//     因子基的模板参数全部是槽 (Expr.hpp tmpl_ok); 写数字的只有定义 (TS 口径根的 d / TsConst 的 k), 不搜.
//     h (N 元回归的持有期) 不是槽: 调用方先落到所搜持有期 (expr::bind_hold), 这里只收 h 已具体的树.
//   【坐标与区间】每槽一维坐标 u, 单调; 区间两端全由已有常数推出 (不设跨度常数). 变换按参数含义选 (见 to_v):
//       d (ROLL 窗长)              log2      [d_min, kMaxD]            (d_min = Contract roll_d_min: 更短的窗恒为中性值; 绑定组取各处之大)
//       TsMeanEma 系数             log2      [2/(kMaxD+1), 1]          (对标窗长 ≤ kMaxD, 与 d 同口径)
//       CsWinsor 缩尾              log2      [1/A, 1/2)                (少于一只等于不缩)
//       CsBucket 桶数              log2      [1, min(kMaxGroup, A)]
//       岭强度 (N 元回归)          log2      [1/A, A]                  (相对平均特征方差: 近 OLS ↔ 近单特征 IC 加权)
//       分位 (0,1)                 logit     [1/n, 1 − 1/n]            (n = 分位所取的样本数: 截面 A / 滚窗 d, 自由 d 取 kMaxD)
//       阈值 TsGt / 截断 TsClip    logit分位 [1/A, 1 − 1/A]            (k = 输入分布 (TsClip: |x|) 的分位, 分位表 qtab 由调用方装载后
//                                                                       set_qtab; 平均每行触发 1 只为界)
//       日内时段 TsTodMask         行        [0, S]
//       N 元定权的权 w_i, proj     tan       [−A, A]  (i ≥ 2)          (w_1 = 1: 根归一抹掉整体尺度, Search 逐点定方向抹掉正负, 余下 N − 1 维即全部方向;
//                                                                       u = 与首元的夹角, N = 2 时均匀铺满半圆; 比 A 大 = 首元贡献不到一个秩位)
//                         其余     线性      [−1, 1]                   (与别的量相加 / 比大小时尺度与正负都有意义, 每元一槽)
//     proj = 节点输出整体乘非零常数 c 只让因子差个方向 (c < 0): 直接作根的输入, 或经保比算子 (kProjOps: 输出随该元同乘 c 或 1/c, 至多变号) 一路接到根的输入 /
//            CsLinRankRoll 或裸 w 的 CsLinRankFix 的一元 (is_proj).
//     A = 池内平均有效资产数 (首块逐行门控格数的均值, 与持有期无关: 同一模板各档的区间同一份). 整数参数 (d / 桶数 / 时段) 取整回去.
//     中性坐标 u0: 调用方定分位表时, 其他槽取它 (区间中点; 分位 / 阈值 = 中位; 时段 = 全天不掩; 权 = 与首元等权 1).
//   【采样】评的点 = R_d 低差异序列 (frac(o_j + n·α), α_j = φ_P^{−j}, φ_P 为 x^{P+1} = x + 1 的正根) 映射到各槽区间:
//     起点 o_j 由模板规范串散列出 (seed_of / offset_of): 同一模板恒评同一组点 (可复现), 自由参数个数相同的不同模板错开;
//     平移不改低差异性, 任意 P 每槽 N 个不同取值 (P 大也不退化). 点数 n_init(P, 力度) (Config: 力度按槽数对数增长) 是唯一的预算量;
//     序列前缀一致: 力度大的点集包含力度小的.
//   出错策略: 只 assert (表达式来自已校验的因子行).
// =============================================================================

#include "factor/Contract.hpp"
#include "factor/Expr.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <iterator>
#include <string>
#include <string_view>
#include <vector>

namespace factor::search::space {

enum class Key : uint8_t { D,
                           K,
                           K2,
                           W };
inline constexpr const char *key_name(Key k) { return k == Key::D ? "d" : k == Key::K ? "k"
                                                                      : k == Key::K2  ? "k2"
                                                                                      : "w"; }

struct Slot {
  int node = -1;          // Expr::nodes 下标 (算子节点; 绑定组的首见节点)
  std::vector<int> peers; // 绑定组的其余节点 (同键同名, put 一并落值)
  std::string tag;        // 绑定名 (空 = 独立)
  Key key = Key::D;
  int wi = 0;                    // w 槽: 特征元下标
  bool proj = false;             // w 槽: N 元节点的输出只差方向 (首元的权定为 1, 不是槽; 坐标 tan)
  KDom kdom = KDom::NONE;        // k 域 (d / w 槽不看)
  bool integer = false;          // 值取整
  double u_lo = 0.0, u_hi = 0.0; // 闭区间 (开端点由 check_params 否决)
  double u0 = 0.0;               // 中性坐标 (见文件头【坐标与区间】)
  std::vector<float> qtab;       // ANY / GE0: 输入分布的升序抽样 (set_qtab 后有效; GE0 存 |x|)
  std::string name;              // "<Op>.<key>" / "<Op>.w<i>" (显示, i 从 1 起)
};

// ANY / GE0 槽的坐标是输入分布的分位 (调用方装载后 set_qtab)
inline bool needs_qtab(const Slot &s) { return (s.key == Key::K || s.key == Key::K2) && (s.kdom == KDom::ANY || s.kdom == KDom::GE0); }
inline bool ready(const Slot &s) { return !needs_qtab(s) || !s.qtab.empty(); }

inline double logit(double p) { return std::log(p / (1.0 - p)); }
inline double sigmoid(double u) { return 1.0 / (1.0 + std::exp(-u)); }

// 升序表 q 处的分位 (线性插值)
inline double quantile(const std::vector<float> &t, double q) {
  assert(t.size() >= 2 && q >= 0.0 && q <= 1.0);
  const double x = q * static_cast<double>(t.size() - 1);
  const size_t i = std::min(static_cast<size_t>(x), t.size() - 2);
  const double f = x - static_cast<double>(i);
  return t[i] + f * (static_cast<double>(t[i + 1]) - t[i]);
}

// ---- 坐标 → 参数值 ----
inline double to_v(const Slot &s, double u) {
  double v = 0.0;
  if (s.key == Key::D) {
    v = std::exp2(u);
  } else if (s.key == Key::W) {
    v = s.proj ? std::tan(u) : u;
  } else {
    switch (s.kdom) {
    case KDom::OPEN01:
      v = sigmoid(u);
      break;
    case KDom::OPEN0_CLOSED1:
    case KDom::OPEN0_HALF:
    case KDom::POSINT_GROUP:
    case KDom::GT0:
      v = std::exp2(u);
      break;
    case KDom::GE0:
    case KDom::ANY:
      assert(!s.qtab.empty() && "阈值槽未装分位表 (set_qtab)");
      v = quantile(s.qtab, sigmoid(u));
      break;
    case KDom::TOD:
      v = u;
      break;
    case KDom::NONE:
      assert(false);
    }
  }
  return s.integer ? std::round(v) : v;
}

// 保比算子: 任一元同乘非零常数 c, 输出同乘 c / 1/c 或只变号 (见文件头 proj)
inline constexpr std::string_view kProjOps[] = {"TsMul", "TsDiv", "TsNeg", "CsZ", "CsNormRank", "TsZRoll", "TsSumRoll", "TsMeanRoll", "TsWmaRoll", "TsMeanEma", "TsDelayRoll", "TsDeltaRoll"};

// 节点 i 的输出只差方向: 沿每条父链都只经保比算子, 到根 (归一算子, 一元) 的输入为止; 或接进截面线性序合成的一元
// (先取秩抹掉尺度; 正负 = 该元的权变号: CsLinRankRoll 回归自定, CsLinRankFix 的裸 w 区间对称). 复用的子式有多个父, 条条都须如此
inline bool is_proj(const expr::Expr &e, int i) {
  if (e.nodes[0].op < 0 || i == 0)
    return false;
  for (size_t p = 0; p < e.nodes.size(); ++p) {
    const expr::Node &pn = e.nodes[p];
    if (pn.op < 0 || std::find(pn.args, pn.args + pn.n_args, i) == pn.args + pn.n_args || p == 0)
      continue;
    const std::string_view name = expr::kOps[pn.op].name;
    if (name == "CsLinRankRoll" || (name == "CsLinRankFix" && (pn.free & expr::kFreeW)))
      continue;
    if (std::find(std::begin(kProjOps), std::end(kProjOps), name) == std::end(kProjOps) || !is_proj(e, static_cast<int>(p)))
      return false;
  }
  return true;
}

// 模板的可搜槽 = 自由参数 (节点序); 具体表达式 → 空. seg = 因子所在层 (TOD 区间按本层行); a = 池内平均有效资产数 (区间端点)
inline std::vector<Slot> slots_of(const expr::Expr &e, int seg, double a) {
  assert(a > 2.0);
  const Geo g = geo_of(seg);
  std::vector<Slot> out;
  for (size_t i = 0; i < e.nodes.size(); ++i) {
    const expr::Node &n = e.nodes[i];
    assert(!(n.free & expr::kFreeH) && "h 须先落值 (bind_hold)");
    if (n.op < 0 || !n.free)
      continue;
    const expr::OpInfo &o = expr::kOps[n.op];
    const bool proj = (n.free & expr::kFreeW) && is_proj(e, static_cast<int>(i));
    const auto add = [&](Key key, int wi = 0) {
      const int ti = expr::tag_ix(key_name(key));
      const std::string tg = ti >= 0 ? n.tag[ti] : std::string(); // k2 不可绑定
      if (!tg.empty())
        for (Slot &q : out)
          if (q.key == key && q.wi == wi && q.tag == tg) {
            q.peers.push_back(static_cast<int>(i));
            if (key == Key::D) { // 同绑一维的窗长取各处下限之大
              q.u_lo = std::max(q.u_lo, std::log2(static_cast<double>(roll_d_min(o.name))));
              q.u0 = 0.5 * (q.u_lo + q.u_hi);
            }
            return;
          }
      Slot s;
      s.tag = tg;
      s.node = static_cast<int>(i);
      s.key = key;
      s.wi = wi;
      s.kdom = o.kdom;
      s.name = std::string(o.name) + "." + key_name(key) + (key == Key::W ? std::to_string(wi + 1) : "") + expr::tag_text(tg);
      if (key == Key::D) {
        s.integer = true;
        s.u_lo = std::log2(static_cast<double>(roll_d_min(o.name))), s.u_hi = std::log2(static_cast<double>(kMaxD));
      } else if (key == Key::W) {
        s.proj = proj;
        s.u_hi = proj ? std::atan(a) : 1.0, s.u_lo = -s.u_hi;
      } else {
        switch (o.kdom) {
        case KDom::OPEN01: { // 分位所取的样本数: 截面 = A; 滚窗 = d (自由 d 取上界)
          const double m = o.a == A::ALL ? a : static_cast<double>((n.free & expr::kFreeD) ? kMaxD : n.p.d);
          s.u_hi = m > 2.0 ? logit(1.0 - 1.0 / m) : 0.0;
          s.u_lo = -s.u_hi;
          break;
        }
        case KDom::ANY:
        case KDom::GE0:
          s.u_hi = logit(1.0 - 1.0 / a);
          s.u_lo = -s.u_hi;
          break;
        case KDom::OPEN0_CLOSED1:
          s.u_lo = std::log2(2.0 / (kMaxD + 1)), s.u_hi = 0.0;
          break;
        case KDom::OPEN0_HALF:
          s.u_lo = -std::log2(a), s.u_hi = -1.0;
          break;
        case KDom::POSINT_GROUP:
          s.integer = true;
          s.u_lo = 0.0, s.u_hi = std::log2(std::min(static_cast<double>(kMaxGroup), a));
          break;
        case KDom::GT0:
          s.u_hi = std::log2(a);
          s.u_lo = -s.u_hi;
          break;
        case KDom::TOD:
          s.integer = true;
          s.u_lo = 0.0, s.u_hi = static_cast<double>(g.S);
          break;
        case KDom::NONE:
          assert(false);
        }
      }
      s.u0 = key == Key::W                          ? (proj ? std::atan(1.0) : 1.0)
             : o.kdom == KDom::TOD && key != Key::D ? (key == Key::K ? s.u_lo : s.u_hi)
                                                    : 0.5 * (s.u_lo + s.u_hi);
      out.push_back(std::move(s));
    };
    if (n.free & expr::kFreeD)
      add(Key::D);
    if (n.free & expr::kFreeK)
      add(Key::K);
    if (n.free & expr::kFreeK2)
      add(Key::K2);
    if (n.free & expr::kFreeW)
      for (int j = proj ? 1 : 0; j < n.n_args; ++j)
        add(Key::W, j);
  }
  return out;
}

// 模板的可搜槽数 (= slots_of(e, …).size(); 不依赖区间端点, 装库前定采样点数用). 绑定组只计一次
inline int slot_count(const expr::Expr &e) {
  int c = 0;
  std::vector<std::string> seen; // 已计的绑定组 "键:名:元"
  for (size_t i = 0; i < e.nodes.size(); ++i) {
    const expr::Node &n = e.nodes[i];
    if (n.op < 0 || !n.free)
      continue;
    const bool proj = (n.free & expr::kFreeW) && is_proj(e, static_cast<int>(i));
    const auto one = [&](const char *key, int wi) {
      const std::string &tg = n.tag[expr::tag_ix(key)];
      if (!tg.empty()) {
        const std::string id = std::string(key) + ":" + tg + ":" + std::to_string(wi);
        if (std::find(seen.begin(), seen.end(), id) != seen.end())
          return;
        seen.push_back(id);
      }
      ++c;
    };
    if (n.free & expr::kFreeD)
      one("d", 0);
    if (n.free & expr::kFreeK)
      one("k", 0);
    if (n.free & expr::kFreeK2)
      ++c;
    if (n.free & expr::kFreeW)
      for (int j = proj ? 1 : 0; j < n.n_args; ++j)
        one("w", j);
  }
  return c;
}

// 模板子树 i 的最长回看行数 = 沿各条到叶的路径累加窗长: ROLL 取 d (自由 d 取上界 kMaxD; 用 d 而非 d−1 以盖住 Delay / Delta 的 x_{t−d}),
// EXPO 取 kMaxD; N 元回归再加标签实现的滞后 (Hold::reach). EXPAND 段内 reset (块首对齐段首) 不计. seg = 因子所在层
inline int lookback(const expr::Expr &e, int seg, int i = 0) {
  const expr::Node &n = e.nodes[static_cast<size_t>(i)];
  if (n.op < 0)
    return 0;
  const expr::OpInfo &o = expr::kOps[n.op];
  int m = 0;
  for (int a = 0; a < n.n_args; ++a)
    m = std::max(m, lookback(e, seg, n.args[a]));
  const int own = o.t == T::ROLL ? ((n.free & expr::kFreeD) ? kMaxD : n.p.d) : o.t == T::EXPO ? kMaxD
                                                                                              : 0;
  return m + own + (has_h(o.t, o.arity) ? hold_on(n.p.h, geo_of(seg)).reach() : 0);
}

// 阈值槽装上分位表 (升序, ≥ 2 个且不全等: 常量输入调用方先拦)
inline void set_qtab(Slot &s, std::vector<float> t) {
  assert(needs_qtab(s) && t.size() >= 2 && std::is_sorted(t.begin(), t.end()) && t.front() < t.back());
  s.qtab = std::move(t);
}

inline bool in_range(const Slot &s, double u) { return u >= s.u_lo - 1e-9 && u <= s.u_hi + 1e-9; }

// 槽参数落值 v 并清自由位 (不刷 canon); k / k2 / w 落规范串往返值 (expr::kv_of), 评的与写进 weights 的同一个式子; proj 的 w 槽连带首元的权落 1
inline void put(expr::Expr &e, const Slot &s, double v) {
  const auto one = [&](int ni) {
    expr::Node &n = e.nodes[static_cast<size_t>(ni)];
    if (s.key == Key::D) {
      n.p.d = static_cast<int>(v), n.free &= static_cast<uint8_t>(~expr::kFreeD);
    } else if (s.key == Key::K) {
      n.p.k = expr::kv_of(v), n.free &= static_cast<uint8_t>(~expr::kFreeK);
    } else if (s.key == Key::K2) {
      n.p.k2 = expr::kv_of(v), n.free &= static_cast<uint8_t>(~expr::kFreeK2);
    } else {
      if (s.proj)
        n.p.w[0] = expr::kv_of(1.0);
      n.p.w[s.wi] = expr::kv_of(v), n.free &= static_cast<uint8_t>(~expr::kFreeW);
    }
  };
  one(s.node);
  for (const int q : s.peers)
    one(q);
}

// 坐标 u[P] → 具体表达式 (base 模板的拷贝, 槽参数落值并清自由位, 刷新 canon); 任一槽出界 / 参数值域不合 → false.
// base 的自由参数须恰为 slots (否则结果仍是模板, 断言); seg = 因子所在层 (check_params 按层校验)
inline bool apply(const expr::Expr &base, const std::vector<Slot> &slots, const std::vector<double> &u, int seg, expr::Expr &out) {
  assert(u.size() == slots.size());
  out = base;
  for (size_t j = 0; j < slots.size(); ++j) {
    const Slot &s = slots[j];
    if (!in_range(s, u[j]))
      return false;
    const double v = to_v(s, u[j]);
    if (!std::isfinite(v))
      return false;
    put(out, s, v);
  }
  assert(!out.is_template() && "槽须覆盖模板的全部自由参数");
  for (const Slot &s : slots)
    for (size_t j = 0; j <= s.peers.size(); ++j) {
      const expr::Node &n = out.nodes[static_cast<size_t>(j == 0 ? s.node : s.peers[j - 1])];
      if (expr::check_params(expr::kOps[n.op], n.p, seg))
        return false;
    }
  out.canon = expr::canon_of(out);
  return true;
}

// 具体式 x (模板 base 的实例, 如现权重) 在各槽上的参数值 (同 apply 落的值的口径); 不是实例 → false
inline bool values_of(const expr::Expr &base, const std::vector<Slot> &slots, const expr::Expr &x, std::vector<double> &v) {
  std::vector<int> to;
  if (!expr::instance_of(base, x, &to))
    return false;
  v.clear();
  for (const Slot &s : slots) {
    const Param &p = x.nodes[static_cast<size_t>(to[static_cast<size_t>(s.node)])].p;
    v.push_back(s.key == Key::D ? p.d : s.key == Key::K ? p.k
                                    : s.key == Key::K2  ? p.k2
                                                        : p.w[s.wi]);
  }
  return true;
}

// 中性具体式 (定分位表用): base 的占位值上, 已就绪 (ready) 的槽落中性值 u0; 未就绪的阈值槽留占位值
inline expr::Expr neutral(const expr::Expr &base, const std::vector<Slot> &slots, int seg) {
  expr::Expr out = base.placeholder();
  for (const Slot &s : slots)
    if (ready(s))
      put(out, s, to_v(s, s.u0));
  for (const Slot &s : slots) {
    const expr::Node &n = out.nodes[static_cast<size_t>(s.node)];
    assert(!expr::check_params(expr::kOps[n.op], n.p, seg) && "中性值须合法");
    (void)n, (void)seg;
  }
  out.canon = expr::canon_of(out);
  return out;
}

// 采样起点 (见【采样】): 模板规范串的 FNV-1a 散列, 逐维 splitmix64 出 [0, 1) 的偏移
inline uint64_t seed_of(std::string_view canon) {
  uint64_t h = 0xCBF29CE484222325ull;
  for (const char ch : canon)
    h = (h ^ static_cast<uint8_t>(ch)) * 0x100000001B3ull;
  return h;
}
inline double offset_of(uint64_t seed, int j) {
  uint64_t x = seed + 0x9E3779B97F4A7C15ull * static_cast<uint64_t>(j + 1);
  x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ull;
  x = (x ^ (x >> 27)) * 0x94D049BB133111EBull;
  x ^= x >> 31;
  return static_cast<double>(x >> 11) / 9007199254740992.0;
}

// 采样 (见【采样】): n 个 R_d 点, 坐标 u[P]; seed = seed_of(模板规范串)
inline std::vector<std::vector<double>> design(const std::vector<Slot> &slots, int n, uint64_t seed) {
  const int P = static_cast<int>(slots.size());
  assert(P >= 1 && n >= 1);
  double phi = 2.0; // x^{P+1} = x + 1 的正根 (不动点迭代, 收敛到双精度)
  for (int it = 0; it < 64; ++it)
    phi = std::pow(1.0 + phi, 1.0 / (P + 1));
  std::vector<double> alpha(static_cast<size_t>(P)), off(static_cast<size_t>(P));
  for (int j = 0; j < P; ++j)
    alpha[static_cast<size_t>(j)] = std::pow(1.0 / phi, j + 1), off[static_cast<size_t>(j)] = offset_of(seed, j);
  std::vector<std::vector<double>> out(static_cast<size_t>(n), std::vector<double>(static_cast<size_t>(P)));
  for (int i = 0; i < n; ++i)
    for (int j = 0; j < P; ++j) {
      const double f = std::fmod(off[static_cast<size_t>(j)] + (i + 1) * alpha[static_cast<size_t>(j)], 1.0);
      const Slot &s = slots[static_cast<size_t>(j)];
      out[static_cast<size_t>(i)][static_cast<size_t>(j)] = s.u_lo + f * (s.u_hi - s.u_lo);
    }
  return out;
}

} // namespace factor::search::space
