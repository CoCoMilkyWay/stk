// 因子 DAG 的 CPU evaluator: 按 Dag 的槽计划跑 factor::{ts,cs}::cpu 算子 (整张量批算)
//   HostPool      按 n_slots 预分配的宿主平面 (跨因子复用, 只 ensure 不清: 契约是后端写满每格) + 相位平面的暂存
//   kernel        算子下标 → {scratch, run} (OP_ALL 展开; Contract【调用形状】)
//   【相位平面】  Dag::lift (lib/rule/Geo.hpp Lift) 定一趟的平面形 Shape: 不提频 = 网格; 提频 = 相位平面 [日][lv 行][相位][资产] —
//                 TS 看 [T / P][P · A], CS 看 [T][A]; ROLL × ALL 按相位拆成 P 个普通调用 (run_phased, 各带本相位几何);
//                 等长层相位平面即网格 (零拷贝), 非等长层 walk 先把叶 / 池掩码抄进相位平面 (假行随所落分钟), 交出的平面 grid_at 散回网格
//   run_node      一个算子节点 (视图按 Shape), 并行由 Exec 定 (lib/base/thread/Exec.hpp): Serial = 单线程 (对拍);
//                 ForkJoin = 节点内切满核 (Search / Run / Inspect / Agent: 共享 DAG 顺序走节点). 与 Dag 计划解耦.
//                 切法只看 A 域 (不认具体算子), 结果与单线程**逐位一致** (不是近似):
//                   TS (SELF)        资产列各自独立 (段界 / 窗口历史都在列内) → 按列切任务 (宽见 ts_task_width)
//                   CS (ALL / GROUP) 行独立 → 按 t 切
//                   融合 (Dag fuse)  kFuseRows 行一个任务, 块内按 kTileA 列逐步跑逐点算子 (中间量只在块缓冲里, 驻 L1/L2),
//                                    外部输入直接读平面, 末步直接写输出
//                 每线程暂存 = Arena (算子 scratch 声明大小); sc.size() ≥ ex.threads(), 跨节点 / 跨因子复用
//   walk          顺序走一张 Dag (每节点 run_node), 逐节点回调 visit (计时 / 进度 / 取消 / 到根即评; 交的平面一律在网格上); 输入平面 (网格) 按 Dag::features 下标给
//   eval          walk 到底, 返回根平面 (网格; 根是特征叶时直接返回该输入)
//   cs_gate       截面池掩码 [T][A] (特征库 cs_valid 列 = 当日在池, 整日常量, 见 features/schema/MetaCol.hpp), 原样递给 CS 节点
//                 (A 域 ALL / GROUP) 的算子 —— 池内统计 / 池外就近取值全在算子内部 (契约【截面池 g】); TS 节点不收.
//                 evaluator 不做任何二次门控 / 补值; 有 CS 节点时 cs_gate 必填
//   依赖受控浮点: 消费者 TU 编进 -fno-fast-math (CMake MATH_PRECISE).
#pragma once

#include "lib/factor/contract/Contract.hpp" // HostPlane / Arena (宿主 SoA 平面 / 每线程暂存)
#include "lib/factor/contract/OpTable.hpp"
#include "lib/factor/cs/Cpu.hpp"
#include "lib/factor/expr/Dag.hpp"
#include "lib/factor/ts/Cpu.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <map>
#include <utility>
#include <vector>

namespace factor::eval::cpu {

struct Kernel {
  size_t (*scratch)(const Call &);
  void (*run)(const Call &, Range, void *);
};

// 算子分派表 (下标 = expr::kOps 下标): 两后端的算子类型表按下标取 (OpTable.hpp op_at: SELF → ts, ALL / GROUP → cs)
template <int... K>
constexpr std::array<Kernel, sizeof...(K)> kernel_table(std::integer_sequence<int, K...>) {
  return {Kernel{&op_at<ts::cpu::Ops, cs::cpu::Ops, K>::scratch, &op_at<ts::cpu::Ops, cs::cpu::Ops, K>::run}...};
}
inline const Kernel &kernel(int op) {
  static constexpr std::array table = kernel_table(std::make_integer_sequence<int, expr::kOpCount>{});
  assert(op >= 0 && op < expr::kOpCount);
  return table[op];
}

inline constexpr int kFuseRows = 8; // 融合任务的行数 (块 = kFuseRows × kTileA 格, 每步 5 KB)

// TS 节点的列任务宽: kTaskAlign 的倍数, 不超过 kTileA; 取完工最早的, 并列取宽的 (任务边界少).
//   任务按列数等重, 动态抢单逐轮各线程一个: n = ⌈A / w⌉ 个任务, 轮数 = ⌈n / threads⌉, 完工 = 前几轮 × w + 末轮最重的 (末轮只剩末任务时为其余列, 否则 w).
//   列间独立, 宽度不影响结果 (逐位一致). Serial = 1 线程 → 各宽完工相同 → kTileA
inline constexpr int kTaskAlign = 16; // 一条 64B 缓存行的 float 数
inline int ts_task_width(int A, int threads) {
  assert(A >= 1 && threads >= 1);
  int best = 0, done = 0;
  for (int w = kTaskAlign; w <= kTileA; w += kTaskAlign) {
    const int n = (A + w - 1) / w, rounds = (n + threads - 1) / threads, last = n - (rounds - 1) * threads;
    const int c = (rounds - 1) * w + (last == 1 ? A - (n - 1) * w : w);
    if (best == 0 || c <= done)
      best = w, done = c;
  }
  return best;
}

struct HostPool {
  std::vector<HostPlane> slots;
  std::vector<HostPlane> in;     // 非等长提频: 叶抄进相位平面 (按 Dag::features)
  std::vector<uint8_t> gate;     // 同上: 截面池掩码
  std::vector<HostPlane> split;  // ROLL × ALL 按相位拆的暂存: 输入 [n_in] + 输出
  std::vector<uint8_t> split_g;  // 同上: 截面池掩码
  std::map<int, HostPlane> grid; // 非等长提频: 节点平面散回网格 (按节点现散, 一趟内有效)
  // 幂等: 槽数 / 形状对得上零分配
  void prepare(int n_slots, size_t n) {
    if (slots.size() < static_cast<size_t>(n_slots))
      slots.resize(static_cast<size_t>(n_slots));
    for (HostPlane &p : slots)
      p.ensure(n);
  }
  size_t bytes() const {
    size_t b = gate.size() + split_g.size();
    const auto add = [&](const HostPlane &p) { b += p.v.size() * sizeof(float) + p.m.size(); };
    for (const HostPlane &p : slots)
      add(p);
    for (const HostPlane &p : in)
      add(p);
    for (const HostPlane &p : split)
      add(p);
    for (const auto &[_, p] : grid)
      add(p);
    return b;
  }
};

// 一趟的平面形 (文件头【相位平面】): 不提频 = 网格; 提频 = 相位平面 (每日 lift.R() 行) — CS 节点看 [T][A], TS 节点看 [T / P][P · A] (段 = g)
//   几何只给 TS 与 ROLL × ALL: 提频时相位平面上的 CS 都是 POINT (不读几何), ROLL × ALL 按相位拆各带 lift.geo(j)
struct Shape {
  int T = 0, A = 0, P = 1;
  Geo g; // 不提频 = 网格几何; 提频 = 因子层几何
};
// 网格形 T × A (每段 seg 行) 上 lift 的平面形
inline Shape shape_of(const Lift &L, int T, int A, int seg) {
  if (L.P == 1)
    return {T, A, 1, geo_of(seg)};
  assert(seg == kSegMax && T % seg == 0 && "提频: 网格 = L_1min, 块为整日");
  return {T / seg * L.R(), A, L.P, L.lv};
}
// 相位平面行 → 网格行 (块内; 负 = 块首之前, 无源) ⇄ 网格行 → 相位平面真行
inline std::vector<int> phase_rows(const Lift &L, int days) {
  std::vector<int> at(static_cast<size_t>(days) * static_cast<size_t>(L.R()));
  for (int d = 0; d < days; ++d)
    for (int k = 0; k < L.lv.S; ++k)
      for (int j = 0; j < L.P; ++j)
        at[static_cast<size_t>((d * L.lv.S + k) * L.P + j)] = d * kSegMax + L.grid(k, j);
  return at;
}
inline std::vector<int> grid_rows(const Lift &L, int days) {
  std::vector<int> at(static_cast<size_t>(days) * kSegMax);
  for (int d = 0; d < days; ++d)
    for (int m = 0; m < kSegMax; ++m)
      at[static_cast<size_t>(d * kSegMax + m)] = d * L.R() + L.row_of(m);
  return at;
}
// 行抄: dst 行 t ← src 行 at[t] (负 = 无源: 无效格); 只抄掩码时 sv / dv 空
template <class Exec>
inline void copy_rows(Exec &ex, const float *sv, const uint8_t *sm, float *dv, uint8_t *dm, const std::vector<int> &at, int A) {
  ex.rows(static_cast<int>(at.size()), [&](int t0, int t1, int) {
    for (int t = t0; t < t1; ++t) {
      const int r = at[static_cast<size_t>(t)];
      const size_t o = static_cast<size_t>(t) * A;
      if (r < 0) {
        if (dv)
          std::fill_n(dv + o, A, 0.f);
        std::fill_n(dm + o, A, uint8_t{0});
        continue;
      }
      const size_t s = static_cast<size_t>(r) * A;
      if (dv)
        std::copy_n(sv + s, A, dv + o);
      std::copy_n(sm + s, A, dm + o);
    }
  });
}
// 每网格格的宿主平面数 (预算; 平面 = 值 + 掩码): 槽 + 非等长提频抄进相位平面的叶 / 池掩码与散回的根 + ROLL × ALL 拆相位的暂存
inline double planes(const Dag &d) {
  const Lift &L = d.lift;
  bool split = false;
  for (const DagNode &nd : d.nodes)
    split = split || (L.P > 1 && nd.op >= 0 && nd.fu.n == 0 && expr::kOps[nd.op].t == T::ROLL && expr::kOps[nd.op].a != A::SELF);
  const double r = static_cast<double>(L.R()) / kSegMax;
  return r * (d.n_slots + (L.flat() ? 0.0 : static_cast<double>(d.features.size()) + 1.0) + (split ? (kMaxIn + 2.0) / L.P : 0.0)) + (L.flat() ? 0.0 : 2.0);
}

// 逐点链融合节点 (run_node 分出): 一个任务 = kFuseRows 行; 中间步结果写块缓冲 ([kFuseRows][A], 行距 A 与平面同),
// 外部输入 / 末步输出直接用平面 (偏到任务首行). 每步是普通逐点算子的 run (c.t0 = 任务首行的全局行号), 结果与不融合逐位同
template <class Exec>
inline void run_fused(Exec &ex, const DagNode &nd, const HostPlane *const in[], HostPlane &out, int T, int A, Geo geo,
                      std::vector<Arena> &sc) {
  const Fuse &f = nd.fu;
  assert(f.n >= 2 && f.n <= kFuseLen);
  const size_t cell = static_cast<size_t>(kFuseRows) * A;
  Bump need;
  for (int s = 0; s + 1 < f.n; ++s)
    need.take<float>(cell), need.take<uint8_t>(cell);
  ex.tasks((T + kFuseRows - 1) / kFuseRows, [&](int b, int tid) {
    const int t0 = b * kFuseRows;
    const size_t off = static_cast<size_t>(t0) * A;
    Bump bp{static_cast<char *>(sc[static_cast<size_t>(tid)].get(need.used))};
    Out buf[kFuseLen];
    for (int s = 0; s + 1 < f.n; ++s)
      buf[s] = {bp.take<float>(cell), bp.take<uint8_t>(cell)};
    buf[f.n - 1] = {out.v.data() + off, out.m.data() + off};
    Call cs[kFuseLen];
    for (int s = 0; s < f.n; ++s) {
      const FuseStep &st = f.s[s];
      Call &c = cs[s];
      In *const slot[3] = {&c.x, &c.y, &c.z};
      for (int a = 0; a < expr::kOps[st.op].arity; ++a) {
        const int q = st.arg[a];
        assert(q < nd.n_in && ~q < s && "实参只指外部输入或更早的步");
        *slot[a] = q >= 0 ? In{in[q]->v.data() + off, in[q]->m.data() + off} : In{buf[~q].v, buf[~q].m};
      }
      c.o = buf[s];
      c.T = std::min(kFuseRows, T - t0), c.A = A, c.t0 = t0, c.geo = geo, c.p = st.p;
      assert(factor::detail::pointwise(st.op) && kernel(st.op).scratch(c) == 0);
    }
    for (int a0 = 0; a0 < A; a0 += kTileA) {
      const Range rg{a0, std::min(A, a0 + kTileA)};
      for (int s = 0; s < f.n; ++s)
        kernel(f.s[s].op).run(cs[s], rg, nullptr);
    }
  });
}

// ROLL × ALL 在相位平面上按相位拆成 P 个普通调用 (文件头【相位平面】): 相位 j 的 [T / P][A] 抽成连续 → 带本相位几何 lift.geo(j) 跑 → 写回
template <class Exec>
inline void run_phased(Exec &ex, const DagNode &nd, const Kernel &k, const HostPlane *const in[], HostPlane &out, const Shape &sh, const Lift &L,
                       std::vector<Arena> &sc, const uint8_t *g, HostPool &hp) {
  const int Tv = sh.T / sh.P, A = sh.A, n = nd.n_in;
  const size_t nv = static_cast<size_t>(Tv) * A, ld = static_cast<size_t>(A) * sh.P;
  hp.split.resize(static_cast<size_t>(n) + 1);
  for (HostPlane &p : hp.split)
    p.ensure(nv);
  hp.split_g.resize(nv);
  HostPlane &o = hp.split[static_cast<size_t>(n)];
  Call c;
  In xs[kMaxIn];
  for (int a = 0; a < n; ++a)
    xs[a] = {hp.split[static_cast<size_t>(a)].v.data(), hp.split[static_cast<size_t>(a)].m.data()};
  bind_in(c, xs, n);
  c.g = hp.split_g.data();
  c.o = {o.v.data(), o.m.data()};
  c.T = Tv, c.A = A, c.p = nd.p;
  for (int j = 0; j < sh.P; ++j) {
    const size_t off = static_cast<size_t>(j) * A;
    ex.rows(Tv, [&](int t0, int t1, int) {
      for (size_t t = static_cast<size_t>(t0); t < static_cast<size_t>(t1); ++t) {
        for (int a = 0; a < n; ++a) {
          std::copy_n(in[a]->v.data() + t * ld + off, A, hp.split[static_cast<size_t>(a)].v.data() + t * A);
          std::copy_n(in[a]->m.data() + t * ld + off, A, hp.split[static_cast<size_t>(a)].m.data() + t * A);
        }
        std::copy_n(g + t * ld + off, A, hp.split_g.data() + t * A);
      }
    });
    c.geo = L.geo(j);
    const size_t ws = k.scratch(c);
    ex.rows(Tv, [&](int t0, int t1, int tid) { k.run(c, Range{t0, t1}, sc[static_cast<size_t>(tid)].get(ws)); });
    ex.rows(Tv, [&](int t0, int t1, int) {
      for (size_t t = static_cast<size_t>(t0); t < static_cast<size_t>(t1); ++t) {
        std::copy_n(o.v.data() + t * A, A, out.v.data() + t * ld + off);
        std::copy_n(o.m.data() + t * A, A, out.m.data() + t * ld + off);
      }
    });
  }
}

// in[a] (a < nd.n_in) 输入平面, out 输出平面 (已 ensure; 都按 sh 形); sc.size() ≥ ex.threads()
// cs_gate: 截面池掩码 (sh 形, 文件头), 原样递给 CS 节点的算子; CS 节点必填, TS 节点不看. TS 节点 (含融合链) 看 [T / P][P · A] (段 sh.g), CS 节点看 [T][A]
template <class Exec>
inline void run_node(Exec &ex, const DagNode &nd, const HostPlane *const in[kFuseIn], HostPlane &out, const Shape &sh, const Lift &L,
                     std::vector<Arena> &sc, const uint8_t *cs_gate, HostPool &hp) {
  assert(nd.op >= 0 && sc.size() >= static_cast<size_t>(ex.threads()));
  const size_t n = static_cast<size_t>(sh.T) * sh.A;
  for (int a = 0; a < nd.n_in; ++a)
    assert(in[a] && in[a]->v.size() == n && in[a]->m.size() == n);
  assert(out.v.size() == n && out.m.size() == n);
  const int Tv = sh.T / sh.P, Av = sh.A * sh.P; // TS 节点的视图
  if (nd.fu.n > 0)
    return run_fused(ex, nd, in, out, Tv, Av, sh.g, sc);
  const expr::OpInfo &o = expr::kOps[nd.op];
  const bool self = o.a == A::SELF;
  assert((self || cs_gate) && "CS 节点必须给截面池掩码 cs_gate");
  const Kernel &k = kernel(nd.op);
  if (!self && o.t == T::ROLL && sh.P > 1)
    return run_phased(ex, nd, k, in, out, sh, L, sc, cs_gate, hp);
  Call c;
  In xs[kMaxIn];
  for (int a = 0; a < nd.n_in; ++a)
    xs[a] = {in[a]->v.data(), in[a]->m.data()};
  bind_in(c, xs, nd.n_in);
  c.g = cs_gate;
  c.o = {out.v.data(), out.m.data()};
  c.T = self ? Tv : sh.T, c.A = self ? Av : sh.A, c.p = nd.p;
  if (self || sh.P == 1)
    c.geo = sh.g;
  const size_t ws = k.scratch(c);
  if (self) {
    const int tw = ts_task_width(Av, ex.threads());
    ex.tasks((Av + tw - 1) / tw, [&](int b, int tid) {
      k.run(c, Range{b * tw, std::min(Av, (b + 1) * tw)}, sc[static_cast<size_t>(tid)].get(ws));
    });
  } else
    ex.rows(sh.T, [&](int t0, int t1, int tid) { k.run(c, Range{t0, t1}, sc[static_cast<size_t>(tid)].get(ws)); });
}

// 节点 i 在本趟平面形上的平面: 叶 = inputs[feature], 算子 = 池槽 (槽按 Dag 计划复用: 只在 i 写出后、被下一个占用者覆盖前有效)
inline const HostPlane *plane_at(const Dag &d, const std::vector<const HostPlane *> &inputs, const HostPool &hp, int i) {
  const DagNode &nd = d.nodes[static_cast<size_t>(i)];
  return nd.op < 0 ? inputs[static_cast<size_t>(nd.feature)] : &hp.slots[static_cast<size_t>(nd.slot)];
}
// 节点 i 在网格上的平面 (交 Stat / 调用方的一律经它): 叶 = inputs (网格); 相位平面即网格 = 池槽; 非等长提频 = 散回网格 (本趟首次现散, 之后同一份)
template <class Exec>
inline const HostPlane *grid_at(Exec &ex, const Dag &d, const std::vector<const HostPlane *> &inputs, HostPool &hp, int i, int T, int A, int seg) {
  const DagNode &nd = d.nodes[static_cast<size_t>(i)];
  if (nd.op < 0)
    return inputs[static_cast<size_t>(nd.feature)];
  const HostPlane &p = hp.slots[static_cast<size_t>(nd.slot)];
  if (shape_of(d.lift, T, A, seg).T == T)
    return &p;
  const auto [it, fresh] = hp.grid.try_emplace(i);
  if (fresh) {
    it->second.ensure(static_cast<size_t>(T) * A);
    copy_rows(ex, p.v.data(), p.m.data(), it->second.v.data(), it->second.m.data(), grid_rows(d.lift, T / seg), A);
  }
  return &it->second;
}

// 顺序走 Dag (拓扑序; need 非空 → 只走 need[i] 的节点), 算子节点 run_node. 每走过一个节点 i 调 visit(i, at, ms) → bool:
// at(j) = grid_at(j) (visit 内 i 及其输入仍在槽里), ms = 算子 wall (叶 0); visit 返回 false → 停, walk 返回 false.
// inputs[k] = 特征 features[k] 的平面 (网格 [T][A] SoA, 每段 seg 行); cs_gate 网格形; 非等长提频先抄进相位平面; hp / sc 按 Dag 与 ex 补齐
template <class Exec, class Visit>
inline bool walk(Exec &ex, const Dag &d, const std::vector<const HostPlane *> &inputs, HostPool &hp, std::vector<Arena> &sc, int T, int A,
                 int seg, const uint8_t *cs_gate, const uint8_t *need, Visit &&visit) {
  assert(inputs.size() == d.features.size());
  for (const HostPlane *p : inputs)
    assert(p && p->v.size() == static_cast<size_t>(T) * A && p->m.size() == static_cast<size_t>(T) * A);
  const Shape sh = shape_of(d.lift, T, A, seg);
  const size_t n = static_cast<size_t>(sh.T) * A;
  hp.prepare(d.n_slots, n);
  hp.grid.clear();
  if (sc.size() < static_cast<size_t>(ex.threads()))
    sc.resize(static_cast<size_t>(ex.threads()));
  std::vector<const HostPlane *> leaves = inputs; // 相位平面上的叶
  const uint8_t *g = cs_gate;
  if (sh.T != T) {
    const std::vector<int> rows = phase_rows(d.lift, T / seg);
    hp.in.resize(inputs.size());
    for (size_t k = 0; k < inputs.size(); ++k) {
      hp.in[k].ensure(n);
      copy_rows(ex, inputs[k]->v.data(), inputs[k]->m.data(), hp.in[k].v.data(), hp.in[k].m.data(), rows, A);
      leaves[k] = &hp.in[k];
    }
    if (cs_gate) {
      hp.gate.resize(n);
      copy_rows(ex, nullptr, cs_gate, nullptr, hp.gate.data(), rows, A);
      g = hp.gate.data();
    }
  }
  const auto at = [&](int j) { return grid_at(ex, d, inputs, hp, j, T, A, seg); };
  for (int i = 0; i < static_cast<int>(d.nodes.size()); ++i) {
    if (need && !need[i])
      continue;
    const DagNode &nd = d.nodes[static_cast<size_t>(i)];
    double ms = 0.0;
    if (nd.op >= 0) {
      const HostPlane *in[kFuseIn] = {};
      for (int a = 0; a < nd.n_in; ++a)
        in[a] = plane_at(d, leaves, hp, nd.in[a]);
      const auto t0 = std::chrono::steady_clock::now();
      run_node(ex, nd, in, hp.slots[static_cast<size_t>(nd.slot)], sh, d.lift, sc, g, hp);
      ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    }
    if (!visit(i, at, ms))
      return false;
  }
  return true;
}

// 整张单树 Dag 走完, 返回根平面 (网格; 生存期: 池槽到下次 eval / 输入平面归调用方). 进度 / 计时 / 取消要逐节点的调用方用 walk; 多根森林也只能用 walk 边走边消费
template <class Exec>
inline const HostPlane *eval(Exec &ex, const Dag &d, const std::vector<const HostPlane *> &inputs, HostPool &hp, std::vector<Arena> &sc,
                             int T, int A, int seg, const uint8_t *cs_gate) {
  assert(d.roots.empty() && "eval 只给单树; 森林用 walk 逐根消费");
  walk(ex, d, inputs, hp, sc, T, A, seg, cs_gate, nullptr, [](int, const auto &, double) { return true; });
  return grid_at(ex, d, inputs, hp, d.root(), T, A, seg);
}

} // namespace factor::eval::cpu
