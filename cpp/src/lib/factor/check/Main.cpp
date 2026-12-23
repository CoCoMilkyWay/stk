// ============================================================================
// op_check: 因子算子三方对拍 (stream 实盘流式 / cpu 挖掘向量 / gpu 挖掘 CUDA, 全程 C++, 不经 Python)
// ============================================================================
//   用法  op_check [--op Name] [--seg S] [--T 765] [--A 32] [--seed 1] [-v]
//         每个用例在全部层几何 (Contract kGeos: S = 255 / 49 / 17 / 9 / 5 / 1) 上各跑一遍; --seg 只跑一种.
//         --T 是目标行数, 每层向上取整到整段数
//   stream 是语义锚 (实盘路径); cpu 整张量一次算出参考平面, stream 与 gpu 各自与它比
//   (cpu↔stream 紧容差互证, gpu↔cpu 松容差 —— 传递闭包覆盖三方).
//   三份实现互不可见 (各自只 include Contract.hpp), 所以这套对拍不会空转.
//   分派表由 OpTable.hpp 展开: 表里有名字而某个后端没有同名 struct → 此处编译错.
//
//   比较口径 (契约): 掩码必须**逐位相等**; 有效位上 |Δ| ≤ atol + rtol·max(|a|,|b|).
//   属性列也对拍: 流式 TS struct::kT 与 OpTable 的 T 窗列不符 → static_assert 错.
//   造数 / 配方 / 容差 / 比较 / 驱动在 lib/factor/check/Op.hpp (与 GUI Alpha→Operators 页共用同一口径);
//   本文件只剩 profile × d 全扫 + 汇总. 本 TU 依赖受控浮点, CMake 里整 target -fno-fast-math.
//   单算子之后一节 Fuse (逐点链融合: 随机表达式树, 融合 DAG 与不融合 DAG 在 cpu / gpu 上各自逐位相等): --op Fuse 单跑.
//   末尾另有一节 Stat (因子评估算子, lib/factor/stat; 不在 OpTable, 无流式后端, cpu ↔ gpu 两方 match): --op Stat 单跑.
//   再一节 Batch (评估算子的批 = 参数搜索; 参考 = 单候选 CPU, 批 cpu / gpu 各与它比 + 分块 ≡ 整块): --op Batch 单跑.
// ============================================================================

#include "lib/factor/check/Op.hpp"
#include "lib/factor/check/Stat.hpp"
#include "lib/factor/contract/Contract.hpp"
#include "lib/factor/contract/OpTable.hpp"
#include "lib/factor/cs/Cpu.hpp"
#include "lib/factor/cs/Stream.hpp"
#include "lib/factor/eval/Cpu.hpp"
#include "lib/factor/eval/Gpu.hpp"
#include "lib/factor/eval/GpuRun.hpp"
#include "lib/factor/expr/Dag.hpp"
#include "lib/factor/expr/Expr.hpp" // kOps / op_index (算子下标 = GPU 分派下标; 元数 / in 域 / 参数列)
#include "lib/factor/ts/Cpu.hpp"
#include "lib/factor/ts/Stream.hpp"

#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <utility>
#include <vector>

namespace {

using namespace factor::check;
using factor::Arena;
using factor::HostPlane;
using factor::Param;

// ---- 汇总 ----
struct Report {
  int cases = 0, stream_bad = 0, gpu_bad = 0;
  int ops = 0, ops_bad = 0;
  bool verbose = false;
  int seg_only = 0; // 0 = 全部层; 否则只跑段长 = seg_only 的层
  int T_target = 0; // 目标行数 (每层向上取整到整段数)
};

// 本层的张量行数: ≥ T_target 的最小整段数, 且盖住造数 profile 的段界 (S + 37) 与最长 d (S + 60)
int rows_of(const Report &rep, int S) {
  int T = (rep.T_target + S - 1) / S * S;
  while (T <= S + 60)
    T += S;
  return T;
}

// 按 rep.seg_only 筛层, 每层以段长 S 调 f(S)
template <class F>
void for_segs(const Report &rep, F &&f) {
  for (const factor::Geo &g : factor::kGeos)
    if (rep.seg_only == 0 || rep.seg_only == g.S)
      f(g.S);
}

void emit(Report &rep, const char *name, int S, const Param &p, const char *prof, const char *side, const Diff &d, bool &op_bad) {
  if (d.ok()) {
    if (rep.verbose)
      std::printf("  ok   %-14s S=%-3d %-6s d=%-3d k=%-5g %-8s 比较 %6d 点, max|Δ| = %.3g\n", name, S, side, p.d, p.k, prof, d.compared,
                  d.worst);
    return;
  }
  op_bad = true;
  std::printf("  FAIL %-14s S=%-3d %-6s d=%-3d k=%-5g %-8s 掩码不符 %d, 超差 %d / %d, max|Δ| = %.3g, 首处 idx %d\n", name, S, side, p.d,
              p.k, prof, d.mask_bad, d.val_bad, d.compared, d.worst, d.worst_at);
}

// 一个算子在一层 (段长 S) 上的全部用例: profile × d (× h) 扫描
//   d 扫 {1, 5, 20, S, S + 60}: S = 恰一段 (ROLL 窗界与段界重合), S + 60 > 段 (窗跨段, GPU 块界不对齐段界)
//   h (N 元回归) 扫 {T+1 同刻, 日内 close (有段末尾部) / 日层 T+1 开盘}
template <class Str, class C, bool IS_CS>
void check_seg(int op, int S, int A, unsigned seed, Report &rep, bool &op_bad) {
  const factor::expr::OpInfo &o = factor::expr::kOps[op];
  const char *name = o.name;
  const int T = rows_of(rep, S), NI = n_in_of(o.t, o.arity);
  const std::string nm = name;
  const bool sweep_d = std::strchr(o.params, 'd') != nullptr;
  const int ds[] = {1, 5, 20, S, S + 60};
  constexpr int kNd = static_cast<int>(sizeof(ds) / sizeof(ds[0]));
  const bool sweep_h = factor::has_h(o.t, o.arity);
  const rule::HoldId hs[] = {rule::kHoldT1, S > 1 ? rule::kHoldClose : rule::kHoldT1O};
  constexpr int kNh = static_cast<int>(sizeof(hs) / sizeof(hs[0]));

  for (int pi = 0; pi < kProfiles; ++pi) {
    const Profile pr = static_cast<Profile>(pi);
    std::mt19937 rng(seed + 1000u * pi);
    HostPlane in[factor::kMaxIn], gate; // 输入数够到的槽位才造; CS 多一张池掩码
    Data d;
    d.T = T, d.A = A, d.n = NI;
    for (int s = 0; s < NI; ++s)
      fill(in[s], gen_at(o.in, o.arity, s), pr, T, A, S, rng), d.in[s] = &in[s];
    if (IS_CS)
      fill_gate(gate, pr, T, A, S, rng), d.g = &gate;

    for (int ci = 0; ci < (sweep_d ? kNd : 1) * (sweep_h ? kNh : 1); ++ci) {
      Param p;
      p.d = sweep_d ? ds[ci % kNd] : 1;
      p.h = sweep_h ? hs[ci / kNd] : rule::kHoldT1;
      set_k(nm, p, S);
      set_w(p);

      HostPlane ref, got;
      if constexpr (IS_CS) {
        run_cpu_cs<C>(d, p, S, ref);
        run_stream_cs<Str>(d, p, S, got);
      } else {
        run_cpu_ts<C>(d, p, S, ref);
        run_stream_ts<Str>(d, p, S, got);
      }
      ++rep.cases;
      Diff ds_ = compare(ref, got, tol_of(nm, false, pr));
      if (!ds_.ok())
        ++rep.stream_bad;
      emit(rep, name, S, p, kProfName[pi], "stream", ds_, op_bad);

      if (factor::eval::gpu::available()) {
        HostPlane g;
        g.resize(static_cast<size_t>(T) * A);
        const float *iv[factor::kMaxIn] = {};
        const uint8_t *im[factor::kMaxIn] = {};
        for (int s = 0; s < NI; ++s)
          iv[s] = in[s].v.data(), im[s] = in[s].m.data();
        // 一次性宿主指针版本 (内部临时会话)
        factor::eval::gpu::run(op, NI, iv, im, d.g ? d.g->m.data() : nullptr, g.v.data(), g.m.data(), T, A, S, p);
        Diff dg = compare(ref, g, tol_of(nm, true, pr));
        if (!dg.ok())
          ++rep.gpu_bad;
        emit(rep, name, S, p, kProfName[pi], "gpu", dg, op_bad);
      }
    }
  }
}

// 一个算子的全部用例: 层 × profile × d
template <class Str, class C, bool IS_CS>
void check(int op, int A, unsigned seed, Report &rep) {
  assert(op >= 0);
  ++rep.ops;
  bool op_bad = false;
  for_segs(rep, [&](int S) { check_seg<Str, C, IS_CS>(op, S, A, seed, rep, op_bad); });
  if (op_bad)
    ++rep.ops_bad;
  else if (!rep.verbose)
    std::printf("  ok   %-14s\n", factor::expr::kOps[op].name);
}

// 逐点链融合 (Dag fuse): 随机表达式树, 融合 DAG ≡ 不融合 DAG, cpu / gpu 各自逐位相等 (跨后端已由单算子节覆盖).
//   内部节点 70% 逐点 (POINT × SELF) / 20% 其余 TS / 10% CS ALL; 叶 = 三张特征平面 x0 / x1 / x2 (Norm / Pos / Small);
//   15% 的子节点复用已生成的子树 (多消费者 → 不并, 打组边界). 层 × profile × kFuseCases 棵, 每棵至少一个融合节点
constexpr int kFuseCases = 8, kFuseDepth = 6;

struct GenNode {
  int op = -1, feature = -1;
  Param p;
  int kids[3] = {};
};

// 生成一棵子树进 pool (子先于父入池), 返回其下标
int gen_tree(std::vector<GenNode> &pool, std::mt19937 &rng, int depth, int S) {
  static const auto ops_of = [](int kind) {
    std::vector<int> r;
    for (int i = 0; i < factor::expr::kOpCount; ++i) {
      const factor::expr::OpInfo &o = factor::expr::kOps[i];
      const int k = o.arity == factor::kNary             ? -1 // N 元 (元数由表达式定) 不进随机树
                    : factor::expr::detail::pointwise(i) ? 0
                                                         : (o.a == factor::A::SELF ? 1 : (o.a == factor::A::ALL ? 2 : -1));
      if (k == kind)
        r.push_back(i);
    }
    assert(!r.empty());
    return r;
  };
  static const std::vector<int> pools[3] = {ops_of(0), ops_of(1), ops_of(2)};
  constexpr int kD[] = {1, 5, 20};
  std::uniform_real_distribution<float> ud(0.f, 1.f);
  GenNode g;
  if (depth == 0 || ud(rng) < 0.15f) {
    g.feature = static_cast<int>(rng() % 3);
  } else {
    const float u = ud(rng);
    const std::vector<int> &from = pools[u < 0.7f ? 0 : (u < 0.9f ? 1 : 2)];
    g.op = from[rng() % from.size()];
    const factor::expr::OpInfo &o = factor::expr::kOps[g.op];
    if (factor::expr::declares(o.params, "d"))
      g.p.d = kD[rng() % 3];
    set_k(o.name, g.p, S);
    for (int a = 0; a < o.arity; ++a)
      g.kids[a] = !pool.empty() && ud(rng) < 0.15f ? static_cast<int>(rng() % pool.size()) : gen_tree(pool, rng, depth - 1, S);
  }
  pool.push_back(g);
  return static_cast<int>(pool.size()) - 1;
}

// pool[g] 前序展开进 e (复用的子树展开成重复子式, 由 Dag 按规范串去重回共享节点)
int emit_expr(factor::expr::Expr &e, const std::vector<GenNode> &pool, int g) {
  const GenNode &q = pool[static_cast<size_t>(g)];
  const int i = static_cast<int>(e.nodes.size());
  factor::expr::Node n;
  n.op = q.op, n.p = q.p;
  if (q.op < 0)
    n.feature = "x" + std::to_string(q.feature);
  e.nodes.push_back(n);
  if (q.op >= 0) {
    ++e.n_ops;
    const int ar = factor::expr::kOps[q.op].arity;
    e.nodes[static_cast<size_t>(i)].n_args = ar;
    for (int a = 0; a < ar; ++a) {
      const int c = emit_expr(e, pool, q.kids[a]);
      e.nodes[static_cast<size_t>(i)].args[a] = c;
    }
  }
  return i;
}

void check_fuse(int A, unsigned seed, Report &rep) {
  namespace gpu = factor::eval::gpu;
  ++rep.ops;
  bool op_bad = false;
  base::exec::ForkJoin ex(base::exec::hw());
  std::vector<Arena> sc(static_cast<size_t>(ex.threads()));
  factor::eval::cpu::HostPool hp_f, hp_u;
  const Param p0;
  const Tol exact{0.0, 0.0};
  const auto fi = [](const std::string &code) { return code[1] - '0'; }; // 特征 code "x<k>" → 平面 k
  for_segs(rep, [&](int S) {
    const int T = rows_of(rep, S);
    const size_t n = static_cast<size_t>(T) * A;
    for (int pi = 0; pi < kProfiles; ++pi) {
      const Profile pr = static_cast<Profile>(pi);
      std::mt19937 rng(seed + 1000u * pi + static_cast<unsigned>(S));
      HostPlane feature[3], gate;
      const Gen gens[3] = {Gen::Norm, Gen::Pos, Gen::Small};
      for (int k = 0; k < 3; ++k)
        fill(feature[k], gens[k], pr, T, A, S, rng);
      fill_gate(gate, pr, T, A, S, rng);
      gpu::Session *gs = nullptr;
      const gpu::DevPlane *dfeat[3] = {}, *dgate = nullptr;
      gpu::DevPool dp_f, dp_u;
      if (gpu::available()) {
        gs = gpu::session_open(n);
        for (int k = 0; k < 3; ++k)
          dfeat[k] = gpu::upload(gs, feature[k].v.data(), feature[k].m.data());
        dgate = gpu::upload_mask(gs, gate.m.data());
      }
      for (int c = 0; c < kFuseCases; ++c) {
        factor::expr::Expr e;
        factor::expr::Dag df;
        int fused = 0, steps = 0;
        while (fused == 0) {
          std::vector<GenNode> pool;
          const int root = gen_tree(pool, rng, kFuseDepth, S);
          e = factor::expr::Expr{};
          emit_expr(e, pool, root);
          df = factor::expr::build(e);
          for (const factor::expr::DagNode &nd : df.nodes)
            if (nd.fu.n > 0)
              ++fused, steps += nd.fu.n;
        }
        const factor::expr::Dag du = factor::expr::build(e, /*fuse=*/false);
        char tag[32];
        std::snprintf(tag, sizeof(tag), "Fuse.%d", c);
        bool bad = false;

        const auto cpu_in = [&](const factor::expr::Dag &d) {
          std::vector<const HostPlane *> in(d.features.size());
          for (size_t k = 0; k < in.size(); ++k)
            in[k] = &feature[fi(d.features[k])];
          return in;
        };
        const HostPlane &rf = *factor::eval::cpu::eval(ex, df, cpu_in(df), hp_f, sc, T, A, S, gate.m.data());
        const HostPlane &ru = *factor::eval::cpu::eval(ex, du, cpu_in(du), hp_u, sc, T, A, S, gate.m.data());
        ++rep.cases;
        const Diff dc = compare(ru, rf, exact);
        if (!dc.ok())
          ++rep.stream_bad, bad = true; // cpu 侧失败计在 stream 列 (同 Search 节)
        emit(rep, tag, S, p0, kProfName[pi], "cpu", dc, op_bad);

        if (gs) {
          const auto gpu_in = [&](const factor::expr::Dag &d) {
            std::vector<const gpu::DevPlane *> in(d.features.size());
            for (size_t k = 0; k < in.size(); ++k)
              in[k] = dfeat[fi(d.features[k])];
            return in;
          };
          const gpu::DevPlane *of = gpu::eval(df, gpu_in(df), dp_f, gs, T, A, S, dgate);
          const gpu::DevPlane *ou = gpu::eval(du, gpu_in(du), dp_u, gs, T, A, S, dgate);
          HostPlane gf, gu;
          gf.resize(n), gu.resize(n);
          gpu::download(gs, of, gf.v.data(), gf.m.data());
          gpu::download(gs, ou, gu.v.data(), gu.m.data());
          const Diff dg = compare(gu, gf, exact);
          if (!dg.ok())
            ++rep.gpu_bad, bad = true;
          emit(rep, tag, S, p0, kProfName[pi], "gpu", dg, op_bad);
        }
        if (bad || rep.verbose)
          std::printf("       %s S=%-3d %-8s 融合 %d 节点 / %d 步 (DAG %zu → %zu 节点): %s\n", tag, S, kProfName[pi], fused, steps,
                      du.nodes.size(), df.nodes.size(), factor::expr::to_str(e).c_str());
      }
      if (gs) {
        dp_f.release(), dp_u.release();
        gpu::session_close(gs);
      }
    }
  });
  if (op_bad)
    ++rep.ops_bad;
  else if (!rep.verbose)
    std::printf("  ok   %-14s\n", "Fuse");
}

// Stat 评估算子 (不在 OpTable: 输出是 rows[H][T] + day[H][D] + 每持有期标量, 无流式后端): cpu ↔ gpu 两方 match 即过.
//   层 × 两口径 (CS / TS) × 两方向 × 两收益口径 (超额 / 绝对) × profile 全扫 (持有期取本层合法的全部); 无 GPU 时只跑 cpu 并打印三级汇总 (-v), 不算失败
void check_stat(int A, unsigned seed, Report &rep) {
  namespace sc = factor::stat::check; // 与 factor::check 同名的 Data / Tol 等, 全限定
  ++rep.ops;
  bool op_bad = false;
  const Diff buf = sc::compare_buffer();
  ++rep.cases;
  if (!buf.ok())
    ++rep.stream_bad;
  emit(rep, "Stat.buffer", 1, Param{}, "handoff", "cpu", buf, op_bad);
  const int threads = base::exec::hw();
  for_segs(rep, [&](int S) {
    const int T = rows_of(rep, S);
    for (const factor::stat::Frame fr : {factor::stat::Frame::Cs, factor::stat::Frame::Ts})
      for (const factor::stat::Dir dir : {factor::stat::kFwd, factor::stat::kRev})
        for (const factor::stat::Ret ret : {factor::stat::Ret::Excess, factor::stat::Ret::Abs}) {
          const char *fname = factor::stat::frame_name(fr), *rs = ret == factor::stat::Ret::Abs ? ".abs" : "";
          char tag_rows[32], tag_day[32], tag_stat[32], tag_book[32];
          std::snprintf(tag_book, sizeof(tag_book), "Stat.%s%s%s.book", fname, dir ? "-" : "", rs);
          std::snprintf(tag_rows, sizeof(tag_rows), "Stat.%s%s%s.rows", fname, dir ? "-" : "", rs);
          std::snprintf(tag_day, sizeof(tag_day), "Stat.%s%s%s.day", fname, dir ? "-" : "", rs);
          std::snprintf(tag_stat, sizeof(tag_stat), "Stat.%s%s%s.stat", fname, dir ? "-" : "", rs);
          for (int pi = 0; pi < kProfiles; ++pi) {
            const Profile pr = static_cast<Profile>(pi);
            std::mt19937 rng(seed + 1000u * pi);
            sc::Data d;
            sc::make(d, {fr, dir, ret}, pr, T, A, S, rng);
            sc::Result cpu;
            sc::run_cpu(d, cpu, threads);
            if (rep.verbose)
              for (const factor::stat::HoldStat &s : cpu.stat)
                std::printf("       Stat.%s cpu    S=%-3d h=%-5s %-8s n=%d/%d  rIC %+.4f sd %.4f IR %+.3f t %+.2f pos %.2f  LS %+.5f t %+.2f pos %.2f "
                            "Sharpe %+.2f beta %+.3f  mono %+.3f  rAC %+.3f sd %.4f IR %+.3f t %+.2f pos %.2f\n",
                            fname, S, hold_name(s.hold).c_str(), kProfName[pi], s.n, s.n_rac, s.ric.mean, s.ric.sd, s.ric.ir, s.ric.t, s.ric.pos, s.ls.mean, s.ls.t,
                            s.ls.pos, s.sharpe, s.beta, s.mono, s.rac.mean, s.rac.sd, s.rac.ir, s.rac.t, s.rac.pos);
            const Tol tol = sc::tol_of(pr);
            const Diff db = sc::compare_book(d, cpu, tol); // 账集 ↔ 行核 (cpu 侧, 计在 stream 列)
            ++rep.cases;
            if (!db.ok())
              ++rep.stream_bad;
            emit(rep, tag_book, S, Param{}, kProfName[pi], "cpu", db, op_bad);
            if (!factor::eval::gpu::available())
              continue;
            sc::Result gpu;
            sc::run_gpu(d, gpu);
            const Diff dr = sc::compare_rows(cpu.rows.data(), gpu.rows.data(), cpu.rows.size(), tol);
            const Diff dd = sc::compare_days(cpu.day.data(), gpu.day.data(), cpu.day.size(), tol);
            const Diff ds = sc::compare_stat(cpu.stat.data(), gpu.stat.data(), d.hd.n, tol);
            ++rep.cases;
            if (!dr.ok() || !dd.ok() || !ds.ok())
              ++rep.gpu_bad;
            Param p;
            emit(rep, tag_rows, S, p, kProfName[pi], "gpu", dr, op_bad);
            emit(rep, tag_day, S, p, kProfName[pi], "gpu", dd, op_bad);
            emit(rep, tag_stat, S, p, kProfName[pi], "gpu", ds, op_bad);
          }
        }
  });
  if (op_bad)
    ++rep.ops_bad;
  else if (!rep.verbose)
    std::printf("  ok   %-14s\n", "Stat");
}

// Stat 批 (参数搜索的一批候选; 逐候选并行): 参考 = 单候选 CPU 对每张候选平面的三级与逐日; 批 cpu / gpu 各与它比,
//   再比 分块 (两块带前后带, merge) ≡ 整块, 分块的逐日按绝对日对回参考. 层 × 两口径 × profile 全扫; 无 GPU 时只跑 cpu
void check_batch(int A, unsigned seed, Report &rep) {
  namespace sc = factor::stat::check;
  ++rep.ops;
  bool op_bad = false;
  const int threads = base::exec::hw();
  const Param p;
  for_segs(rep, [&](int S) {
    const int T = rows_of(rep, S);
    for (const factor::stat::Frame fr : {factor::stat::Frame::Cs, factor::stat::Frame::Ts}) {
      const char *fname = factor::stat::frame_name(fr);
      char tag[40];
      for (int pi = 0; pi < kProfiles; ++pi) {
        const Profile pr = static_cast<Profile>(pi);
        std::mt19937 rng(seed + 1000u * pi);
        sc::Data d;
        sc::make(d, {.f = fr}, pr, T, A, S, rng);
        const Tol tol = sc::tol_of(pr);
        sc::Result ref[sc::kCands];
        for (int c = 0; c < sc::kCands; ++c)
          sc::reference(d, c, threads, ref[c]);
        const auto judge = [&](const char *side, const sc::Block &full, const sc::Block &c1, const sc::Block &c2) {
          bool bad = false;
          const auto put = [&](const char *what, const Diff &df) {
            std::snprintf(tag, sizeof(tag), "Batch.%s%s", fname, what);
            emit(rep, tag, S, p, kProfName[pi], side, df, op_bad);
            bad = bad || !df.ok();
          };
          put("", sc::compare_block(d, ref, full, tol, true));
          put(".chunk", sc::compare_merge(d, full, c1, c2, tol));
          put(".chunk.day", sc::compare_block(d, ref, c1, tol, false));
          put(".chunk.day", sc::compare_block(d, ref, c2, tol, false));
          return bad;
        };
        sc::Block full, c1, c2;
        sc::split_of(d, full, c1, c2);
        for (sc::Block *b : {&full, &c1, &c2})
          sc::run_batch_cpu(d, threads, *b);
        ++rep.cases;
        if (judge("cpu", full, c1, c2))
          ++rep.stream_bad; // cpu 侧失败计在 stream 列 (本节无流式后端)
        if (!factor::eval::gpu::available())
          continue;
        for (sc::Block *b : {&full, &c1, &c2})
          sc::run_batch_gpu(d, *b);
        ++rep.cases;
        if (judge("gpu", full, c1, c2))
          ++rep.gpu_bad;
      }
    }
  });
  if (op_bad)
    ++rep.ops_bad;
  else if (!rep.verbose)
    std::printf("  ok   %-14s\n", "Batch");
}

// OpTable 的一行一个用例组 (下标 = 全局 idx): 两后端 (流式 / 批算) 的算子类型表按下标取 (OpTable.hpp op_at: SELF → ts, ALL / GROUP → cs);
//   缺任一后端的同名 struct → 编译错; 流式 TS kT 与表的 T 窗列不符 → 编译错
template <int K>
void check_op(const std::string &only, int A, unsigned seed, Report &rep) {
  using S = factor::op_at<factor::ts::stream::Ops, factor::cs::stream::Ops, K>;
  constexpr bool cs = factor::op_cs<factor::ts::stream::Ops, K>;
  if constexpr (!cs)
    static_assert(S::kT == factor::expr::kOps[K].t, "流式 kT 与 OpTable T 窗列不符");
  if (only.empty() || only == factor::expr::kOps[K].name)
    check<S, factor::op_at<factor::ts::cpu::Ops, factor::cs::cpu::Ops, K>, cs>(K, A, seed, rep);
}
template <int... K>
void check_ops(const std::string &only, int A, unsigned seed, Report &rep, std::integer_sequence<int, K...>) {
  (check_op<K>(only, A, seed, rep), ...);
}

} // namespace

int main(int argc, char **argv) {
  std::string only;
  int A = 32;
  unsigned seed = 1;
  Report rep;
  rep.T_target = 3 * factor::kSegMax;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a == "-v")
      rep.verbose = true;
    else if (a == "--op" && i + 1 < argc)
      only = argv[++i];
    else if (a == "--seg" && i + 1 < argc)
      rep.seg_only = std::atoi(argv[++i]);
    else if (a == "--T" && i + 1 < argc)
      rep.T_target = std::atoi(argv[++i]);
    else if (a == "--A" && i + 1 < argc)
      A = std::atoi(argv[++i]);
    else if (a == "--seed" && i + 1 < argc)
      seed = static_cast<unsigned>(std::atoi(argv[++i]));
    else {
      std::fprintf(stderr, "用法: op_check [--op Name] [--seg S] [--T %d] [--A %d] [--seed 1] [-v]\n", rep.T_target, A);
      return 2;
    }
  }
  assert((rep.seg_only == 0 || factor::is_seg(rep.seg_only)) && "--seg 须是 kGeos 的段长之一 (255 / 49 / 17 / 9 / 5 / 1)");
  assert(rep.T_target >= 1);

  std::printf("op_check  T≈%d 行 (每层取整到整段) A=%d seed=%u seg=%s  gpu=%s\n", rep.T_target, A, seed,
              rep.seg_only ? std::to_string(rep.seg_only).c_str() : "全部", factor::eval::gpu::available() ? "on" : "off (未编译 CUDA 后端)");

  // 分派: 表里每一行一个用例组 (check_ops)
  check_ops(only, A, seed, rep, std::make_integer_sequence<int, factor::expr::kOpCount>{});
  if (only.empty() || only == "Fuse") // 逐点链融合: 随机树, 融合 ≡ 不融合
    check_fuse(A, seed, rep);
  if (only.empty() || only == "Stat") // 评估算子: 不在 OpTable, 单独一节
    check_stat(A, seed, rep);
  if (only.empty() || only == "Batch") // 评估算子的批 (参数搜索): 参考 = 单候选 CPU
    check_batch(A, seed, rep);

  std::printf("=== %d 算子 / %d 用例: stream 失败 %d, gpu 失败 %d; 算子级失败 %d ===\n", rep.ops,
              rep.cases, rep.stream_bad, rep.gpu_bad, rep.ops_bad);
  if (rep.ops == 0) {
    std::fprintf(stderr, "op_check: %s 不在 OpTable.hpp\n", only.c_str());
    return 2;
  }
  return rep.ops_bad == 0 ? 0 : 1;
}
