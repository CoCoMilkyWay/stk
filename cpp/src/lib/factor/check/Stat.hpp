// Stat 评估算子对拍的公共件: 造数 / 容差 / 比较 / 两后端驱动 (单候选 run_cpu / run_gpu, 批 batch_cpu / batch_gpu)
//   两个消费者共用 (口径必须一致): lib/factor/check/Main.cpp 与 GUI OperatorsService (都链 GpuRun 的实现或桩).
//   无 golden: cpu ↔ gpu 两方 match 即过. 一级 Row 逐 (h, t) 比 (ok / ok_rac / 计数逐位相等, 有效字段容差内),
//   二级逐日 Sum 逐 (h, 日) 比, 三级 HoldStat 逐字段比 (n / n_rac 逐位相等; 两后端都由各自的逐日 Sum 按日序 stat_of).
//   另比 账集 ↔ 行核 (compare_book): 因子两端 × 层级的账集批收益 (Book.hpp FactorBooks) = CPU Row 的端组 / 尾部 (绝对, ok 行).
//   交接账 (compare_buffer): 封板结清窗 / 平仓与漂移分腿 / 择时 T+2 跨块多本, 逐批核收益与流水。
//   批: 候选 = 从 x 派生的 kCands 张平面 (CS {x, −x, x²}; TS {x, 1−x, x²}); 参考 = 单候选 CPU 逐张评; 另比 分块 (两块带前后带, 逐日拼回) ≡ 整块.
//   造数沿用 lib/factor/check/Op.hpp 的 Profile, 两口径各一份 (Data::m.f):
//     x     CS: Norm (按 profile); TS: 同一 Norm 经 Φ 映到 (0,1) 当分位 (TsRankRoll 的输出形状)
//     标签  每持有期 lv = 0.3·z + Norm 噪声 (IC ≈ 0.3); 偏移型另有 nv = 0.3·z + 0.7·噪声; 掩码取噪声平面的空洞; 值经 fp16 往返;
//           可成交码 eo 各持有期共用, 10% 单向 (仓位感知的交接链有东西可比); 逐行池基准 / 满仓与装载同一式 (Book.hpp pool_mean)
//   消费者 TU 编进 -fno-fast-math.
#pragma once

#include "lib/base/thread/Exec.hpp"
#include "lib/factor/check/Op.hpp"
#include "lib/factor/eval/GpuRun.hpp"
#include "lib/factor/stat/book/Book.hpp"
#include "lib/factor/stat/reduce/Cpu.hpp"
#include "lib/factor/stat/reduce/Fold.hpp"
#include "lib/math/stat/Stat.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <random>
#include <span>
#include <vector>

namespace factor::stat::check {

using factor::check::Diff;
using factor::check::Gen;
using factor::check::kTinyScale;
using factor::check::Profile;
using factor::check::Tol;

inline uint16_t f2h(float f) {
  const _Float16 h = static_cast<_Float16>(f);
  uint16_t b;
  std::memcpy(&b, &h, sizeof(b));
  return b;
}

inline constexpr int kCands = 3;

struct Data {
  Mode m;                       // 评估口径
  HostPlane cand[kCands];       // 批的候选平面 (cand[0] = x)
  HostPlane g;                  // 截面池掩码 (只用 m; factor::check::fill_gate)
  std::vector<uint8_t> eo;      // 建仓可成交码 (各持有期共用)
  std::vector<LabelPlanes> lab; // 按 hd 序 (逐行 mk / cap 与 GUI 装载同一式 pool_mean)
  rule::Holds hd;               // 本层合法的全部持有期 (holds_on)
  int T = 0, A = 0, seg = 0;    // seg = 段长; T = 整段数
  Span span() const { return {T, A, geo_of(seg)}; }
  Batch batch(size_t off, int first, int count) const {
    Batch b;
    b.C = count;
    for (int c = 0; c < count; ++c)
      b.x[c] = {cand[first + c].v.data() + off, cand[first + c].m.data() + off};
    return b;
  }
};
// 第 i 组标签自第 t0 行起 (ry 为空 = 未预处理)
inline Label label_at(const Data &d, int i, const uint16_t *ry, size_t t0 = 0) { return label_of(d.lab[static_cast<size_t>(i)], ry, t0); }
// d 的全部标签 + 各组预处理 ry → 契约 Labels (自第 t0 行起; ry 为空 = 未预处理)
inline Labels labels_of(const Data &d, const std::vector<std::vector<uint16_t>> &ry, size_t t0 = 0) {
  assert(ry.empty() || ry.size() == static_cast<size_t>(d.hd.n));
  Labels L;
  L.hd = d.hd;
  L.eo = d.eo.data() + t0 * static_cast<size_t>(d.A);
  for (int i = 0; i < d.hd.n; ++i)
    L.l[i] = label_at(d, i, ry.empty() ? nullptr : ry[static_cast<size_t>(i)].data(), t0);
  return L;
}

inline void make(Data &d, const Mode &mode, Profile pr, int T, int A, int seg, std::mt19937 &rng) {
  assert(T % seg == 0 && T >= 2 * seg && "造数按整日, 至少两日 (分块切在日界)");
  const Frame f = mode.f;
  d.m = mode;
  d.T = T, d.A = A, d.seg = seg;
  d.hd = holds_on(seg);
  assert_holds(d.hd, seg);
  HostPlane z;
  factor::check::fill(z, Gen::Norm, pr, T, A, seg, rng);
  factor::check::fill_gate(d.g, pr, T, A, seg, rng);
  const size_t n = static_cast<size_t>(T) * A;
  HostPlane &first = d.cand[0];
  first = z;
  if (f == Frame::Ts) // 标准正态 → 分位 Φ(z) ∈ (0,1); 无效格值本就是 0
    for (size_t i = 0; i < n; ++i)
      first.v[i] = first.m[i] ? static_cast<float>(0.5 * (1.0 + std::erf(static_cast<double>(z.v[i]) / std::sqrt(2.0)))) : 0.f;
  for (int c = 1; c < kCands; ++c)
    d.cand[c] = first;
  for (size_t i = 0; i < n; ++i) {
    const float x = first.v[i];
    const bool m = first.m[i] != 0;
    d.cand[1].v[i] = m ? (f == Frame::Cs ? -x : 1.f - x) : 0.f;
    d.cand[2].v[i] = m ? x * x : 0.f;
  }
  d.eo.resize(n);
  std::uniform_int_distribution<int> pct(0, 99);
  for (size_t i = 0; i < n; ++i) { // 90% 两向, 5% 只可买 (封跌停), 5% 只可卖 (封涨停)
    const int p = pct(rng);
    d.eo[i] = p < 90 ? (kEoBuy | kEoSell) : p < 95 ? kEoBuy
                                                   : kEoSell;
  }
  d.lab.assign(static_cast<size_t>(d.hd.n), LabelPlanes{});
  for (int h = 0; h < d.hd.n; ++h) {
    LabelPlanes &L = d.lab[static_cast<size_t>(h)];
    HostPlane e;
    factor::check::fill(e, Gen::Norm, pr, T, A, seg, rng);
    const bool nom = hold_offset(d.hd.k[h]);
    L.assign(static_cast<size_t>(T), static_cast<size_t>(A), nom);
    for (size_t i = 0; i < n; ++i) {
      L.lv[i] = f2h(0.3f * z.v[i] + e.v[i]);
      if (nom)
        L.nv[i] = f2h(0.3f * z.v[i] + 0.7f * e.v[i]);
      L.m[i] = e.m[i];
    }
    base::exec::Serial ex;
    pool_mean(ex, L, d.eo.data(), hold_on(d.hd.k[h], geo_of(seg)));
  }
}

// ---- 容差: 整数派生量 (ric / rac) 两后端本应逐位一致, 浮点和 (group / tail / market) 只差求和序 ----
inline Tol tol_of(Profile pr) {
  Tol t{1e-5, 1e-4};
  if (pr == Profile::Tiny)
    t.atol *= kTinyScale;
  return t;
}

namespace detail {
inline void cmp1(Diff &d, double a, double b, Tol tol, int at) {
  ++d.compared;
  const double e = std::fabs(a - b);
  if (e > d.worst)
    d.worst = e;
  if (e > tol.atol + tol.rtol * std::fmax(std::fabs(a), std::fabs(b)))
    if (d.val_bad++ == 0 && d.worst_at < 0)
      d.worst_at = at;
}
inline void bad(Diff &d, int at) {
  if (d.mask_bad++ == 0)
    d.worst_at = at;
}
} // namespace detail

// 一级: rows[H][T] 逐行
inline Diff compare_rows(const Row *ref, const Row *got, size_t n, Tol tol) {
  Diff d;
  for (size_t i = 0; i < n; ++i) {
    const Row &a = ref[i], &b = got[i];
    const int at = static_cast<int>(i);
    if ((a.ok != 0) != (b.ok != 0) || (a.ok_rac != 0) != (b.ok_rac != 0)) {
      detail::bad(d, at);
      continue;
    }
    if (a.ok) {
      bool n_ok = true; // 计数是整数, 两后端必须逐位一致
      for (int k = 0; k < kGroups; ++k)
        n_ok = n_ok && a.n[k] == b.n[k];
      for (int e = 0; e < kEnds; ++e)
        for (int j = 0; j < kTails; ++j)
          n_ok = n_ok && a.tail_n[e][j] == b.tail_n[e][j];
      if (!n_ok) {
        detail::bad(d, at);
        continue;
      }
      detail::cmp1(d, a.ric, b.ric, tol, at);
      detail::cmp1(d, a.market, b.market, tol, at);
      detail::cmp1(d, a.cap, b.cap, tol, at);
      for (int k = 0; k < kGroups; ++k)
        detail::cmp1(d, a.group[k], b.group[k], tol, at);
      for (int e = 0; e < kEnds; ++e)
        for (int j = 0; j < kTails; ++j)
          detail::cmp1(d, a.tail[e][j], b.tail[e][j], tol, at);
    }
    if (a.ok_rac)
      detail::cmp1(d, a.rac, b.rac, tol, at);
  }
  return d;
}

// 二级: 逐 (h, 日) 的 Sum, 按字段表 SUM_HEAD_FIELDS / SUM_BODY_FIELDS 逐项 (整数计数逐位相等, 浮点和在容差内)
namespace detail {
struct SumCmp {
  Diff &d;
  Tol tol;
  int at;
  bool n_ok = true;
  void operator()(int a, int b) { n_ok = n_ok && a == b; }
  void operator()(double a, double b) { cmp1(d, a, b, tol, at); }
  void operator()(const MomAcc &a, const MomAcc &b) {
    (*this)(a.n, b.n), (*this)(a.npos, b.npos), (*this)(a.nneg, b.nneg);
    (*this)(a.s1, b.s1), (*this)(a.s2, b.s2), (*this)(a.s3, b.s3), (*this)(a.s4, b.s4);
  }
  template <class T, size_t N>
  void operator()(const T (&a)[N], const T (&b)[N]) {
    for (size_t i = 0; i < N; ++i)
      (*this)(a[i], b[i]);
  }
};
} // namespace detail
inline Diff compare_days(const Sum *ref, const Sum *got, size_t n, Tol tol) {
  Diff d;
  for (size_t i = 0; i < n; ++i) {
    detail::SumCmp c{d, tol, static_cast<int>(i)};
#define SUM_CMP_H(f) c(ref[i].h.f, got[i].h.f);
#define SUM_CMP(f) c(ref[i].f, got[i].f);
    SUM_HEAD_FIELDS(SUM_CMP_H)
    SUM_BODY_FIELDS(SUM_CMP)
#undef SUM_CMP_H
#undef SUM_CMP
    if (!c.n_ok)
      detail::bad(d, c.at);
  }
  return d;
}

// 三级: 每持有期一份
inline Diff compare_stat(const HoldStat *ref, const HoldStat *got, int H, Tol tol) {
  Diff d;
  for (int i = 0; i < H; ++i) {
    const HoldStat &a = ref[i], &b = got[i];
    if (a.hold != b.hold || a.n != b.n || a.n_rac != b.n_rac || a.n_all != b.n_all || a.n_trig != b.n_trig) {
      detail::bad(d, i);
      continue;
    }
    const auto cmp_mom = [&](const Moments &x, const Moments &y) {
      const float fx[] = {x.mean, x.sd, x.ir, x.t, x.pos, x.skew, x.kurt}, fy[] = {y.mean, y.sd, y.ir, y.t, y.pos, y.skew, y.kurt};
      for (size_t j = 0; j < sizeof(fx) / sizeof(fx[0]); ++j)
        detail::cmp1(d, fx[j], fy[j], tol, i);
    };
    cmp_mom(a.ric, b.ric);
    cmp_mom(a.rac, b.rac);
    cmp_mom(a.ls, b.ls);
    const float fa[] = {a.beta, a.mono, a.end_n, a.cap, a.ann, a.sharpe}, fb[] = {b.beta, b.mono, b.end_n, b.cap, b.ann, b.sharpe};
    for (size_t j = 0; j < sizeof(fa) / sizeof(fa[0]); ++j)
      detail::cmp1(d, fa[j], fb[j], tol, i);
    for (int k = 0; k < kGroups; ++k)
      detail::cmp1(d, a.group[k], b.group[k], tol, i);
  }
  return d;
}
inline void merge_into(Diff &a, const Diff &b) {
  if (a.mask_bad == 0 && a.val_bad == 0 && (b.mask_bad || b.val_bad))
    a.worst_at = b.worst_at;
  a.mask_bad += b.mask_bad, a.val_bad += b.val_bad, a.compared += b.compared;
  a.worst = std::fmax(a.worst, b.worst);
}

// ---- 单候选结果 (两后端同形) ----
struct Result {
  std::vector<Row> rows;               // [H][T]
  std::vector<uint16_t> rx;            // [T][A] 已定向的 r16 (只 CPU; 账集对拍用)
  std::vector<Sum> day;                // [H][D]
  std::vector<HoldStat> stat;          // [H]
  double prep_ms = 0.0, eval_ms = 0.0; // 预处理 (标签 rank, 常驻期一次) / 评估 (每因子一次)
  StatOut reset(const Data &d, bool ranks) {
    rows.resize(static_cast<size_t>(d.hd.n) * d.T);
    day.resize(static_cast<size_t>(d.hd.n) * d.span().days());
    rx.resize(ranks ? d.span().n() : 0);
    return {.day = day.data(), .rows = rows.data(), .rx = ranks ? rx.data() : nullptr};
  }
};

// 逐日 day[H][D] → 各持有期的三级 (Fold stat_of, 两后端同一份)
inline std::vector<HoldStat> stats_of(const Data &d, const Sum *day, int D) {
  std::vector<HoldStat> st(static_cast<size_t>(d.hd.n));
  for (int i = 0; i < d.hd.n; ++i)
    st[static_cast<size_t>(i)] = stat_of({day + static_cast<size_t>(i) * D, static_cast<size_t>(D)}, d.m.at.on(d.hd.k[i], geo_of(d.seg)));
  return st;
}

// 账集 ↔ 行核 (CPU 单候选 r): 因子两端 × 层级 (FactorBooks) 逐开仓行的批收益 = Row 的端组 group / 尾部 tail (绝对; 只比 ok 行)
inline Diff compare_book(const Data &d, const Result &r, Tol tol) {
  assert(r.rx.size() == d.span().n() && "账集对拍要 CPU 的已定向 rx");
  const Span s = d.span();
  base::exec::Serial ex;
  Diff out;
  const BookBlock block{s, labels_of(d, {}), d.m.at};
  RankOrder order;
  cpu::order_ranks(ex, s, r.rx.data(), {}, order);
  std::vector<uint8_t> seen(r.rows.size());
  block.targets(ex, FactorBooks{r.rx.data(), &order}, [&](const BookAt &at, int b, const BookRow &x) {
    const int i = at.hi * d.T + at.u;
    assert(at.hi >= 0 && at.hi < d.hd.n && at.u >= 0 && at.u < d.T);
    if (seen[i]++ != b)
      detail::bad(out, i);
    const Row &w = r.rows[static_cast<size_t>(i)];
    if (w.ok) {
      const int e = b / kLevels, l = b % kLevels;
      detail::cmp1(out, x.ret, l ? w.tail[e][l - 1] : w.group[end_group(e)], tol, i);
    }
  });
  for (int hi = 0; hi < d.hd.n; ++hi)
    for (int t = 0; t < d.T; ++t)
      if (seen[hi * d.T + t] != (block.holds[hi].hd.opens(t) ? kFactorBooks : 0))
        detail::bad(out, hi * d.T + t);
  return out;
}

// T+2 两条链, 切在奇数日。偶数链的 0 从前两名跌到第三, 无缓冲换出, 有缓冲只调回等权。
inline void check_timed(Diff &out) {
  constexpr int A = kGroups, S = 5, T = 6 * S, row = 2;
  const auto hd = hold_on(rule::kHoldT2, geo_of(S), row);
  const BufAt loose{3, kBufs - 1}, tight{3, 0};
  assert(loose.in() * A == 2);
  BufBooks books;
  books.add(loose), books.add(tight);
  BookLines lines;
  lines.reset(2, T, false);
  LabelPlanes p;
  p.assign(T, A, true);
  std::ranges::fill(p.m, 1);
  std::ranges::fill(p.cap, 1.f);
  std::vector<uint8_t> eo(T * A, kEoBuy | kEoSell);
  std::vector<float> v(T * A);
  for (int d = 0; d < T / S; ++d) {
    float *x = v.data() + (d * S + row) * A;
    x[0] = d < 4 && d % 2 == 0 ? 2.f : 1.f;
    x[1] = 2.f, x[2] = 3.f - x[0];
  }
  p.lv[(2 * S + row) * A] = f2h(0.5f);
  base::exec::Serial ex;
  cpu::Workspace w;
  w.ensure(A, 1);
  int rows = 0;
  const auto block = [&](int first, int lo, int hi, int end, std::span<const uint32_t> remap) {
    const Span s{end - first, A, hd.g, lo - first, end - hi};
    const int off = first * A;
    const BookBlock q{s, hd, label_of(p, nullptr, first), eo.data() + off, first, remap};
    const RankGrid grid = RankGrid::daily(s, row);
    std::vector<uint16_t> rx(grid.cells(s));
    RankOrder order;
    const Mode mode{Frame::Cs, first ? kRev : kFwd};
    cpu::evaluate(ex, {v.data() + off, p.m.data() + off}, p.m.data() + off, mode, s, {}, {.rx = rx.data(), .grid = grid}, w, &order);
    RankOrder sorted;
    cpu::order_ranks(ex, s, rx.data(), grid, sorted);
    // 同一份定向秩: 每日一行直接排 ⇄ 含带整面反向回放, 只排调仓行。
    std::vector<uint16_t> src(s.n(), kRankNone), flip(s.n());
    for (int i = 0; i < grid.rows(s); ++i)
      for (int a = 0; a < A; ++a)
        src[grid.time(i) * A + a] = oriented(rx[i * A + a], kRev);
    RankOrder replay;
    const int times[] = {row};
    cpu::order_ranks(ex, s, src.data(), {}, replay, times, flip.data());
    for (int t = row; t < s.T; t += S)
      if (!std::ranges::equal(order.at(t).ids, sorted.at(t).ids) || !std::ranges::equal(order.at(t).ids, replay.at(t).ids) ||
          !std::ranges::equal(order.at(t).x, replay.at(t).x))
        detail::bad(out, first + t);
    q.buffers(ex, order, {&books, 1}, [&](const BookAt &at, BufAt b, const BufRow &x) {
      const int u = at.u;
      lines.add(at, b == loose ? 0 : 1, x);
      ++rows;
      const int d = u / S;
      if (u % S != row || at.t != u - first || at.v != u + 2 * S || at.span != 2 || x.count != 2)
        detail::bad(out, u);
      const double turn = d == 4 ? (b == loose ? 0.1 : 0.6) : 0.0;
      detail::cmp1(out, x.ret, d == 2 ? 0.25 : 0.0, {}, u);
      detail::cmp1(out, x.flow[rule::kFlowBuy], d < 2 ? 1.0 : turn, {1e-14, 0}, u);
      detail::cmp1(out, x.flow[rule::kFlowSell], turn, {1e-14, 0}, u);
    });
  };
  block(0, 0, 3 * S, 5 * S, {});
  // 第二块多了一个低编号资产, 末列退出; 旧仓和漂移权应一起移到右一列。
  uint32_t to[A];
  for (int a = 0; a < A; ++a)
    to[a] = a + 1 < A ? static_cast<uint32_t>(a + 1) : UINT32_MAX;
  for (int t = 0; t < T; ++t) {
    const int i = t * A;
    std::rotate(v.begin() + i, v.begin() + i + A - 1, v.begin() + i + A);
    std::rotate(p.lv.begin() + i, p.lv.begin() + i + A - 1, p.lv.begin() + i + A);
  }
  for (float &x : v)
    x = -x;
  block(S, 3 * S, T, T, to);
  if (rows != 2 * T / S)
    detail::bad(out, T);
  // 第 2 日建仓的收益跨块落在第 4 日; 第 4 日调仓的流水不因平仓越界而丢失。
  for (int b = 0; b < 2; ++b)
    for (int u = 0; u < T; ++u) {
      const float turn = u == 4 * S + row ? (b ? 0.30f : 0.05f) : 0.f;
      const auto flow = lines.flow_at(b, u);
      detail::cmp1(out, lines.ret.at(b)[u], u == 4 * S + row ? 0.125 : 0.0, {}, u);
      detail::cmp1(out, flow[rule::kFlowBuy], u == row || u == S + row ? 0.5f : turn, {}, u);
      detail::cmp1(out, flow[rule::kFlowSell], turn, {}, u);
    }
}

// 不交接: 现金缩放、漂移平仓、卖不出与冲击均须和逐档调仓核一致。
inline void check_fresh(Diff &out) {
  constexpr int A = 9;
  uint8_t buy[A], sell[A];
  std::fill_n(buy, A, kEoBuy | kEoSell);
  std::fill_n(sell, A, kEoBuy | kEoSell);
  sell[2] = 0;
  std::vector<uint16_t> imp(rule::kAmtCount * rule::kSideCount * A, f2h(0.001f));
  const Impact cost{imp.data(), A, 0.05f};
  const Trades tr{{buy, cost}, {sell, cost}, true};
  BufWork w;
  std::vector<double> weights;
  w.cur.reset(A);
  for (int i = 0; i <= A; ++i) {
    for (const double cap : {1.0, 5.5}) {
      const auto x = w.fresh(tr, cap), ref = w.book(tr, weights, 0, cap, false);
      if (x.count != ref.count)
        detail::bad(out, i);
      detail::cmp1(out, x.ret, ref.ret, {}, i);
      detail::cmp1(out, x.inv, ref.inv, {}, i);
      for (int f = 0; f < rule::kFlowFields; ++f)
        detail::cmp1(out, x.flow[f], ref.flow[f], {}, i);
    }
    if (i < A) {
      w.cur.mark(i, 1);
      ++w.cur.count[0];
      w.mem.push_back({static_cast<uint32_t>(i), {(i - 3) * 0.01f, 0.f}, 0, 1, 0});
    }
  }
}

// 满仓一只: 同秩先取 0, 次日起 0 封板, 结清窗外改持 1。续持按名义收益, 换出前一批按顺延收益。
inline Diff compare_buffer() {
  constexpr int A = kGroups, start = 4, change = start + rule::kChainDays + 1, T = change + 2;
  constexpr BufAt only{kBufTop.r, kBufs - 1};
  const rule::Hold hd = hold_on(rule::kHoldT1, geo_of(1));
  std::vector<uint16_t> rx(T * A, kRankNone);
  std::vector<uint8_t> eo(T * A, kEoBuy | kEoSell);
  LabelPlanes p;
  p.assign(T, A, true);
  std::ranges::fill(p.m, 1);
  std::ranges::fill(p.cap, 1.f);
  for (int t = start; t < T; ++t) {
    rx[t * A] = rx[t * A + 1] = kRankMax;
    p.lv[t * A] = f2h(0.25f);
    p.nv[t * A] = f2h(0.125f);
    if (t > start)
      eo[t * A] = 0;
  }
  Diff out;
  base::exec::Serial ex;
  BufBooks books = BufBooks::grid(hd);
  const auto check = [&](int first, int lo, int hi, int end) {
    const Span s{end - first, A, hd.g, lo - first, end - hi};
    const BookBlock q{s, hd, label_of(p, nullptr, first), eo.data() + first * A, first};
    RankOrder order;
    cpu::order_ranks(ex, s, rx.data() + first * A, {}, order);
    int rows = 0;
    q.buffers(ex, order, {&books, 1}, [&](const BookAt &at, BufAt b, const BufRow &x) {
      const int u = at.u;
      if (b != only)
        return;
      if (u != lo + rows || x.count != (u >= start))
        detail::bad(out, u);
      ++rows;
      const double ret = u < start || u >= change ? 0.0 : u == change - 1 ? 0.25
                                                                          : 0.125;
      detail::cmp1(out, x.ret, ret, {}, u);
      detail::cmp1(out, x.inv, u >= start, {}, u);
      detail::cmp1(out, x.flow[rule::kFlowBuy], u == start || u == change, {}, u);
      detail::cmp1(out, x.flow[rule::kFlowSell], u == change, {}, u);
      detail::cmp1(out, x.flow[rule::kFlowStuck], u == change, {}, u);
    });
    if (rows != hi - lo)
      detail::bad(out, lo);
  };
  constexpr int cut = change - 2;
  check(0, 0, T, T);
  books = {};
  books.add(only);
  check(0, 0, cut, cut + 1);
  check(cut - rule::kChainDays - 1, cut, T, T);
  check_timed(out);
  check_fresh(out);

  // 同一只票, 续持取名义值, 换出取平仓值。无有效相关的行不能残留持仓。
  const auto check_cells = [&](float expect) {
    std::vector<uint16_t> ry(T * A, kRankNone);
    const int i = start * A;
    ry[i] = kRankMax, ry[i + 1] = 0;
    rx[i + 1] = 0;
    const Chain chain{{T, A, hd.g}, hd, label_of(p, ry.data()), eo.data(), start};
    HeldCell held[A];
    Row r;
    cpu::label_row(rx.data() + i, chain, r, held);
    if (!r.ok || held[0].group() != end_group(kTop) || held[1].group() != end_group(kBot))
      detail::bad(out, i);
    detail::cmp1(out, held[0].ret(p, i), expect, {}, i);
    rx[i + 1] = kRankMax;
    r = {};
    cpu::label_row(rx.data() + i, chain, r, held);
    if (r.ok || std::ranges::any_of(held, [](HeldCell c) { return c.group() >= 0; }))
      detail::bad(out, i);
  };
  check_cells(0.125f);
  // 两只等权的端组: 0 换出且卖不出。收益按顺延 25%, 交接漂移按名义 12.5%。
  rx[(start + 1) * A] = kRankNone;
  check_cells(0.25f);
  const BookBlock q{{T, A, hd.g}, hd, label_of(p), eo.data()};
  std::vector<BookRow> dense(T * kFactorBooks);
  q.targets(ex, FactorBooks{rx.data()}, [&](const BookAt &at, int b, const BookRow &x) {
    dense[at.u * kFactorBooks + b] = x;
    if (b != kTop * kLevels)
      return;
    if (at.u == start)
      detail::cmp1(out, x.ret, 0.125, {}, at.u);
    if (at.u == start + 1) {
      detail::cmp1(out, x.flow[rule::kFlowStuck], 9.0 / 17, {1e-14, 0}, at.u);
      detail::cmp1(out, x.flow[rule::kFlowBuy], 9.0 / 17, {1e-14, 0}, at.u);
    }
  });
  // 全轴扫描与秩序两端枚举应保留相同的资产累加序, 包括封板换出的流水。
  RankOrder order;
  cpu::order_ranks(ex, q.s, rx.data(), {}, order);
  q.targets(ex, FactorBooks{rx.data(), &order}, [&](const BookAt &at, int b, const BookRow &x) {
    const BookRow &y = dense[at.u * kFactorBooks + b];
    if (x.ret != y.ret || !std::ranges::equal(x.flow.v, y.flow.v))
      detail::bad(out, at.u);
  });
  return out;
}

// CPU 驱动 (ForkJoin(threads) 切日): 预处理 + 评估 (含三级) 各计时 (wall)
inline void run_cpu(const Data &d, Result &r, int threads, int candidate = 0) {
  using Clock = std::chrono::steady_clock;
  const Span s = d.span();
  const int H = d.hd.n;
  base::exec::ForkJoin ex(threads);
  factor::stat::cpu::Workspace w;
  w.ensure(d.A, ex.threads());
  std::vector<std::vector<uint16_t>> ry(static_cast<size_t>(H), std::vector<uint16_t>(s.n()));
  const StatOut out = r.reset(d, true);
  Clock::time_point t0 = Clock::now();
  for (int i = 0; i < H; ++i)
    factor::stat::cpu::prep_label(ex, label_at(d, i, nullptr), s, ry[static_cast<size_t>(i)].data(), w);
  r.prep_ms = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
  t0 = Clock::now();
  cpu::run_batch(ex, d.batch(0, candidate, 1), d.g.m.data(), d.m, s, labels_of(d, ry), out, w);
  r.stat = stats_of(d, r.day.data(), s.days());
  r.eval_ms = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

// GPU 驱动 (一次性会话; 须 gpu::available()): rows / day 拷回对拍, 宿主 stat_of; 计时为纯 kernel (cudaEvent)
inline void run_gpu(const Data &d, Result &r) {
  const StatOut out = r.reset(d, false);
  factor::eval::gpu::run_stat(d.batch(0, 0, 1), d.g.m.data(), d.m, d.span(), labels_of(d, {}), out, &r.prep_ms, &r.eval_ms);
  r.stat = stats_of(d, r.day.data(), d.span().days());
}

// 批 ≡ 单候选, 两块直落同一日轴 ≡ 整块。只计整块评估耗时。
struct BatchCheck {
  std::vector<Sum> day;
  double ms = 0;
  Diff single, chunk, days;
};

template <class Run>
inline BatchCheck check_batches(const Data &d, const Result *ref, Tol tol, const std::vector<std::vector<uint16_t>> &ry, Run &&run) {
  const int H = d.hd.n, S = d.seg, D = d.T / S, cut = D / 2;
  const int reach = (hold_reach(d.hd, S) + S - 1) / S;
  const int back = std::min(reach, D - cut), front = std::min(reach + rule::kChainDays, cut);
  const size_t n = static_cast<size_t>(H) * D;
  BatchCheck r;
  r.day.resize(kCands * n);
  std::vector<Sum> split(kCands * n);
  const auto block = [&](int lo, int hi, int pre, int post, Sum *day, double *ms) {
    const int t = (lo - pre) * S;
    const size_t off = static_cast<size_t>(t) * d.A;
    const Span s{(hi - lo + pre + post) * S, d.A, geo_of(S), pre * S, post * S};
    run(d.batch(off, 0, kCands), d.g.m.data() + off, d.m, s, labels_of(d, ry, t), StatOut{.day = day + lo, .pitch = D}, ms);
  };
  block(0, D, 0, 0, r.day.data(), &r.ms);
  block(0, cut, 0, back, split.data(), nullptr);
  block(cut, D, front, 0, split.data(), nullptr);
  // 只出 rIC: 带前带的单日, 与完整行核逐格核有效位和值。
  const int t0 = (cut - 1) * S;
  const size_t off = static_cast<size_t>(t0) * d.A;
  std::vector<float> ric(static_cast<size_t>(H) * S);
  const Batch one = d.batch(off, 0, 1);
  const auto *gate = d.g.m.data() + off;
  const Labels labs = labels_of(d, ry, t0);
  run(one, gate, d.m, Span{2 * S, d.A, geo_of(S), S}, labs, StatOut{.ric = ric.data()}, nullptr);
  // 固定调仓: 秩按日密排, rIC 仍按行, 非调仓行无效。
  const Span two{2 * S, d.A, geo_of(S)};
  const RankGrid grid = RankGrid::daily(two, S / 2);
  const int h = d.hd.at(rule::kHoldT1);
  assert(h >= 0);
  Mode timed = d.m;
  timed.at.r[rule::kHoldT1] = static_cast<int16_t>(grid.first);
  Labels single{rule::Holds::of({rule::kHoldT1}), labs.eo, {labs.l[h]}};
  std::vector<uint16_t> rx(grid.cells(two));
  std::vector<float> line(two.T);
  run(one, gate, timed, two, single, StatOut{.ric = line.data(), .rx = rx.data(), .grid = grid}, nullptr);
  for (int t = 0; t < two.T; ++t) {
    const Row &x = ref[0].rows[static_cast<size_t>(h) * d.T + t0 + t];
    const bool ok = t % S == grid.first && x.ok;
    if (std::isnan(line[t]) != !ok)
      detail::bad(r.single, t);
    else if (ok)
      detail::cmp1(r.single, x.ric, line[t], {}, t);
  }
  for (int i = 0; i < grid.rows(two); ++i)
    for (int a = 0; a < d.A; ++a)
      if (rx[i * d.A + a] != ref[0].rx[off + grid.time(i) * d.A + a])
        detail::bad(r.single, i * d.A + a);
  for (int hi = 0; hi < H; ++hi)
    for (int t = 0; t < S; ++t) {
      const int i = hi * S + t;
      const Row &x = ref[0].rows[static_cast<size_t>(hi) * d.T + cut * S + t];
      if (std::isnan(ric[i]) != !x.ok)
        detail::bad(r.single, i);
      else if (x.ok)
        detail::cmp1(r.single, x.ric, ric[i], {}, i);
    }
  for (int c = 0; c < kCands; ++c) {
    const Sum *a = r.day.data() + c * n, *b = split.data() + c * n;
    double index[kGroups];
    for (int i = 0; i < kGroups; ++i)
      index[i] = i;
    for (int i = 0; i < H; ++i) {
      const auto &g = a[i * D].group;
      const double rho = math::spearman(index, g);
      detail::cmp1(r.single, mono_of(g), std::isnan(rho) ? 0.0 : rho, {}, i);
    }
    const auto stats = stats_of(d, a, D);
    merge_into(r.single, compare_days(ref[c].day.data(), a, n, tol));
    merge_into(r.single, compare_stat(ref[c].stat.data(), stats.data(), H, tol));
    merge_into(r.chunk, compare_stat(stats.data(), stats_of(d, b, D).data(), H, tol));
    merge_into(r.days, compare_days(ref[c].day.data(), b, n, tol));
  }
  return r;
}

inline BatchCheck batch_cpu(const Data &d, const Result *ref, Tol tol, int threads) {
  const int H = d.hd.n;
  const Span all = d.span();
  base::exec::ForkJoin ex(threads);
  factor::stat::cpu::Workspace w;
  w.ensure(d.A, ex.threads());
  std::vector<std::vector<uint16_t>> ry(static_cast<size_t>(H), std::vector<uint16_t>(all.n()));
  for (int i = 0; i < H; ++i)
    factor::stat::cpu::prep_label(ex, label_at(d, i, nullptr), all, ry[static_cast<size_t>(i)].data(), w);
  std::vector<uint16_t> rx(all.n());
  BatchCheck result = check_batches(d, ref, tol, ry, [&](const Batch &x, const uint8_t *g, const Mode &m, const Span &s, const Labels &L, StatOut out, double *ms) {
    const auto t0 = std::chrono::steady_clock::now();
    cpu::run_batch(ex, x, g, m, s, L, out, w, rx.data());
    if (ms)
      *ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
  });
  // 反向逐行、反向择时: 从原秩和日和回放, 与独立定秩并完整逐行评估对拍。
  Mode m = d.m;
  m.d = m.d == kFwd ? kRev : kFwd;
  std::vector<uint16_t> flip(all.n());
  std::ranges::transform(ref[0].rx, flip.begin(), [](uint16_t x) { return oriented(x, kRev); });
  std::vector<Sum> want(ref[0].day.size()), got(want.size());
  std::vector<float> full(static_cast<size_t>(H) * d.T), line(full.size());
  for (const bool peak : {false, true}) {
    if (peak)
      for (int i = 0; i < H; ++i)
        m.at.r[d.hd.k[i]] = static_cast<int16_t>(i % d.seg);
    cpu::evaluate(ex, d.batch(0, 0, 1).x[0], d.g.m.data(), m, all, labels_of(d, ry),
                  {.day = want.data(), .ric = full.data(), .rx = rx.data()}, w);
    const Labels lab = peak ? labels_of(d, {}) : labels_of(d, ry);
    cpu::replay(ex, all, lab, m, flip.data(), ref[0].day.data(), {.day = got.data(), .pitch = all.days(), .ric = line.data()}, w);
    merge_into(result.single, compare_days(want.data(), got.data(), got.size(), tol));
    for (size_t i = 0; i < line.size(); ++i)
      if (line[i] != full[i] && !(std::isnan(line[i]) && std::isnan(full[i])))
        detail::bad(result.single, static_cast<int>(i));
  }
  return result;
}

inline BatchCheck batch_gpu(const Data &d, const Result *ref, Tol tol) {
  return check_batches(d, ref, tol, {}, [&](const Batch &x, const uint8_t *g, const Mode &m, const Span &s, const Labels &L, StatOut out, double *ms) {
    factor::eval::gpu::run_stat(x, g, m, s, L, out, nullptr, ms);
  });
}

} // namespace factor::stat::check
