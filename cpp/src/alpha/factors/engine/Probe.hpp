// Probe — 探针层 (一个根的一种输出; 双层严格对仗生命周期): Load 之上, Engine 之下 (与篮子作业 Ledger 互不依赖).
//   趟级: init(Job)  ⇄ finish(Job)           (收作业上下文; 一趟首块前一次定形/置初值, 末块后好根一次收尾; 常驻 bytes)
//   块级: open(Ctx)  ⇄ close(Ctx, RootView)  (Ctx 带块上标签 + 逐根评估口径 Mode (含调仓时刻: 持有期几何一律 Ctx::m.at.on 取); 中间夹逐统计行 row(hi, t, r); 暂存 scratch)
//   产出一律自持: 调用方评前设参数字段, 评完 move 走产出 (无外部落点).
//   逐格 LandCellsP / 逐日 HoldP ⇄ TurnP / 逐批 RankP ⇄ BufBookP; 期线经 Realize 直落。
//   通用五探针: HoldP (逐日 Sum + 三级 + 滚动窗) ⇄ TurnP (逐日账集流水) / RankP (覆盖与调仓缓冲; 逐行一本 BufBookP 给组合) / AlphaP / IcPdfP
//     → 评估探针组 EvalProbes<X...>::fill → EvalStat (作用域与子树 wall 由 Engine.hpp ForestPass::fill 补);
//   全期 summarize / 分年 stat_of 同用 Sum::finish 与 turn_ann (分年一律 by_year, 只在 years_of 汇成 YearStat).
#pragma once

#include "alpha/factors/engine/Load.hpp" // Block / Job / LedgerLines
#include "lib/base/thread/Exec.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/stat/Book.hpp" // book_rows / FactorBooks
#include "lib/factor/stat/Contract.hpp"
#include "lib/factor/stat/Cpu.hpp" // Workspace
#include "lib/factor/stat/Fold.hpp"
#include "lib/factor/stat/Roll.hpp"          // Summary / summarize
#include "lib/math/distribution/Kll.hpp"
#include "lib/math/distribution/PdfSnap.hpp" // AggPdf

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <limits>
#include <span>
#include <tuple>
#include <vector>

namespace alpha::factors {

// ---- 根上的统计核 ----
struct Cover {
  uint64_t on = 0, all = 0;
  double sum = 0.0;
  long long rows = 0;
  void merge(const Cover &o) { on += o.on, all += o.all, sum += o.sum, rows += o.rows; }
};
void cover_rows(base::exec::ForkJoin &ex, const factor::stat::RankOrder &order, const uint8_t *m, const uint8_t *gate, const Span &s, Cover &o);
void alpha_dist(base::exec::ForkJoin &ex, const float *v, const uint8_t *m, const uint16_t *rx, int T, int A, int d, AlphaDist &o);
MiniPdf mini_pdf_of(const math::distribution::AggPdf &p);

// ---- 探针契约与折叠容器 Probes<P...> ----
// 根要交给探针的东西: 一级整行 (含 rIC) / 只逐行 rIC / 已定向秩 / 因子掩码 / alpha 平面 / 因子值
enum NeedBit : uint8_t {
  kNeedRows = 1,
  kNeedRx = 2,
  kNeedMask = 4,
  kNeedAlpha = 8,
  kNeedX = 16,
  kNeedRic = 32,
  kNeedOrder = 64
};

// 日内逐时刻 rIC: [hd][段内行] 的 ok 行 rIC 之和 / 行数 (择时据每行一批那一趟的它定调仓时刻; 因子表小图 / Inspect 日内 rIC 读它)
struct Tod {
  int S = 0;
  std::vector<double> s; // [hd · S + 段内行]
  std::vector<int> n;
  void reset(int H, int S_) {
    S = S_;
    s.assign(static_cast<size_t>(H) * static_cast<size_t>(S), 0.0);
    n.assign(s.size(), 0);
  }
  void add(int hi, int t, float v) { // 块行 t (块首恒在段首); NaN = 不 ok, 不计
    if (std::isnan(v))
      return;
    const size_t i = static_cast<size_t>(hi) * static_cast<size_t>(S) + static_cast<size_t>(t % S);
    s[i] += v, ++n[i];
  }
  float mean(int hi, int j) const {
    const size_t i = static_cast<size_t>(hi) * static_cast<size_t>(S) + static_cast<size_t>(j);
    return n[i] ? static_cast<float>(s[i] / n[i]) : std::numeric_limits<float>::quiet_NaN();
  }
};
// 择时的调仓时刻: 钉住的档 (pin ≥ 0) 照钉, 其余取日内 rIC 均值最高的开仓行 (ok 行 ≥ 3; 同高取早; 无 → −1 = 每行一批)
rule::HoldRows peak_rows(const Tod &t, const rule::Holds &hd, const rule::HoldRows &pin = {});

struct RootView {
  factor::stat::Plane x;
  factor::stat::Plane alpha;
  const uint16_t *rx = nullptr;
  factor::stat::RankOrder order;
  const factor::stat::Sum *day = nullptr; // [H][D] 本块逐日 Sum (已定向, D = 本块统计日数)
};

// 块级上下文 (open / close 共用; 趟级 = Job): 块 b (形 b.s / 评估期行 b.u0 · b.u_lo() / 末块 b.last / 门控 b.y.gate / 冲击平面 b.y.imp) + 块上的标签 L (同块各根共用) + 评估口径 m (逐根)
struct Ctx {
  base::exec::ForkJoin &ex;
  const Block &b;
  const factor::stat::Labels &L;
  factor::stat::cpu::Workspace *w = nullptr;
  factor::stat::Mode m;
  rule::Hold hd(int hi) const { return m.at.on(L.hd.k[hi], b.s.g); }
  factor::stat::BookBlock book(int hi) const { return {b.s, hd(hi), L.l[hi], L.eo, b.y.imp, b.u0}; }
};

// 探针组 (本身即 Stat 的行 sink: row(hi, t, r) 逐行收, 行已按所评方向; 逐行 rIC 另经 ric(hi, t, v) 交, 整行时由 row 顺带)
template <class... P>
struct Probes {
  std::tuple<P...> p;
  static constexpr uint8_t need(bool last) { return (uint8_t{0} | ... | P::need(last)); }
  static constexpr bool imp = (false || ... || P::imp);       // 有探针要冲击平面
  static constexpr bool kCells = (false || ... || P::kCells); // 有探针要真持有格 (只 CPU 路径交; stat/Cpu.hpp sink.cell)
  // 要 Stat 行核 (逐日 Sum / 一级行 / 逐行 rIC); 否则一个根只秩化 (组合账只要已定向秩)
  static constexpr bool kStat = (false || ... || P::kStat) || ((uint8_t{0} | ... | P::need(true)) & (kNeedRows | kNeedRic)) != 0;
  template <class Q>
  Q &at() { return std::get<Q>(p); }
  template <class Q>
  const Q &at() const { return std::get<Q>(p); }
  Bytes bytes(int H) const {
    return std::apply([&](const P &...q) { return (Bytes{} + ... + q.bytes(H)); }, p);
  }
  static constexpr Bytes scratch(int H) { return (Bytes{} + ... + P::scratch(H)); }
  void init(const Job &j) {
    std::apply([&](P &...q) { (q.init(j), ...); }, p);
  }
  void open(const Ctx &c) {
    std::apply([&](P &...q) { (q.open(c), ...); }, p);
  }
  void row(int hi, int t, const factor::stat::Row &r) {
    std::apply([&](P &...q) { (q.row(hi, t, r), ...); }, p);
    ric(hi, t, r.ok ? r.ric : std::numeric_limits<float>::quiet_NaN());
  }
  void ric(int hi, int t, float v) {
    std::apply([&](P &...q) { (q.ric(hi, t, v), ...); }, p);
  }
  void cell(int hi, int t, int a, int g, float ret) {
    std::apply([&](P &...q) { (q.cell(hi, t, a, g, ret), ...); }, p);
  }
  void close(const Ctx &c, const RootView &v) {
    std::apply([&](P &...q) { (q.close(c, v), ...); }, p);
  }
  void finish(const Job &j) {
    std::apply([&](P &...q) { (q.finish(j), ...); }, p);
  }
};

// need(last) = 根在该块 (last = 末块) 要交的东西 (NeedBit); bytes = 趟级常驻 (init 定形, 跨块) / scratch = 块级暂存 (open 定形); 都是线性字节式
struct ProbeBase {
  static constexpr uint8_t need(bool) { return 0; }
  static constexpr bool imp = false;
  static constexpr bool kCells = false;
  static constexpr bool kStat = false;
  static constexpr Bytes bytes(int) { return {}; }
  static constexpr Bytes scratch(int) { return {}; }
  void init(const Job &) {}
  void open(const Ctx &) {}
  void row(int, int, const factor::stat::Row &) {}
  void ric(int, int, float) {}
  void cell(int, int, int, int, float) {}
  void close(const Ctx &, const RootView &) {}
  void finish(const Job &) {}
};

// ---- 通用探针 ----

// 分年: 评估期日 dates 按自然年切段, 逐段 fn(年, [a, b))
template <class Fn>
void by_year(const std::vector<base::Ymd> &dates, Fn &&fn) {
  for (size_t a = 0, b; a < dates.size(); a = b) {
    const int y = base::year_of(dates[a]);
    for (b = a; b < dates.size() && base::year_of(dates[b]) == y; ++b)
      ;
    fn(y, a, b);
  }
}

// 逐日 Sum[H][评估期日] → 全期与窗统计。Run 各档留窗线供分年, Search 只留指定档。
struct HoldP : ProbeBase {
  static constexpr bool kStat = true;
  bool orient = false; // 调用方给: 自动定向
  int trace = -1;
  int seg = 0;
  rule::Holds hs;                                       // 作业的持有期
  rule::HoldRows at;                                    // 根的调仓时刻 (块上 Ctx::m.at)
  std::vector<factor::stat::Sum> day[rule::kHoldCount]; // [hd][评估期日]
  factor::stat::Summary summary[rule::kHoldCount];
  std::vector<double> wins[rule::kHoldCount]; // [hd][评估期日] 收尾日的窗 mono (不计入 = NaN)
  static constexpr Bytes bytes(int H) { return {.day = static_cast<double>(sizeof(factor::stat::Sum)) * H}; }
  void init(const Job &j) {
    seg = j.seg(), hs = j.hd();
    for (int i = 0; i < hs.n; ++i)
      day[i].assign(static_cast<size_t>(j.days()), {});
  }
  void close(const Ctx &c, const RootView &v) {
    at = c.m.at;
    const int D = c.b.s.days(), d0 = c.b.u_lo() / seg;
    for (int i = 0; i < c.L.hd.n; ++i)
      std::copy_n(v.day + static_cast<size_t>(i) * D, D, day[i].begin() + d0);
  }
  // 持有期 hi 落在因子层上的几何 (含调仓时刻)
  rule::Hold hd(int hi) const { return at.on(hs.k[hi], rule::geo_of(seg)); }
  void finish(const Job &) {
    for (int i = 0; i < hs.n; ++i)
      summary[i] = factor::stat::summarize(day[i], hd(i), orient, !orient || i == trace ? &wins[i] : nullptr);
  }
  // 持有期 hi 第 i 日 ok 行 rIC 均值 (无 ok 行 = NaN)
  float day_ric(int hi, size_t i) const { return static_cast<float>(day[hi][i].ric_mean()); }
};

// alpha 分布 (只末块取统计行)
struct AlphaP : ProbeBase {
  static constexpr uint8_t need(bool last) { return last ? kNeedAlpha | kNeedRx : 0; }
  AlphaDist d;
  void close(const Ctx &c, const RootView &v) {
    if (!c.b.last)
      return;
    const factor::stat::Span &s = c.b.s;
    assert(s.t_back == 0 && "末块止于评估期末");
    const size_t o = static_cast<size_t>(s.t_lo) * s.A;
    alpha_dist(c.ex, v.alpha.v + o, v.alpha.m + o, v.rx + o, s.t_hi() - s.t_lo, s.A, c.m.d, d);
  }
};

// 逐格 [评估期行][A] 进 out (init 一次定形, 各块按 Block::u0 写)
template <class V>
struct LandCellsP : ProbeBase {
  std::vector<V> out;
  static constexpr Bytes bytes(int) { return {.cell = sizeof(V)}; }
  void init(const Job &j) { out.assign(static_cast<size_t>(j.rows()) * j.A(), V{}); }
  V *at(const Ctx &c) { return out.data() + static_cast<size_t>(c.b.u_lo()) * c.b.s.A; }
};

struct BookP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRx; }
  static constexpr bool imp = true;
};

// 因子两端 × 层级: 批收益由行核出, 流水按建仓日直落两端均。和 HoldP 一样按日段读全期 / 分年。
struct TurnP : BookP {
  std::vector<TurnStat> day[rule::kHoldCount];
  static constexpr Bytes bytes(int H) { return {.day = static_cast<double>(sizeof(TurnStat)) * H}; }
  void init(const Job &j) {
    for (int hi = 0; hi < j.hd().n; ++hi)
      day[hi].assign(static_cast<size_t>(j.days()), {});
  }
  void close(const Ctx &c, const RootView &v) {
    namespace st = factor::stat;
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      const st::BookBlock q = c.book(hi);
      const double scale = 1.0 / (q.hd.span() * st::kEnds);
      st::book_rows(c.ex, q, st::FactorBooks{v.rx, q.s.A, q.lb.cap}, [&](int u, int b, const st::BookRow &x) {
        rule::TurnFlow &o = day[hi][q.hd.stat_day(u)].lv[b % st::kLevels];
        for (int f = 0; f < rule::kFlowFields; ++f)
          o[f] += x.flow[f] * scale;
      });
    }
  }
  TurnStat turn(int hi, size_t d0, size_t d1) const {
    TurnStat o;
    for (size_t d = d0; d < d1; ++d)
      o.merge(day[hi][d]);
    return o;
  }
};

// 调仓缓冲: 因子按持有期收全格汇总 ⇄ 组合按条目收单本账线。
struct BufferP : BookP {
  static constexpr uint8_t need(bool) { return kNeedRx | kNeedOrder; }
  static constexpr Bytes scratch(int) { return {.cell = sizeof(uint16_t), .row = sizeof(int)}; }
};
struct RankP : BufferP {
  static constexpr uint8_t need(bool) { return kNeedRx | kNeedOrder | kNeedMask; }
  Cover cover;
  struct Sum {
    double ret = 0, held = 0;
    rule::TurnFlow flow;
  };
  struct Grid {
    Sum c[factor::stat::kBufRowN][factor::stat::kBufs];
    int rows = 0;
  };
  factor::stat::BufBooks books[rule::kHoldCount];
  Grid sum[rule::kHoldCount];
  void init(const Job &j) {
    cover = {};
    for (int hi = 0; hi < j.hd().n; ++hi)
      books[hi] = factor::stat::BufBooks::grid(), sum[hi] = {};
  }
  void close(const Ctx &c, const RootView &v) {
    namespace st = factor::stat;
    cover_rows(c.ex, v.order, v.x.m, c.b.y.gate, c.b.s, cover);
    std::vector<Grid> part(static_cast<size_t>(c.ex.threads()));
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      const st::BookBlock q = c.book(hi);
      if (hi)
        std::ranges::fill(part, Grid{});
      st::buf_rows(c.ex, q, v.order, books[hi], [&](int tid, int u, BufAt b, const st::BufRow &x) {
        Sum &p = part[tid].c[b.r][b.n];
        part[tid].rows += b.r == 0 && b.n == 0;
        p.ret += c.m.r == st::Ret::Abs ? x.ret : x.ret - x.inv * q.lb.mk[u - q.u0];
        p.held += x.count;
        p.flow.merge(x.flow);
      });
      Grid &g = sum[hi];
      for (const Grid &p : part) {
        g.rows += p.rows;
        for (int r = 0; r < st::kBufRowN; ++r)
          for (int n = 0; n < st::kBufs; ++n) {
            const Sum &a = p.c[r][n];
            Sum &o = g.c[r][n];
            o.ret += a.ret, o.held += a.held, o.flow.merge(a.flow);
          }
      }
    }
  }
  BufStat stat(int hi, const rule::Hold &hd) const {
    const Grid &g = sum[hi];
    const double span = hd.span();
    BufStat out;
    for (int r = 0; r < factor::stat::kBufRowN; ++r)
      for (int n = 0; n < factor::stat::kBufs; ++n) {
        const Sum &x = g.c[r][n];
        BufTotal &o = out.c[r][n];
        o.ret = x.ret / span;
        o.hold = g.rows ? static_cast<float>(x.held / g.rows) : 0.f;
        for (int f = 0; f < rule::kFlowFields; ++f)
          o.flow[f] = x.flow[f] / span;
      }
    return out;
  }
};

// 组合一组一个持有期。同根共用秩序与交接链, 同本只算一次。偏移型平仓行唯一, 锚点型按日切, 均可直落。
struct BufBookP : BufferP {
  factor::stat::BufBooks books;
  std::vector<BookLines> out;
  std::vector<size_t> slots[factor::stat::kBufRowN][factor::stat::kBufs];
  size_t add(BufAt b) {
    books.add(b);
    const size_t i = out.size();
    slots[b.r][b.n].push_back(i);
    out.emplace_back();
    return i;
  }
  Bytes bytes(int) const { return {.row = static_cast<double>(out.size()) * sizeof(float) * (1 + rule::kFlowFields)}; }
  void init(const Job &j) {
    assert(j.hd().n == 1 && !out.empty());
    books.held.clear();
    for (BookLines &e : out)
      e.reset(1, j.rows(), j.imp());
  }
  void close(const Ctx &c, const RootView &v) {
    namespace st = factor::stat;
    const st::BookBlock q = c.book(0);
    const st::Realize z(q.hd, out.front().ret.P);
    st::buf_rows(c.ex, q, v.order, books, [&](int, int u, BufAt b, const st::BookRow &x) {
      for (size_t i : slots[b.r][b.n])
        out[i].add(z, 0, u, x);
    });
  }
};

// 逐行 rIC: 本块统计行 line (Inspect 整期一块 / Agent 逐块读) → 分布 + 日内逐时刻 tod
struct IcPdfP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRic; }
  static constexpr Bytes bytes(int H) { return {.row = static_cast<double>(sizeof(float)) * H}; }
  int t_lo = 0;
  LedgerLines line; // [hd][本块统计行] (无 ok = NaN)
  std::vector<math::distribution::Kll> kll;
  math::distribution::AggPdf pdf[rule::kHoldCount];
  Tod tod;
  void init(const Job &j) {
    kll.clear();
    kll.reserve(static_cast<size_t>(j.hd().n));
    for (int i = 0; i < j.hd().n; ++i)
      kll.emplace_back(math::distribution::kAggKllCap, math::distribution::kAggKllResolution);
    tod.reset(j.hd().n, j.seg());
  }
  void open(const Ctx &c) {
    const factor::stat::Span &s = c.b.s;
    t_lo = s.t_lo;
    line.reset(c.L.hd.n, s.t_hi() - t_lo);
  }
  void ric(int hi, int t, float v) { line.at(hi)[t - t_lo] = v; }
  void close(const Ctx &, const RootView &) {
    std::vector<float> ok;
    ok.reserve(line.P);
    for (int hi = 0; hi < line.n; ++hi) {
      const float *g = line.at(hi);
      ok.clear();
      for (int i = 0; i < line.P; ++i) {
        tod.add(hi, t_lo + i, g[i]);
        if (!std::isnan(g[i]))
          ok.push_back(g[i]);
      }
      kll[static_cast<size_t>(hi)].add(ok);
    }
  }
  void finish(const Job &j) {
    line = {};
    for (int i = 0; i < j.hd().n; ++i)
      pdf[i].fill(kll[static_cast<size_t>(i)], 3);
    std::vector<math::distribution::Kll>().swap(kll);
  }
};

// 一份口径 = 分层 | 尾部 | LS。Inspect 收各持有期绝对与超额两份, Run 明细只收一档超额。
struct NavP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRows; }
  int only = -1, sel = -1, u0 = 0;
  factor::stat::Realize z[rule::kHoldCount];
  LedgerLines out;
  int lines(int H) const { return only < 0 ? H * kNavLines : kNavSet; }
  Bytes bytes(int H) const { return {.day = static_cast<double>(sizeof(float)) * lines(H)}; }
  void init(const Job &j) {
    sel = only < 0 ? -1 : j.hd().at(static_cast<rule::HoldId>(only));
    assert(only < 0 || sel >= 0);
    out.reset(lines(j.hd().n), j.days());
  }
  void open(const Ctx &c) {
    u0 = c.b.u0;
    const int S = c.b.s.g.S;
    for (int hi = 0; hi < c.L.hd.n; ++hi)
      z[hi] = factor::stat::Realize(c.hd(hi), out.P * S);
  }
  void row(int hi, int t, const factor::stat::Row &r) {
    namespace st = factor::stat;
    if (!r.ok || (sel >= 0 && hi != sel))
      return;
    const int exit = z[hi].exit(u0 + t);
    if (exit < 0)
      return;
    const int p = exit / z[hi].hd.g.S;
    const auto put = [&](int base, st::Ret to) {
      const auto add = [&](int i, double v) { out.at(base + i)[p] += static_cast<float>(v / z[hi].span); };
      for (int k = 0; k < st::kGroups; ++k)
        add(k, st::group_as(r, k, to));
      add(kNavLayers, st::ls_row(r, to));
      for (int j = 0; j < kTails; ++j) {
        const double top = st::tail_as(r, st::kTop, j, to), bot = st::tail_as(r, st::kBot, j, to);
        add(layer_tail(st::kTop, j), top);
        add(layer_tail(st::kBot, j), bot);
        add(kNavLayers + 1 + j, (top - bot) / 2);
      }
    };
    if (sel < 0)
      put(hi * kNavLines, st::Ret::Abs);
    put(sel < 0 ? hi * kNavLines + kNavSet : 0, st::Ret::Excess);
  }
};

// 一个持有期的分年 (评估期日 dates 按自然年; 只列 ok 行 ≥ 3 的年): 年内逐日 Sum 之和 stat_of + 窗 mono (HoldP) / 年内逐日流水之和 (TurnP)
std::vector<YearStat> years_of(const std::vector<base::Ymd> &dates, const HoldP &h, const TurnP &c, int hi);
// 持有期 hi 的日内 rIC 小图 (逐 tod_bin 行并一点, 点内样本加权)
MiniTod mini_tod_of(const Tod &t, int hi);

// 评估探针组 (Run / Inspect / Agent 观察): 通用五探针 + 调用方另加的 X...; fill = 好根的 EvalStat (作业跑完之后; 作用域与子树 wall 由作业补)
template <class... X>
struct EvalProbes : Probes<HoldP, TurnP, RankP, AlphaP, IcPdfP, X...> {
  void fill(const Job &j, EvalStat &st, const Tod &all_rows) const {
    const HoldP &h = this->template at<HoldP>();
    const TurnP &c = this->template at<TurnP>();
    const RankP &rank = this->template at<RankP>();
    const IcPdfP &ic = this->template at<IcPdfP>();
    const Cover &cv = rank.cover;
    const std::vector<base::Ymd> dates = j.dm.stat_dates();
    st = EvalStat{};
    assert(cv.all > 0 && "截面池全空: 区间内无在池格");
    st.valid_pct = static_cast<float>(100.0 * static_cast<double>(cv.on) / static_cast<double>(cv.all));
    st.rank_pct = cv.rows > 0 ? static_cast<float>(100.0 * cv.sum / static_cast<double>(cv.rows)) : 0.f;
    st.by_hold.reserve(static_cast<size_t>(h.hs.n));
    for (int hi = 0; hi < h.hs.n; ++hi)
      st.by_hold.push_back({h.summary[hi].hold, c.turn(hi, 0, dates.size()), rank.stat(hi, h.hd(hi)), mini_pdf_of(ic.pdf[hi]), mini_tod_of(all_rows, hi),
                            years_of(dates, h, c, hi), h.summary[hi].roll});
    st.alpha_pdf = mini_pdf_of(this->template at<AlphaP>().d.pdf);
  }
};
// 评估探针组的两种口径: 只出 EvalStat (Run / Agent view) ⇄ 另出一个持有期的逐日分层 (Agent eval_factor)
using RunProbes = EvalProbes<>;
using DayProbes = EvalProbes<NavP>;

} // namespace alpha::factors
