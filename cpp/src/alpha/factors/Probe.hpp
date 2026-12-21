// Probe — 探针层 (一个根的一种输出; 双层严格对仗生命周期): Load 之上, Engine 之下 (与篮子作业 Ledger 互不依赖).
//   趟级: init(Job)  ⇄ finish(Job)           (收作业上下文; 一趟首块前一次定形/置初值, 末块后好根一次收尾; 常驻 bytes)
//   块级: open(Ctx)  ⇄ close(Ctx, RootView)  (Ctx 带块上标签 + 逐根评估口径 Mode (含调仓时刻: 持有期几何一律 Ctx::m.at.on 取); 中间夹逐统计行 row(hi, t, r); 暂存 scratch)
//   产出一律自持: 调用方评前设参数字段, 评完 move 走产出 (无外部落点).
//   落地三形 (行轴 = 评估期行 Job::rows): LandCellsP<V> (逐格 out) / LinesP (期线 out: Lines 直落, 按日切线程) / TurnP (账线 bs: 账集 book_rows → BookSink).
//   通用六探针: HoldP (逐日 Sum + 三级 + 滚动窗) ⇄ TurnP (逐日账集流水) / BufP (调仓缓冲; 逐行一本 BufBookP 给组合) / CoverP / AlphaP / IcPdfP
//     → 评估探针组 EvalProbes<X...>::fill → EvalStat (作用域与子树 wall 由 Engine.hpp ForestPass::fill 补);
//   全期 / 分年同一 finish: 逐日 Sum 之和 stat_of ⇄ 逐日流水之和 turn_ann (分年一律 by_year, 只在 years_of 汇成 YearStat).
#pragma once

#include "alpha/factors/Load.hpp" // Block / Job / 期线 Lines
#include "lib/base/thread/Exec.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/stat/Book.hpp" // book_rows / FactorBooks
#include "lib/factor/stat/Contract.hpp"
#include "lib/factor/stat/Cpu.hpp" // Workspace
#include "lib/factor/stat/Fold.hpp"
#include "lib/factor/stat/Roll.hpp"          // Day / roll_of
#include "lib/math/distribution/PdfSnap.hpp" // AggPdf / Kll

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
void cover_rows(base::exec::ForkJoin &ex, const uint16_t *rx, const uint8_t *m, const uint8_t *gate, int t0, int t1, int A, Cover &o);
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
  kNeedRic = 32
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
  const factor::stat::Sum *day = nullptr; // [H][D] 本块逐日 Sum (已定向, D = 本块统计日数)
};

// 块级上下文 (open / close 共用; 趟级 = Job): 块 b (形 b.s / 评估期行 b.u0 · b.u_lo() / 末块 b.last / 门控 b.y.gate / 冲击平面 b.y.imp) + 块上的标签 L (同块各根共用) + 评估口径 m (逐根)
struct Ctx {
  base::exec::ForkJoin &ex;
  const Block &b;
  const factor::stat::Labels &L;
  factor::stat::cpu::Workspace *w = nullptr;
  factor::stat::Mode m;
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
  static constexpr Bytes bytes(int H) { return (Bytes{} + ... + P::bytes(H)); }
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
  void cell(int hi, int t, int a, int g, const factor::stat::Pos &x, const float *y) {
    std::apply([&](P &...q) { (q.cell(hi, t, a, g, x, y), ...); }, p);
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
  void cell(int, int, int, int, const factor::stat::Pos &, const float *) {}
  void close(const Ctx &, const RootView &) {}
  void finish(const Job &) {}
};

// ---- 通用探针与两种落地基类 ----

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

// 逐日 Sum[H][评估期日] (各块按绝对日拼回) → 三级 HoldStat[H] (毛; Fold stat_of: 全期之和 + 日净值 LS) + 滚动窗 roll_of + 收尾日的窗 mono wins;
//   读法 sign[hd]: 照所评方向 (+1) ⇄ orient = 自动定向 (Search): 逐档号 = 该档正向中位窗 mono 的号 (Roll.hpp sign_of), 为负即该档逐日反读, 其后一律按定向后的读
struct HoldP : ProbeBase {
  static constexpr bool kStat = true;
  bool orient = false;             // 调用方给: 自动定向
  int sign[rule::kHoldCount] = {}; // [hd] 读法 (−1 = 该档逐日已反读: 规范串应加前导 '-')
  int seg = 0, n_hold = 0;
  rule::Holds hs;                                       // 作业的持有期
  rule::HoldRows at;                                    // 根的调仓时刻 (块上 Ctx::m.at)
  std::vector<factor::stat::Sum> day[rule::kHoldCount]; // [hd][评估期日]
  factor::stat::HoldStat hold[rule::kHoldCount];
  factor::stat::Roll roll[rule::kHoldCount];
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
    n_hold = hs.n;
    for (int i = 0; i < n_hold; ++i) {
      sign[i] = orient ? factor::stat::sign_of(factor::stat::roll_of(day[i], hd(i))) : 1;
      if (sign[i] < 0)
        day[i] = factor::stat::oriented(day[i], sign[i]);
      hold[i] = factor::stat::stat_of(day[i], hd(i));
      roll[i] = factor::stat::roll_of(day[i], hd(i), &wins[i]);
    }
  }
  // 持有期 hi 第 i 日 ok 行 rIC 均值 (无 ok 行 = NaN)
  float day_ric(int hi, size_t i) const { return static_cast<float>(day[hi][i].ric_mean()); }
};

// 池内有效率 / 可秩率
struct CoverP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRx | kNeedMask; }
  Cover cv;
  float valid_pct = 0.f, rank_pct = 0.f;
  void close(const Ctx &c, const RootView &v) {
    const factor::stat::Span &s = c.b.s;
    cover_rows(c.ex, v.rx, v.x.m, c.b.y.gate, s.t_lo, s.t_hi(), s.A, cv);
  }
  void finish(const Job &) {
    assert(cv.all > 0 && "截面池全空: 区间内无在池格");
    valid_pct = static_cast<float>(100.0 * static_cast<double>(cv.on) / static_cast<double>(cv.all));
    rank_pct = cv.rows > 0 ? static_cast<float>(100.0 * cv.sum / static_cast<double>(cv.rows)) : 0.f;
  }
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

// 落地基类 1: 逐格 [评估期行][A] 进 out (init 一次定形, 各块按 Block::u0 写)
template <class V>
struct LandCellsP : ProbeBase {
  std::vector<V> out;
  static constexpr Bytes bytes(int) { return {.cell = sizeof(V)}; }
  void init(const Job &j) { out.assign(static_cast<size_t>(j.rows()) * j.A(), V{}); }
  V *at(const Ctx &c) { return out.data() + static_cast<size_t>(c.b.u_lo()) * c.b.s.A; }
};

// 落地基类 2: 期线 (init 由派生类 lines() 定形; 块内逐行 add(线, 块内行, 量) 直落 Lines (按日切线程); finish 交出期线)
struct LinesP : ProbeBase {
  Lines ln;
  LedgerLines out;
  int u0 = 0; // 本块行 0 的评估期行
  // n 条线, 线 i 的持有期 hold_of(i), 一律记在平仓行; stride = 每几行并一期
  template <class HoldOf>
  void lines(const Job &j, int n, int stride, HoldOf &&hold_of) {
    ln.reset(n, j.seg(), stride, j.rows(), hold_of, [](int) { return true; });
  }
  void open(const Ctx &c) {
    assert(c.b.u0 + c.b.s.t_hi() <= ln.rz[0].T && "期线与作用域不符");
    ln.on(c.m.at);
    u0 = c.b.u0;
  }
  void add(int i, int t, double x) { ln.add(i, u0 + t, x); }
  void finish(const Job &) {
    out = std::move(ln.out);
    ln = Lines{};
  }
};

// 落地基类 3: 因子账集 (stat/Book.hpp FactorBooks: 两端 × 层级全部本, 每块每持有期一趟 book_rows) → 账线写端 BookSink (本 = 持有期 hi · kBooks + 本; 流水全部字段, 各金额段冲击齐备);
//   都已实现 (÷ h̄, 与 Realize 同约); 只记流水 (建仓行即付; 收益由行核出, 不重记) → 逐日 TurnStat (各层级两端均; 全期 / 分年 = 日段之和)
struct TurnP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRx; }
  static constexpr bool imp = true;
  static constexpr int kEnds = factor::stat::kEnds, kLevels = factor::stat::kLevels, kBooks = factor::stat::kFactorBooks;
  static constexpr Bytes bytes(int H) { return {.day = static_cast<double>(sizeof(float)) * kBooks * rule::kFlowFields * H}; }
  factor::stat::BookSink bs;
  void init(const Job &j) {
    bs.reset(j.hd().n * kBooks, j.imp(), false, j.seg(), j.seg(), j.rows(), [&](int b) { return j.hd().k[b / kBooks]; });
  }
  void open(const Ctx &c) { bs.on(c.m.at); }
  void close(const Ctx &c, const RootView &v) {
    namespace st = factor::stat;
    const st::Span &s = c.b.s;
    for (int hi = 0; hi < c.L.hd.n; ++hi)
      st::book_rows(c.ex, s, c.m.at.on(c.L.hd.k[hi], s.g), c.L.l[hi], c.L.eo, st::FactorBooks{v.rx, s.A, c.L.l[hi].cap}, c.b.y.imp, bs.at(c.b.u0, hi * kBooks, kBooks));
  }
  // 持有期 hi 第 [d0, d1) 统计日的流水之和 (各层级的两端均)
  TurnStat turn(int hi, size_t d0, size_t d1) const {
    TurnStat o;
    for (int b = 0; b < kBooks; ++b)
      for (int f = 0; f < rule::kFlowFields; ++f) {
        const float *x = bs.flow(f, hi * kBooks + b);
        double v = 0.0;
        for (size_t d = d0; d < d1; ++d)
          v += x[d];
        o.lv[b % kLevels][f] += v / kEnds;
      }
    return o;
  }
};

// 调仓缓冲 (stat/Book.hpp buf_members → buf_rows; 每块每持有期一趟, 全部持仓率行 × 缓冲率档同趟) → BufStat[持有期]: 各本收益和 (按评估口径: 超额 = v − 在仓比例 · mk) + 流水
//   (都 ÷ h̄) + 日均持仓只数. 成员与实持权沿交接链路径依赖: 块按序来, 本块统计行末前 front 日的成员位按评估期行号带给下块 (= 下块前带, 下块只从统计首行起续算),
//   各链末一批的实持权 BufHeld 原样带过去 (分块 ≡ 整张量). 暂存 (成员位 in / 只数 n) 跨持有期 / 块复用, 末块释放
struct BufP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRx; }
  static constexpr bool imp = true;
  static constexpr int R = factor::stat::kBufRowN, NB = factor::stat::kBufs;
  static constexpr Bytes scratch(int) { return {.cell = 1.0 * R, .row = 2.0 * R * NB}; }
  struct Carry {
    int u0 = 0;              // 首行的评估期行
    std::vector<uint8_t> in; // [行][A] 成员位
  };
  Bands bands;
  Carry carry[rule::kHoldCount][R];
  std::vector<factor::stat::BufHeld> wh[rule::kHoldCount]; // [hd][R · h] 各链末一批的实持权
  BufStat buf[rule::kHoldCount];
  double held[rule::kHoldCount][R][NB] = {}; // 统计开仓行的成员只数之和
  long long rows[rule::kHoldCount] = {};     // 统计开仓行数
  std::vector<uint8_t> in[R];                // 暂存: [持仓率行] 块形 [T][A] 成员位
  std::vector<uint16_t> n;                   // 暂存: [行][T][档] 成员只数
  void init(const Job &j) {
    bands = j.n.bands;
    for (int i = 0; i < j.hd().n; ++i) {
      buf[i] = {}, rows[i] = 0;
      for (int r = 0; r < R; ++r)
        carry[i][r] = {};
      wh[i].assign(static_cast<size_t>(R) * static_cast<size_t>(hold_on(j.hd().k[i], factor::geo_of(j.seg())).h), {});
    }
    std::fill_n(&held[0][0][0], rule::kHoldCount * R * NB, 0.0);
  }
  void close(const Ctx &c, const RootView &v) {
    walk(c, v, [](int, int, int, int, double, const rule::TurnFlow &) {});
  }
  // 同 close, 每批另交 on(持有期 hi, 块内行 t, 持仓率行 r, 缓冲率档 b, 绝对收益, 流水): 同一 (hi, r, b) 一行恰一次, 跨线程
  template <class On>
  void walk(const Ctx &c, const RootView &v, On &&on) {
    namespace st = factor::stat;
    const st::Span &s = c.b.s;
    const size_t A = static_cast<size_t>(s.A);
    const int u0 = c.b.u0;
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      const rule::Hold hd = c.m.at.on(c.L.hd.k[hi], s.g);
      const st::Label &lb = c.L.l[hi];
      const double span = hd.span();
      BufStat &o = buf[hi];
      for (int t = s.t_lo; t < s.t_hi(); ++t)
        rows[hi] += hd.opens(t);
      uint8_t *ip[R];
      n.assign(static_cast<size_t>(R) * s.T * NB, 0);
      int t0 = 0;
      for (int r = 0; r < R; ++r) {
        in[r].assign(s.n(), 0);
        ip[r] = in[r].data();
        const Carry &cr = carry[hi][r];
        if (cr.in.empty())
          continue;
        t0 = s.t_lo;
        const int k = u0 - cr.u0;
        assert(k >= 0 && (static_cast<size_t>(k) + static_cast<size_t>(t0)) * A <= cr.in.size() && "上块带来的成员位须盖住本块前带");
        std::copy_n(cr.in.begin() + static_cast<std::ptrdiff_t>(static_cast<size_t>(k) * A), static_cast<size_t>(t0) * A, in[r].begin());
      }
      st::buf_members(c.ex, s, hd, lb, c.L.eo, v.rx, t0, ip, n.data());
      struct Acc {
        double ret[R][NB] = {}, n[R][NB] = {};
        rule::TurnFlow flow[R][NB];
      };
      std::vector<Acc> part(static_cast<size_t>(c.ex.threads()));
      assert(wh[hi].size() == static_cast<size_t>(R * hd.h));
      st::buf_rows(c.ex, s, hd, lb, c.L.eo, ip, c.b.y.imp, u0, wh[hi].data(),
                   [&](int tid, int t, int r, int b, double ret, double inv, int n, const rule::TurnFlow &flow) {
                     Acc &p = part[static_cast<size_t>(tid)];
                     p.ret[r][b] += c.m.r == st::Ret::Abs ? ret : ret - inv * static_cast<double>(lb.mk[t]);
                     p.n[r][b] += n;
                     p.flow[r][b].merge(flow);
                     on(hi, t, r, b, ret, flow);
                   });
      for (const Acc &p : part)
        for (int r = 0; r < R; ++r)
          for (int b = 0; b < NB; ++b) {
            o.ret[r][b] += p.ret[r][b] / span;
            held[hi][r][b] += p.n[r][b];
            for (int f = 0; f < rule::kFlowFields; ++f)
              o.flow[r][b][f] += p.flow[r][b][f] / span;
          }
      for (int r = 0; r < R; ++r) {
        for (int b = 0; b < NB; ++b)
          o.hold[r][b] = rows[hi] > 0 ? static_cast<float>(held[hi][r][b] / static_cast<double>(rows[hi])) : 0.f;
        Carry &cr = carry[hi][r];
        if (c.b.last) {
          cr = {};
          continue;
        }
        assert(!bands.whole && "分块作业才有下一块");
        const int r0 = std::max(0, s.t_hi() - bands.front * s.g.S); // 下块前带 = 本块统计末行前 front 日
        cr.u0 = u0 + r0;
        cr.in.assign(in[r].begin() + static_cast<std::ptrdiff_t>(static_cast<size_t>(r0) * A), in[r].begin() + static_cast<std::ptrdiff_t>(static_cast<size_t>(s.t_hi()) * A));
      }
      if (c.b.last)
        std::vector<st::BufHeld>().swap(wh[hi]);
    }
    if (c.b.last) {
      for (std::vector<uint8_t> &x : in)
        std::vector<uint8_t>().swap(x);
      std::vector<uint16_t>().swap(n);
    }
  }
};

// 组合账 = 条目的缓冲本一本 (持仓率行 m × 缓冲率档 bn; 调用方评前设) 的逐行账线: 同 BufP 沿链记账, 只取该本 → 账线写端 BookSink (本 = 持有期 hi):
//   绝对收益 (平仓行实现) + 流水 (建仓行即付; 各金额段冲击齐备) → books(hi). 块内先按行暂存, 块后按行序落期线 (链跨线程, 期线不并发写)
struct BufBookP : BufP {
  int m = -1, bn = -1;
  static constexpr Bytes bytes(int H) { return {.row = static_cast<double>(sizeof(float)) * (1 + rule::kFlowFields) * H}; }
  static constexpr Bytes scratch(int H) { return BufP::scratch(H) + Bytes{.row = (static_cast<double>(sizeof(double)) * (1 + rule::kFlowFields) + 1.0) * H}; }
  factor::stat::BookSink bs;
  std::vector<double> ret;          // 暂存: [hd][块内行]
  std::vector<rule::TurnFlow> flow; // 暂存: [hd][块内行]
  std::vector<uint8_t> hit;         // 暂存: [hd][块内行] 该本在此行开了一批
  void init(const Job &j) {
    assert(m >= 0 && m < R && bn >= 0 && bn < NB && "组合账: 缓冲本越界");
    BufP::init(j);
    bs.reset(j.hd().n, j.imp(), true, j.seg(), 1, j.rows(), [&](int b) { return j.hd().k[b]; });
  }
  void open(const Ctx &c) { bs.on(c.m.at); }
  void close(const Ctx &c, const RootView &v) {
    const size_t T = static_cast<size_t>(c.b.s.T), H = static_cast<size_t>(c.L.hd.n);
    ret.assign(H * T, 0.0), flow.assign(H * T, {}), hit.assign(H * T, 0);
    walk(c, v, [&](int hi, int t, int r, int b, double x, const rule::TurnFlow &f) {
      if (r != m || b != bn)
        return;
      const size_t i = static_cast<size_t>(hi) * T + static_cast<size_t>(t);
      assert(!hit[i] && "一本一行一批");
      ret[i] = x, flow[i] = f, hit[i] = 1;
    });
    for (size_t hi = 0; hi < H; ++hi) {
      auto put = bs.at(c.b.u0, static_cast<int>(hi), 1);
      for (size_t t = 0; t < T; ++t)
        if (const size_t i = hi * T + t; hit[i])
          put(0, static_cast<int>(t), &ret[i], &flow[i]);
    }
    if (c.b.last)
      std::vector<double>().swap(ret), std::vector<rule::TurnFlow>().swap(flow), std::vector<uint8_t>().swap(hit);
  }
  BookLines books(int hi) const { return bs.books(hi, 1); }
};

// 逐行 rIC: 分布 (块内逐行暂存, close 折进 Kll; 末块即释放暂存) + 日内逐时刻 tod (本趟开仓行; 择时那一趟由调用方换成每行一批那一趟的);
//   land → 另把逐行 rIC 落 line [hd][评估期行] (无 ok = NaN; Inspect / Agent 观察的 rIC 时序)
struct IcPdfP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRic; }
  static constexpr Bytes scratch(int H) { return {.row = static_cast<double>(sizeof(float)) * H}; }
  bool land = false;             // 调用方给: 落逐行 rIC
  int rows = 0, t_lo = 0, n = 0; // 评估期行数 / 本块统计行
  std::vector<float> got;        // [hd][本块统计行]
  std::vector<math::distribution::Kll> kll;
  math::distribution::AggPdf pdf[rule::kHoldCount];
  Tod tod;
  std::vector<float> line; // [hd][评估期行] (land)
  void init(const Job &j) {
    rows = j.rows();
    kll.clear();
    kll.reserve(static_cast<size_t>(j.hd().n));
    for (int i = 0; i < j.hd().n; ++i)
      kll.emplace_back(math::distribution::kAggKllCap, math::distribution::kAggKllResolution);
    tod.reset(j.hd().n, j.seg());
    if (land)
      line.assign(static_cast<size_t>(j.hd().n) * static_cast<size_t>(rows), std::numeric_limits<float>::quiet_NaN());
  }
  void open(const Ctx &c) {
    const factor::stat::Span &s = c.b.s;
    t_lo = s.t_lo, n = s.t_hi() - s.t_lo;
    got.assign(static_cast<size_t>(c.L.hd.n) * static_cast<size_t>(n), std::numeric_limits<float>::quiet_NaN());
  }
  void ric(int hi, int t, float v) { got[static_cast<size_t>(hi) * static_cast<size_t>(n) + static_cast<size_t>(t - t_lo)] = v; }
  void close(const Ctx &c, const RootView &) {
    const int u0 = c.b.u_lo();
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      const std::span<const float> g = std::span<const float>(got).subspan(static_cast<size_t>(hi) * static_cast<size_t>(n), static_cast<size_t>(n));
      if (land)
        std::copy(g.begin(), g.end(), line.begin() + static_cast<std::ptrdiff_t>(static_cast<size_t>(hi) * static_cast<size_t>(rows) + static_cast<size_t>(u0)));
      std::vector<float> ok;
      ok.reserve(g.size());
      for (int i = 0; i < n; ++i) {
        tod.add(hi, t_lo + i, g[static_cast<size_t>(i)]);
        if (!std::isnan(g[static_cast<size_t>(i)]))
          ok.push_back(g[static_cast<size_t>(i)]);
      }
      kll[static_cast<size_t>(hi)].add(ok);
    }
    if (c.b.last)
      std::vector<float>().swap(got);
  }
  void finish(const Job &j) {
    for (int i = 0; i < j.hd().n; ++i)
      pdf[i].fill(kll[static_cast<size_t>(i)], 3);
    std::vector<math::distribution::Kll>().swap(kll);
  }
};

// 分层 / 尾部 / LS 的逐行批收益 → Realize 日净值线 (Inspect: 全部持有期 × kNavLines; agent eval_factor: 一个持有期 × kNavExcess)
// 线 i ∈ [0, kNavLines) 在行 r 的批收益 (线序见 Table.hpp kNavLines; Row 恒绝对, 线按自己的口径经契约 group_as / tail_as / ls_row 读); 不 ok → 0
inline double nav_value(const factor::stat::Row &r, int i) {
  if (!r.ok)
    return 0.0;
  using factor::stat::kBot, factor::stat::kTop, factor::stat::Ret;
  if (i >= 2 * kNavLayers) {
    const Ret to = i < 2 * kNavLayers + kNavLs ? Ret::Abs : Ret::Excess;
    const int j = i - 2 * kNavLayers - (to == Ret::Abs ? 0 : kNavLs);
    return j == 0 ? factor::stat::ls_row(r, to) : 0.5 * (factor::stat::tail_as(r, kTop, j - 1, to) - factor::stat::tail_as(r, kBot, j - 1, to));
  }
  const Ret to = i < kNavLayers ? Ret::Abs : Ret::Excess;
  const int k = to == Ret::Abs ? i : i - kNavLayers;
  if (k < factor::stat::kGroups)
    return factor::stat::group_as(r, k, to);
  return factor::stat::tail_as(r, (k - factor::stat::kGroups) / kTails, (k - factor::stat::kGroups) % kTails, to);
}
// 超额线 i ∈ [0, kNavExcess) 在 kNavLines 线序里的号
inline constexpr int nav_excess(int i) { return i < kNavLayers ? kNavLayers + i : kNavLayers + kNavLs + i; }

// 持有期 only 在 hd 里的下标; only < 0 (全部持有期) → −1
inline int only_of(const rule::Holds &hd, int only) {
  if (only < 0)
    return -1;
  const int i = hd.at(static_cast<rule::HoldId>(only));
  assert(i >= 0 && "only 须是本层标签组之一");
  return i;
}

struct NavP : LinesP {
  static constexpr uint8_t need(bool) { return kNeedRows; }
  int only = -1; // 调用方给: HoldId → 只出它的 kNavExcess 条超额线; −1 = 全部持有期 × kNavLines
  int sel = -1;
  static constexpr Bytes bytes(int H) { return {.day = static_cast<double>(sizeof(float)) * kNavLines * H}; }
  void init(const Job &j) {
    sel = only_of(j.hd(), only);
    lines(j, only < 0 ? j.hd().n * kNavLines : kNavExcess, j.seg(), [&](int i) { return only < 0 ? j.hd().k[i / kNavLines] : static_cast<rule::HoldId>(only); });
  }
  void row(int hi, int t, const factor::stat::Row &r) {
    if (only >= 0 && hi != sel)
      return;
    if (only < 0)
      for (int i = 0; i < kNavLines; ++i)
        add(hi * kNavLines + i, t, nav_value(r, i));
    else
      for (int i = 0; i < kNavExcess; ++i)
        add(i, t, nav_value(r, nav_excess(i)));
  }
};

// 一个持有期的分年 (评估期日 dates 按自然年; 只列 ok 行 ≥ 3 的年): 年内逐日 Sum 之和 stat_of + 窗 mono (HoldP) / 年内逐日流水之和 (TurnP)
std::vector<YearStat> years_of(const std::vector<base::Ymd> &dates, const HoldP &h, const TurnP &c, int hi);
// 持有期 hi 的日内 rIC 小图 (逐 tod_bin 行并一点, 点内样本加权)
MiniTod mini_tod_of(const Tod &t, int hi);

// 评估探针组 (Run / Inspect / Agent 观察): 通用六探针 + 调用方另加的 X...; fill = 好根的 EvalStat (作业跑完之后; 作用域与子树 wall 由作业补)
template <class... X>
struct EvalProbes : Probes<HoldP, TurnP, BufP, CoverP, AlphaP, IcPdfP, X...> {
  void fill(const Job &j, EvalStat &st) const {
    const HoldP &h = this->template at<HoldP>();
    const TurnP &c = this->template at<TurnP>();
    const BufP &bf = this->template at<BufP>();
    const IcPdfP &ic = this->template at<IcPdfP>();
    const CoverP &cv = this->template at<CoverP>();
    const std::vector<base::Ymd> dates = j.dm.stat_dates();
    st = EvalStat{};
    st.valid_pct = cv.valid_pct;
    st.rank_pct = cv.rank_pct;
    st.n_hold = h.n_hold;
    std::copy_n(h.hold, h.n_hold, st.hold);
    for (int hi = 0; hi < h.n_hold; ++hi) {
      st.turn[hi] = c.turn(hi, 0, dates.size());
      st.buf[hi] = bf.buf[hi];
      st.ic_pdf[hi] = mini_pdf_of(ic.pdf[hi]);
      st.tod[hi] = mini_tod_of(ic.tod, hi);
      st.years[hi] = years_of(dates, h, c, hi);
      st.roll[hi] = h.roll[hi];
    }
    st.alpha_pdf = mini_pdf_of(this->template at<AlphaP>().d.pdf);
  }
};
// 评估探针组的两种口径: 只出 EvalStat (Run) ⇄ 另出一个持有期的逐日 (NavP::only: Run 的逐日序列 / Agent view 因子模式)
using RunProbes = EvalProbes<>;
using DayProbes = EvalProbes<NavP>;

} // namespace alpha::factors
