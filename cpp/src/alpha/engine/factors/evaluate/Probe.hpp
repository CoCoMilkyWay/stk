// Probe — 探针层 (一个根的一种输出; 双层严格对仗生命周期): Load 之上, Engine 之下 (与篮子作业 Ledger 互不依赖).
//   趟级: init(Job)  ⇄ finish(Job)           (收作业上下文; 一趟首块前一次定形/置初值, 末块后好根一次收尾; 常驻 bytes)
//   块级: open(Ctx, StatOut) ⇄ close(Ctx, RootView): 先给写视图, 再收读视图。逐行 / 逐格归约在两者之间。
//   产出一律自持: 调用方评前设参数字段, 评完 move 走产出 (无外部落点).
//   逐格 LandCellsP / 逐日 HoldP ⇄ TurnP / 逐批 BufGridP ⇄ BufBookP; 期线经 Realize 直落。
//   逐根 CoverP / AlphaP, 逐持有期 HoldP / TurnP / BufGridP / IcPdfP
//     → 评估探针组 EvalProbes<X...>::fill → EvalStat (作用域与子树 wall 由 Engine.hpp ForestPass::fill 补);
//   全期 summarize / 分年 stat_of 同用 Sum::finish 与 turn_ann (分年一律 by_year, 只在 years_of 汇成 YearStat).
#pragma once

#include "alpha/engine/factors/load/Job.hpp" // Block / Job / LedgerLines
#include "alpha/engine/factors/model/Result.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/stat/book/Book.hpp"
#include "lib/factor/stat/model/Mode.hpp"
#include "lib/factor/stat/reduce/Cpu.hpp" // Workspace
#include "lib/factor/stat/reduce/Fold.hpp"
#include "lib/factor/stat/score/Summary.hpp" // Summary / summarize
#include "lib/math/distribution/Kll.hpp"
#include "lib/math/distribution/PdfSnap.hpp" // AggPdf

#include <cassert>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>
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
  kNeedOrder = 64,
  kNeedDay = 128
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
  const factor::stat::RankOrder *order = nullptr;
  const float *ric = nullptr; // [hd][统计行]
  std::span<const float> line(int hi, const Span &s) const {
    assert(ric);
    const size_t n = s.rows();
    return {ric + hi * n, n};
  }
};

// 森林与回放逐根借用, close 后即可覆盖。只留跨块归约和显式要求的产出。
struct RootWork {
  factor::stat::cpu::Workspace rank;
  factor::stat::RankOrder order;
  std::unique_ptr<uint16_t[]> rx;
  size_t capacity = 0;
  std::vector<float> ric;

  uint16_t *ranks(size_t n) {
    if (capacity < n) {
      rx.reset();
      rx = std::make_unique_for_overwrite<uint16_t[]>(n);
      capacity = n;
    }
    return rx.get();
  }
  float *lines(int H, const Span &s) {
    if (const size_t n = static_cast<size_t>(H) * s.rows(); ric.size() < n)
      ric.resize(n);
    return ric.data();
  }
  double bytes() const { return static_cast<double>(order.bytes() + capacity * sizeof(uint16_t) + ric.capacity() * sizeof(float)); }
};

// 块级上下文 (open / close 共用; 趟级 = Job): 块 b (形 b.s / 评估期行 b.u0 · b.u_lo() / 末块 b.last / 门控 b.y.gate / 冲击平面 b.y.imp) + 块上的标签 L (同块各根共用) + 评估口径 m (逐根)
struct Ctx {
  base::exec::ForkJoin &ex;
  const Block &b;
  const factor::stat::Labels &L;
  RootWork &work;
  factor::stat::Mode m;
  rule::Hold hd(int hi) const { return m.at.on(L.hd.k[hi], b.s.g); }
  factor::stat::BookBlock book(int hi) const { return {b.s, hd(hi), L.l[hi], L.eo, b.y.imp, b.u0}; }
};

// 探针组同时是 Stat 行核的 sink。写平面与逐行消费独立。
template <class... P>
struct Probes {
  std::tuple<P...> p;
  template <class Q>
  static constexpr bool has = (std::is_same_v<Q, P> || ...);
  static constexpr uint8_t need(bool last) { return (uint8_t{0} | ... | P::need(last)); }
  static constexpr bool imp = (false || ... || P::imp);       // 有探针要冲击平面
  static constexpr bool kCells = (false || ... || P::kCells); // 观察根可取真持有格 (仅宿主)
  static constexpr bool kRows = (need(true) & kNeedRows) != 0;
  static constexpr bool kStat = kCells || (need(true) & (kNeedDay | kNeedRows | kNeedRic)) != 0;
  static constexpr bool kOrderOnly = (need(true) & ~kNeedRic) == kNeedOrder;
  template <class Q>
  Q &at() { return std::get<Q>(p); }
  template <class Q>
  const Q &at() const { return std::get<Q>(p); }
  Bytes bytes(int H) const {
    return std::apply([&](const P &...q) { return (Bytes{} + ... + q.bytes(H)); }, p);
  }
  void init(const Job &j) {
    std::apply([&](P &...q) { (q.init(j), ...); }, p);
  }
  factor::stat::StatOut open(const Ctx &c) {
    factor::stat::StatOut out;
    std::apply([&](P &...q) { (q.open(c, out), ...); }, p);
    if constexpr ((need(true) & kNeedRic) != 0)
      if (!out.ric)
        out.ric = c.work.lines(c.L.hd.n, c.b.s);
    assert(bool(out.day) == bool(need(true) & kNeedDay));
    assert(kCells ? (out.rows && out.held) || out.ric : bool(out.ric) == bool(need(true) & kNeedRic));
    return out;
  }
  void row(int hi, int t, const factor::stat::Row &r) {
    std::apply([&](P &...q) { (q.row(hi, t, r), ...); }, p);
  }
  void close(const Ctx &c, const RootView &v) {
    std::apply([&](P &...q) { (q.close(c, v), ...); }, p);
  }
  void finish(const Job &j) {
    std::apply([&](P &...q) { (q.finish(j), ...); }, p);
  }
};

// need(last) = 块级出口 (末块另取分布); bytes = 趟级常驻。
struct ProbeBase {
  static constexpr uint8_t need(bool) { return 0; }
  static constexpr bool imp = false;
  static constexpr bool kCells = false;
  static constexpr Bytes bytes(int) { return {}; }
  void init(const Job &) {}
  void open(const Ctx &, factor::stat::StatOut &) {}
  void row(int, int, const factor::stat::Row &) {}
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
  static constexpr uint8_t need(bool) { return kNeedDay; }
  bool orient = false; // 调用方给: 自动定向
  int trace = -1;
  int seg = 0, D = 0;
  rule::Holds hs;                      // 作业的持有期
  rule::HoldRows at;                   // 根的调仓时刻 (块上 Ctx::m.at)
  std::vector<factor::stat::Sum> days; // [hd][评估期日]
  factor::stat::Summary summary[rule::kHoldCount];
  std::vector<double> wins[rule::kHoldCount]; // [hd][评估期日] 收尾日的窗 mono (不计入 = NaN)
  static constexpr Bytes bytes(int H) { return {.day = static_cast<double>(sizeof(factor::stat::Sum)) * H}; }
  void init(const Job &j) {
    seg = j.seg(), hs = j.hd(), D = j.days();
    days.resize(static_cast<size_t>(hs.n) * D);
  }
  void open(const Ctx &c, factor::stat::StatOut &out) {
    at = c.m.at;
    const int d0 = c.b.u_lo() / seg;
    assert(!out.day && d0 >= 0 && d0 + c.b.s.days() <= D && c.L.hd == hs);
    out.day = days.data() + d0, out.pitch = D;
  }
  std::span<const factor::stat::Sum> day(int hi) const { return std::span(days).subspan(static_cast<size_t>(hi) * D, D); }
  // 持有期 hi 落在因子层上的几何 (含调仓时刻)
  rule::Hold hd(int hi) const { return at.on(hs.k[hi], rule::geo_of(seg)); }
  void finish(const Job &) {
    for (int i = 0; i < hs.n; ++i)
      summary[i] = factor::stat::summarize(day(i), hd(i), orient, !orient || i == trace ? &wins[i] : nullptr);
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
    alpha_dist(c.ex, v.alpha.v + o, v.alpha.m + o, v.rx + o, s.rows(), s.A, c.m.d, d);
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

// 覆盖率与缓冲共用秩序。样本外只看缓冲, 不读因子掩码。
struct CoverP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedOrder | kNeedMask; }
  Cover cover;
  void init(const Job &) { cover = {}; }
  void close(const Ctx &c, const RootView &v) { cover_rows(c.ex, *v.order, v.x.m, c.b.y.gate, c.b.s, cover); }
};

struct TurnP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRx; }
  static constexpr bool imp = true;
  std::vector<TurnStat> day[rule::kHoldCount];
  static constexpr Bytes bytes(int H) { return {.day = static_cast<double>(sizeof(TurnStat)) * H}; }
  void init(const Job &j) {
    for (int hi = 0; hi < j.hd().n; ++hi)
      day[hi].assign(static_cast<size_t>(j.days()), {});
  }
  void close(const Ctx &c, const RootView &v) {
    namespace st = factor::stat;
    const Measure elapsed{c.b.ms.turn};
    st::BookBlock blocks[rule::kHoldCount];
    double scale[rule::kHoldCount];
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      blocks[hi] = c.book(hi);
      scale[hi] = 1.0 / (blocks[hi].hd.span() * st::kEnds);
    }
    st::target_rows(c.ex, std::span(blocks).first(c.L.hd.n), st::FactorBooks{v.rx}, [&](st::BookAt at, std::span<const st::BookRow> rows) {
      TurnStat &d = day[at.hi][blocks[at.hi].hd.stat_day(at.u)];
      for (int b = 0; b < st::kFactorBooks; ++b)
        for (int f = 0; f < rule::flow_fields(c.b.y.imp.p != nullptr); ++f)
          d.lv[b % st::kLevels][f] += rows[b].flow[f] * scale[at.hi];
    });
  }
  TurnStat turn(int hi, size_t d0, size_t d1) const {
    TurnStat o;
    for (size_t d = d0; d < d1; ++d)
      o.merge(day[hi][d]);
    return o;
  }
};

// 调仓缓冲: 因子按持有期收全格汇总 ⇄ 组合按条目收单本账线。
struct BufferP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedOrder; }
  static constexpr bool imp = true;
  template <class Sink>
  static void run(const Ctx &c, const RootView &v, std::span<factor::stat::BufBooks> books, Sink &&sink) {
    namespace st = factor::stat;
    const Measure elapsed{c.b.ms.buf};
    assert(books.size() == static_cast<size_t>(c.L.hd.n) && v.order);
    st::BookBlock blocks[rule::kHoldCount];
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      blocks[hi] = c.book(hi);
      if (!c.b.remap.empty())
        books[hi].remap(c.b.remap, c.b.s.A);
    }
    st::buffer_rows(c.ex, std::span(blocks).first(books.size()), *v.order, books, sink);
    if (c.b.last)
      for (auto &b : books)
        b.held.clear();
  }
};
struct BufGridP : BufferP {
  struct Sum {
    double ret = 0, held = 0;
    rule::TurnFlow flow;
  };
  struct Grid {
    Sum c[factor::stat::kBufRowN][factor::stat::kBufs];
    int rows = 0;
  };
  std::vector<factor::stat::BufBooks> books;
  std::vector<Grid> sum;
  void init(const Job &j) {
    books.assign(j.hd().n, {});
    sum.assign(books.size(), {});
  }
  void close(const Ctx &c, const RootView &v) {
    namespace st = factor::stat;
    const int H = c.L.hd.n, parts = c.ex.threads();
    for (int hi = 0; hi < H; ++hi)
      if (!books[hi].size)
        books[hi] = st::BufBooks::grid(c.book(hi).linked() ? st::kBufs : 1);
    std::vector<Grid> part(static_cast<size_t>(H) * parts);
    run(c, v, books, [&](st::BookAt at, BufAt b, const st::BufRow &x) {
      Grid &g = part[at.hi * parts + at.part];
      Sum &p = g.c[b.r][b.n];
      g.rows += b.r == 0 && b.n == 0;
      p.ret += c.m.r == st::Ret::Abs ? x.ret : x.ret - x.inv * c.L.l[at.hi].mk[at.u - c.b.u0];
      p.held += x.count;
      p.flow.merge(x.flow);
    });
    for (int hi = 0; hi < H; ++hi) {
      Grid &g = sum[hi];
      for (const Grid &p : std::span(part).subspan(hi * parts, parts)) {
        g.rows += p.rows;
        for (int r = 0; r < st::kBufRowN; ++r)
          for (int n = 0; n < books[hi].rows[r].size; ++n) {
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
        const Sum &x = g.c[r][books[hi].rows[r].size == 1 ? 0 : n];
        BufTotal &o = out.c[r][n];
        o.ret = x.ret / span;
        o.hold = g.rows ? static_cast<float>(x.held / g.rows) : 0.f;
        for (int f = 0; f < rule::kFlowFields; ++f)
          o.flow[f] = x.flow[f] / span;
      }
    return out;
  }
};

// 逐行 rIC → 日内逐时刻。统计段按整日切, 首行即段首。
struct TodP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRic; }
  Tod tod;
  void init(const Job &j) { tod.reset(j.hd().n, j.seg()); }
  void collect(const Ctx &c, const RootView &v, std::span<math::distribution::Kll> pdf) {
    const Span &s = c.b.s;
    std::vector<float> ok;
    if (!pdf.empty())
      ok.reserve(s.rows());
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      const auto line = v.line(hi, s);
      ok.clear();
      const int row = c.hd(hi).row;
      for (int t = std::max(0, row); t < s.rows(); t += row < 0 ? 1 : s.g.S) {
        tod.add(hi, t, line[t]);
        if (!pdf.empty() && !std::isnan(line[t]))
          ok.push_back(line[t]);
      }
      if (!pdf.empty())
        pdf[hi].add(ok);
    }
  }
  void close(const Ctx &c, const RootView &v) { collect(c, v, {}); }
};

// Run 另收分布。
struct IcPdfP : TodP {
  std::vector<math::distribution::Kll> kll;
  math::distribution::AggPdf pdf[rule::kHoldCount];
  void init(const Job &j) {
    TodP::init(j);
    kll.clear();
    kll.reserve(static_cast<size_t>(j.hd().n));
    for (int i = 0; i < j.hd().n; ++i)
      kll.emplace_back(math::distribution::kAggKllCap, math::distribution::kAggKllResolution);
  }
  void close(const Ctx &c, const RootView &v) { collect(c, v, kll); }
  void finish(const Job &j) {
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
  void open(const Ctx &c, factor::stat::StatOut &) {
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

// 每档只装配一次。判优取统计与流水, 观察加覆盖和缓冲, 正式评估再加分布。
template <class... X>
struct EvalProbes : Probes<HoldP, TurnP, X...> {
  using Set = Probes<HoldP, TurnP, X...>;
  void fill(const Job &j, EvalStat &st, const Tod *all_rows) const {
    const HoldP &h = this->template at<HoldP>();
    const TurnP &c = this->template at<TurnP>();
    const auto dates = j.dm.stat_dates();
    st = EvalStat{};
    st.trial = !Set::template has<BufGridP>;
    if constexpr (Set::template has<CoverP>) {
      const Cover &cv = this->template at<CoverP>().cover;
      assert(cv.all > 0 && "截面池全空: 区间内无在池格");
      st.valid_pct = static_cast<float>(100.0 * static_cast<double>(cv.on) / static_cast<double>(cv.all));
      st.rank_pct = cv.rows > 0 ? static_cast<float>(100.0 * cv.sum / static_cast<double>(cv.rows)) : 0.f;
    }
    if constexpr (Set::template has<AlphaP>)
      st.alpha_pdf = mini_pdf_of(this->template at<AlphaP>().d.pdf);
    st.by_hold.reserve(h.hs.n);
    for (int hi = 0; hi < h.hs.n; ++hi) {
      const auto &s = h.summary[hi];
      HoldEval x{s.hold, c.turn(hi, 0, dates.size()), {}, {}, {}, years_of(dates, h, c, hi), s.roll};
      if constexpr (Set::template has<BufGridP>)
        x.buf = this->template at<BufGridP>().stat(hi, h.hd(hi));
      if constexpr (Set::template has<IcPdfP>) {
        const auto &ic = this->template at<IcPdfP>();
        x.ic_pdf = mini_pdf_of(ic.pdf[hi]);
        x.tod = mini_tod_of(all_rows ? *all_rows : ic.tod, hi);
      }
      st.by_hold.push_back(std::move(x));
    }
  }
};
using TrialProbes = EvalProbes<>;
using DayProbes = EvalProbes<NavP>;
template <class... X>
using BookProbes = EvalProbes<BufGridP, CoverP, X...>;
template <class... X>
using RunProbes = BookProbes<AlphaP, IcPdfP, X...>;

} // namespace alpha::factors
