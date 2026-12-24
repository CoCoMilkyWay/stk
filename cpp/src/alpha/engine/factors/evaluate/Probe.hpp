// 每根一组探针。趟级 init ⇄ finish 自持结果, 块级 open ⇄ close 借写 / 读视图。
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

// 同一份需求决定装载、预算与执行。整行交给 row, 逐格观察由宿主直写。
enum Output : unsigned {
  kNeedDay = 1 << 0,
  kNeedRows = 1 << 1,
  kNeedRic = 1 << 2,
  kNeedCells = 1 << 3,
  kNeedRx = 1 << 4,
  kNeedOrder = 1 << 5,
  kNeedMask = 1 << 6,
  kNeedX = 1 << 7,
  kNeedAlpha = 1 << 8,
  kNeedImpact = 1 << 9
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
  struct Lines {
    const float *data = nullptr;
    size_t rows = 0;
    std::span<const float> operator[](int hi) const {
      assert(data && hi >= 0);
      return {data + hi * rows, rows};
    }
  } ric;
};

// 森林与回放逐根借用, close 后即可覆盖。只留跨块归约和显式要求的产出。
struct RootWork {
  factor::stat::cpu::Workspace rank;
  factor::stat::RankOrder order;
  factor::stat::BlockBuffer<uint16_t> rx;
  factor::stat::BlockBuffer<float> ric;
  float *lines(int H, const Span &s) { return ric.write(static_cast<size_t>(H) * s.rows()); }
  double bytes() const { return static_cast<double>(order.bytes() + rx.bytes() + ric.bytes()); }
};

// 块级上下文 (open / close 共用; 趟级 = Job): 块 b (形 b.s / 评估期行 b.u0 · b.u_lo() / 末块 b.last / 门控 b.y.gate / 冲击平面 b.y.imp) + 块上的标签 L (同块各根共用) + 评估口径 m (逐根)
struct Ctx {
  base::exec::ForkJoin &ex;
  const Block &b;
  const factor::stat::Labels &L;
  RootWork &work;
  factor::stat::Mode m;
  rule::Hold hd(int hi) const { return m.at.on(L.hd.k[hi], b.s.g); }
  factor::stat::BookBlock books() const { return {b.s, L, m.at, b.y.imp, b.u0, b.remap}; }
  RootView view(const uint16_t *rx, const factor::stat::RankOrder *order, const float *ric) const {
    return {.rx = rx, .order = order, .ric = {ric, static_cast<size_t>(b.s.rows())}};
  }
};

// 探针组同时是 Stat 行核的 sink。写平面与逐行消费独立。
template <class... P>
struct Probes {
  std::tuple<P...> p;
  template <class Q>
  static constexpr bool has = (std::is_same_v<Q, P> || ...);
  static constexpr unsigned kNeed = (0u | ... | P::kNeed);
  static constexpr bool kCells = kNeed & kNeedCells;
  static constexpr bool kRows = kNeed & kNeedRows;
  static constexpr bool kStat = kNeed & (kNeedDay | kNeedRows | kNeedRic | kNeedCells);
  static constexpr bool kOrderOnly = (kNeed & ~(kNeedRic | kNeedImpact)) == kNeedOrder;
  static constexpr bool ranks(bool gpu) { return (kNeed & (kNeedRx | kNeedOrder)) || (!gpu && (kNeed & (kNeedRows | kNeedDay))); }
  static bool daily(const rule::Holds &hd, const factor::stat::Mode &m) { return kOrderOnly && hd.n == 1 && m.at.r[hd.k[0]] >= 0; }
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
    if constexpr (kNeed & kNeedRic)
      if (!out.ric)
        out.ric = c.work.lines(c.L.hd.n, c.b.s);
    assert(bool(out.day) == bool(kNeed & kNeedDay));
    assert(kCells ? (out.rows && out.held) || out.ric : bool(out.ric) == bool(kNeed & kNeedRic));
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

// kNeed = 块级出口; bytes = 趟级常驻。
struct ProbeBase {
  static constexpr unsigned kNeed = 0;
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

// 统计与流水同排 [持有期][建仓日]。块只写自己的日段, 全期与分年切同一条线。
template <class T>
struct DailyP : ProbeBase {
  int D = 0;
  std::vector<T> days;
  static constexpr Bytes bytes(int H) { return {.day = static_cast<double>(sizeof(T)) * H}; }
  void init(const Job &j) {
    D = j.days();
    days.assign(static_cast<size_t>(j.hd().n) * D, {});
  }
  std::span<const T> day(int hi) const { return std::span(days).subspan(static_cast<size_t>(hi) * D, D); }
  int offset(const Block &b) const {
    const int d = b.u_lo() / b.s.g.S;
    assert(d >= 0 && d + b.s.days() <= D);
    return d;
  }
  T *block(const Block &b) { return days.data() + offset(b); }
  const T *block(const Block &b) const { return days.data() + offset(b); }
};

// Run 各档留窗线供分年, Search 只留指定档。
struct HoldP : DailyP<factor::stat::Sum> {
  static constexpr unsigned kNeed = kNeedDay;
  bool orient = false; // 调用方给: 自动定向
  int trace = -1;
  int seg = 0;
  rule::Holds hs;
  rule::HoldRows at;
  factor::stat::Summary summary[rule::kHoldCount];
  std::vector<double> wins[rule::kHoldCount]; // [hd][评估期日] 收尾日的窗 mono (不计入 = NaN)
  void init(const Job &j) {
    DailyP::init(j);
    seg = j.seg(), hs = j.hd();
  }
  void open(const Ctx &c, factor::stat::StatOut &out) {
    assert(!out.day && c.L.hd == hs);
    at = c.m.at;
    out.day = block(c.b), out.pitch = D;
  }
  // 持有期 hi 落在因子层上的几何 (含调仓时刻)
  rule::Hold hd(int hi) const { return at.on(hs.k[hi], rule::geo_of(seg)); }
  void finish(const Job &) {
    for (int i = 0; i < hs.n; ++i)
      summary[i] = factor::stat::summarize(day(i), hd(i), orient, !orient || i == trace ? &wins[i] : nullptr);
  }
};

// alpha 分布 (只末块取统计行)
struct AlphaP : ProbeBase {
  static constexpr unsigned kNeed = kNeedAlpha | kNeedRx;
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
  static constexpr unsigned kNeed = kNeedOrder | kNeedMask;
  Cover cover;
  void init(const Job &) { cover = {}; }
  void close(const Ctx &c, const RootView &v) { cover_rows(c.ex, *v.order, v.x.m, c.b.y.gate, c.b.s, cover); }
};

struct TurnP : DailyP<TurnStat> {
  static constexpr unsigned kNeed = kNeedRx | kNeedImpact;
  void close(const Ctx &c, const RootView &v) {
    namespace st = factor::stat;
    const Measure elapsed{c.b.ms.turn};
    const int fields = rule::flow_fields(c.b.y.imp.p != nullptr);
    TurnStat *dst = block(c.b);
    c.books().targets(c.ex, st::FactorBooks{v.rx, v.order}, [&](const st::BookAt &at, size_t b, const st::BookRow &x) {
      auto &flow = dst[static_cast<size_t>(at.hi) * D + (at.t - c.b.s.t_lo) / c.b.s.g.S].lv[b % st::kLevels];
      const double scale = 1.0 / (at.span * st::kEnds);
      for (int f = 0; f < fields; ++f)
        flow[f] += x.flow[f] * scale;
    });
  }
  TurnStat turn(int hi, size_t d0, size_t d1) const {
    TurnStat o;
    for (const auto &x : day(hi).subspan(d0, d1 - d0))
      o.merge(x);
    return o;
  }
};

// 调仓缓冲: 因子按持有期收全格汇总 ⇄ 组合按条目收单本账线。
struct BufferP : ProbeBase {
  static constexpr unsigned kNeed = kNeedOrder | kNeedImpact;
};
struct BufGridP : BufferP {
  struct Sum {
    double ret = 0;
    int64_t held = 0;
    int rows = 0;
    rule::TurnFlow flow;
    void merge(const Sum &x) {
      ret += x.ret, held += x.held, rows += x.rows;
      flow.merge(x.flow);
    }
  };
  struct Grid {
    int bands = 0;
    std::vector<Sum> cells;
    void reset(int n, int parts = 1) {
      bands = n;
      cells.resize(static_cast<size_t>(parts) * factor::stat::kBufRowN * n);
    }
    Sum &at(int p, BufAt b) { return cells[(p * factor::stat::kBufRowN + b.r) * bands + b.n]; }
    const Sum &at(int r, int n) const { return cells[r * bands + (bands == 1 ? 0 : n)]; }
    void merge(const Grid &part) {
      assert(bands && bands == part.bands);
      for (size_t i = 0; i < part.cells.size(); i += cells.size())
        for (size_t j = 0; j < cells.size(); ++j)
          cells[j].merge(part.cells[i + j]);
    }
  };
  std::vector<factor::stat::BufBooks> books;
  std::vector<Grid> sum;
  void init(const Job &j) {
    books.assign(j.hd().n, {});
    sum.assign(books.size(), {});
  }
  void close(const Ctx &c, const RootView &v) {
    namespace st = factor::stat;
    const Measure elapsed{c.b.ms.buf};
    const auto block = c.books();
    Grid part[rule::kHoldCount];
    for (int hi = 0; hi < block.size; ++hi) {
      const auto &q = block.holds[hi];
      if (!books[hi].size) {
        books[hi] = st::BufBooks::grid(q.hd);
        sum[hi].reset(books[hi].rows[0].size);
      }
      const int parts = std::min(c.ex.threads(), st::kBufRowN * q.chains(block.s));
      part[hi].reset(sum[hi].bands, parts);
    }
    block.buffers(c.ex, *v.order, books, [&](const st::BookAt &at, BufAt b, const st::BufRow &x) {
      Sum &p = part[at.hi].at(at.part, b);
      p.ret += c.m.r == st::Ret::Abs ? x.ret : x.ret - x.inv * c.L.l[at.hi].mk[at.t];
      p.held += x.count;
      ++p.rows;
      p.flow.merge(x.flow);
    });
    for (int hi = 0; hi < block.size; ++hi)
      sum[hi].merge(part[hi]);
  }
  BufStat stat(int hi, const rule::Hold &hd) const {
    const Grid &g = sum[hi];
    const double span = hd.span();
    BufStat out;
    for (int r = 0; r < factor::stat::kBufRowN; ++r)
      for (int n = 0; n < factor::stat::kBufs; ++n) {
        const Sum &x = g.at(r, n);
        BufTotal &o = out.c[r][n];
        o.ret = x.ret / span;
        o.hold = x.rows ? static_cast<float>(static_cast<double>(x.held) / x.rows) : 0.f;
        for (int f = 0; f < rule::kFlowFields; ++f)
          o.flow[f] = x.flow[f] / span;
      }
    return out;
  }
};

// 逐行 rIC → 日内逐时刻。统计段按整日切, 首行即段首。
struct TodP : ProbeBase {
  static constexpr unsigned kNeed = kNeedRic;
  Tod tod;
  void init(const Job &j) { tod.reset(j.hd().n, j.seg()); }
  void collect(const Ctx &c, const RootView &v, std::span<math::distribution::Kll> pdf) {
    const Span &s = c.b.s;
    std::vector<float> ok;
    if (!pdf.empty())
      ok.reserve(s.rows());
    for (int hi = 0; hi < c.L.hd.n; ++hi) {
      const auto line = v.ric[hi];
      ok.clear();
      const rule::Hold hd = c.hd(hi);
      for (int t = hd.first(0); t < s.rows(); t += hd.stride()) {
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
  static constexpr unsigned kNeed = kNeedRows;
  int only = -1, sel = -1, u0 = 0;
  rule::Hold hd[rule::kHoldCount];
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
    for (int hi = 0; hi < c.L.hd.n; ++hi)
      hd[hi] = c.hd(hi);
  }
  void row(int hi, int t, const factor::stat::Row &r) {
    namespace st = factor::stat;
    if (!r.ok || (sel >= 0 && hi != sel))
      return;
    const st::Realize at(hd[hi], u0 + t);
    const int p = at.v / hd[hi].g.S;
    if (p >= out.P)
      return;
    const auto put = [&](int base, st::Ret to) {
      const auto add = [&](int i, double v) { out.at(base + i)[p] += static_cast<float>(v / at.span); };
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
