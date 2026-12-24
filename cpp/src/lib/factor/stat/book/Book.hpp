// BookBlock → sink(批次, 本号, 账目)。宿主专用, precise-math。
//   target_rows 按日切目标权 (两端 / 篮子 / 个股 / 选池) → BookAt × 本号 × BookRow
//   buffer_rows 按链切实持权 (缓冲 / 组合)              → BookAt × BufAt × BufRow
//   两侧共用交接链、净差成交、漂移平仓。收益记平仓行, 流水记建仓行, 费率在 Fee::parts 现乘。
#pragma once

#include "lib/factor/stat/model/Buffer.hpp"
#include "lib/factor/stat/model/Lines.hpp"
#include "lib/factor/stat/rank/Pos.hpp"
#include "lib/factor/stat/rank/Rank.hpp"
#include "lib/factor/stat/rank/Row.hpp"
#include "lib/rule/Fee.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <limits>
#include <span>
#include <utility>
#include <vector>

namespace factor::stat {

// 交接按净差成交; 整批平仓按漂移权卖出。撮合价点只记量, E 价点另记卖不出与冲击。
struct Price {
  const uint8_t *eo = nullptr;
  Impact imp;
  void trade(rule::TurnFlow &f, uint32_t a, rule::Side side, double v) const {
    f[rule::flow_volume(side)] += v;
    if (!eo)
      return;
    const bool stuck = side == rule::kSell && !(eo[a] & kEoSell);
    if (stuck)
      f[rule::kFlowStuck] += v;
    if (imp.p)
      for (int k = 0; k < rule::kAmtCount; ++k)
        f[flow_imp(static_cast<rule::AmountId>(k), side)] += v * (stuck ? static_cast<double>(imp.top) : imp.of(k, side, a));
  }
};
inline double drift(double w, double r, double value) { return w * (1.0 + r) / value; }
struct Trades {
  Price entry, exit;
  bool settle;
  void rebalance(rule::TurnFlow &f, uint32_t a, double delta) const {
    if (delta > 0.0 && (entry.eo[a] & kEoBuy))
      entry.trade(f, a, rule::kBuy, delta);
    else if (delta < 0.0)
      entry.trade(f, a, rule::kSell, -delta);
  }
  void close(rule::TurnFlow &f, uint32_t a, double w, double r, double value) const { exit.trade(f, a, rule::kSell, drift(w, r, value)); }
};

struct BookAt : Realize {
  int hi, part, t;
};

struct BookHold {
  rule::Hold hd;
  Label lb;
  bool cross() const { return hold_kind(hd.id) == rule::HoldKind::Same; }
  int stride() const { return hd.row < 0 ? 1 : hd.g.S; }
  bool linked() const { return hold_offset(hd.id) && hd.h >= stride(); }
  int lanes() const { return linked() ? hd.lap() : 1; }
  int first(int day) const { return day + std::max(0, hd.row); }
  int chains(const Span &s) const { return lanes() * (cross() ? 1 : s.days()); }
};

struct BookBlock {
  Span s;
  const uint8_t *eo;
  Impact imp;
  int u0, size;
  BookHold holds[rule::kHoldCount];
  std::span<const uint32_t> remap;

  BookBlock(Span shape, rule::Hold hd, Label lb, const uint8_t *entry, int offset = 0, std::span<const uint32_t> axis = {})
      : s(shape), eo(entry), u0(offset), size(1), holds{{hd, lb}}, remap(axis) {}
  BookBlock(Span shape, const Labels &L, const rule::HoldRows &rows, Impact impact = {}, int offset = 0, std::span<const uint32_t> axis = {})
      : s(shape), eo(L.eo), imp(impact), u0(offset), size(L.hd.n), remap(axis) {
    assert(size > 0 && size <= rule::kHoldCount);
    for (int i = 0; i < size; ++i)
      holds[i] = {rows.on(L.hd.k[i], s.g), L.l[i]};
  }
  Chain chain(int hi, int t) const { return {s, holds[hi].hd, holds[hi].lb, eo, t}; }
  BookAt at(int hi, int part, int t) const { return {{holds[hi].hd, u0 + t}, hi, part, t}; }
  Price price(int t) const {
    assert(t >= 0 && t < s.T && "价点须在块内");
    const size_t i = static_cast<size_t>(t) * s.A;
    return {eo + i, imp.at(i)};
  }
  Trades trades(int hi, int t) const {
    const rule::Hold &hd = holds[hi].hd;
    const bool settle = !hd.nets(t + hd.h);
    return {price(t), settle && hd.exit_e(t) ? price(hd.exit(t)) : Price{}, settle};
  }
  // 分片号只由几何决定, 不随线程抢单顺序变化。
  template <class Exec, class Jobs, class Run>
  void parts(Exec &ex, Jobs jobs, Run run) const {
    const int n = ex.threads();
    ex.tasks(size * n, [&](int i, int) {
      const int hi = i % size, part = i / size;
      const int total = jobs(hi), width = (total + n - 1) / n, first = part * width;
      if (first < total)
        run(hi, part, first, std::min(first + width, total));
    });
  }
};

// 一批目标按 (资产, 本号) 排列, 同一份格位既能记本批收益, 又能交给下一批漂移。
struct Slot {
  uint32_t a, b;
  float w, ret, mark;
  uint64_t key() const { return static_cast<uint64_t>(a) << 32 | b; }
};
struct Slots {
  struct Total {
    double raw = 0, den = 0, value = 1;
  };
  std::vector<Slot> cells;
  std::vector<Total> sum;
  double weight(const Slot &x) const { return x.w / sum[x.b].den; }
  void drift_values() {
    for (const Slot &x : cells)
      sum[x.b].value += weight(x) * x.mark;
  }
};

struct Targets {
  const Chain &c;
  Slots &out;

  template <class In>
  Pos pos(uint32_t a, const In &in) const { return c.cell(a, in, cpu::H2F{}); }
  void limit(size_t b, double cap) const { out.sum[b].den = cap; }
  void add(uint32_t a, size_t b, float w, const Pos &p) const {
    for (int l = 0; l <= p.held; ++l, ++b) {
      assert(b < out.sum.size() && w > 0.f);
      const Slot x{a, static_cast<uint32_t>(b), w, p.ret(l), p.y.mark};
      assert(out.cells.empty() || out.cells.back().key() < x.key());
      out.cells.push_back(x);
      out.sum[b].raw += w;
    }
  }
};

inline void turn_row(const Trades &tr, const Slots &cur, const Slots &pre, BookRow *out) {
  auto i = cur.cells.begin(), j = pre.cells.begin();
  while (i != cur.cells.end() || j != pre.cells.end()) {
    const uint64_t k = i == cur.cells.end() ? UINT64_MAX : i->key();
    const uint64_t p = j == pre.cells.end() ? UINT64_MAX : j->key();
    const Slot &s = k <= p ? *i : *j;
    const double x = k <= p ? cur.weight(*i) : 0.0;
    const double y = p <= k ? drift(pre.weight(*j), j->mark, pre.sum[s.b].value) : 0.0;
    tr.rebalance(out[s.b].flow, s.a, x - y);
    if (k <= p) {
      out[s.b].ret += x * s.ret;
      if (tr.settle)
        tr.close(out[s.b].flow, s.a, x, s.ret, cur.sum[s.b].value);
    }
    i += k <= p;
    j += p <= k;
  }
}

// 账集 size() 给本数, each(row) 按 (资产, 本号) 升序给目标。交接两侧共用当行满仓线。
// 同刻型逐链走, 只补链首前批。分钟型保留各链末批, 按建仓行序出账。
template <class Exec, class Books, class Sink>
inline void target_rows(Exec &ex, const BookBlock &block, const Books &books, Sink &&sink) {
  const size_t B = books.size();
  assert(B > 0 && B <= INT32_MAX);
  const Span &s = block.s;
  const auto select = [&](const Chain &c, Slots &out) {
    out.cells.clear();
    out.sum.assign(B, {});
    books.each(Targets{c, out});
  };
  block.parts(ex, [&](int) { return s.days(); }, [&](int hi, int part, int d0, int d1) {
    const BookHold &q = block.holds[hi];
    Slots cur;
    std::vector<Slots> prior(q.cross() ? 1 : q.lanes());
    std::vector<BookRow> out(B);
    const int begin = q.first(s.t_lo + d0 * s.g.S), end = s.t_lo + d1 * s.g.S;
    const auto emit = [&](int t, Slots &pre) {
      const Chain c = block.chain(hi, t);
      const Trades tr = block.trades(hi, t);
      const bool net = c.nets(t);
      if (!net)
        pre.cells.clear();
      else if (t - q.hd.h < begin)
        select(block.chain(hi, t - q.hd.h), pre);
      select(c, cur);
      for (size_t b = 0; b < B; ++b) {
        const double cap = cur.sum[b].den;
        cur.sum[b].den = book_den(cur.sum[b].raw, cap);
        if (net)
          pre.sum[b].den = book_den(pre.sum[b].raw, cap);
      }
      if (net)
        pre.drift_values();
      if (tr.settle)
        cur.drift_values();
      turn_row(tr, cur, pre, out.data());
      const BookAt at = block.at(hi, part, t);
      for (size_t b = 0; b < B; ++b) {
        sink(at, b, out[b]);
        out[b] = {};
      }
      std::swap(cur, pre);
    };
    if (q.cross()) {
      for (int first = begin; first < std::min(end, begin + q.hd.h); first += q.stride())
        for (int t = first; t < end; t += q.hd.h)
          emit(t, prior.front());
    } else {
      for (int t = begin; t < end; t += q.stride())
        if (q.hd.opens(t))
          emit(t, prior[t % prior.size()]);
    }
  });
}

// ---- 常用账集 ----
// 因子两端 × 层级 (本号 b = e · kLevels + l): rx = 块首的已定向 r16, 层级满仓 = cap · level_frac(l)
inline constexpr int kFactorBooks = kEnds * kLevels;
struct FactorBooks {
  const uint16_t *rx = nullptr;
  size_t size() const { return static_cast<size_t>(kFactorBooks); }
  void each(const Targets &row) const {
    const double cap = row.c.lb.cap[row.c.t];
    for (int b = 0; b < kFactorBooks; ++b)
      row.limit(b, cap * level_frac(b % kLevels));
    const uint16_t *x = rx + static_cast<size_t>(row.c.t) * row.c.A;
    for (int a = 0; a < row.c.A; ++a) {
      if (x[a] == kRankNone)
        continue;
      const int g = group_of(x[a]), e = group_end(g);
      if (e >= 0)
        row.add(a, e * kLevels, 1.f, row.pos(a, InRank{x + a, g}));
    }
  }
};

// 价点封板 (涨跌停都不交易: 两侧都不成交)
HOST_DEV inline constexpr bool frozen(uint8_t eo) { return !(eo & kEoBuy) || !(eo & kEoSell); }

// 同一持仓率的请求压成一行。第 j 位对应 n[j], 单本 (含实盘) 恒用最低位。
struct BufBands {
  int r = 0, size = 0, n[kBufs] = {};
  BufAt at(int j) const { return {r, n[j]}; }
  unsigned mask() const { return (1u << size) - 1; }
};

// 按资产查各档成员位; 反向只枚举有持仓的资产, 保持资产升序。
struct BufMembers {
  std::vector<uint8_t> in;
  std::vector<uint64_t> active;
  int count[kBufs] = {};

  void reset(size_t A) {
    in.assign(A, 0);
    active.assign((A + 63) / 64, 0);
    std::fill_n(count, kBufs, 0);
  }
  void mark(uint32_t a, unsigned mask) {
    in[a] |= static_cast<uint8_t>(mask);
    active[a / 64] |= uint64_t{1} << (a % 64);
  }
  template <class Fn>
  void each(Fn &&fn, const BufMembers *other = nullptr) const {
    assert(!other || other->in.size() == in.size());
    for (size_t i = 0; i < active.size(); ++i)
      for (uint64_t bits = active[i] | (other ? other->active[i] : 0); bits; bits &= bits - 1)
        fn(static_cast<uint32_t>(64 * i + std::countr_zero(bits)));
  }
};

// 回测 ⇄ 实盘同一行核。封板只查旧成员, 留仓与补仓只读过线的秩前缀。
template <class Eligible>
inline void buf_row(Ranked rank, const uint8_t *eo, const BufMembers *prev, BufMembers &row, int K, const BufBands &bands, Eligible &&eligible) {
  const auto [x, ids] = rank;
  row.reset(x.size());
  const int enter = bands.at(0).enter();
  unsigned open = bands.mask();
  if (!prev) {
    int n = 0;
    for (const uint32_t a : ids) {
      if (!K || x[a] < enter)
        break;
      if ((eo[a] & kEoBuy) && eligible(a))
        row.mark(a, open), --K, ++n;
    }
    std::fill_n(row.count, bands.size, n);
    return;
  }
  assert(prev->in.size() == x.size());
  int keep[kBufs];
  int floor = enter;
  for (int j = 0; j < bands.size; ++j) {
    keep[j] = bands.at(j).keep();
    floor = std::min(floor, keep[j]);
  }
  const auto take = [&](uint32_t a, unsigned mask) {
    row.mark(a, mask);
    for (; mask; mask &= mask - 1) {
      const int j = std::countr_zero(mask);
      if (++row.count[j] >= K)
        open &= ~(1u << j);
    }
  };
  prev->each([&](uint32_t a) {
    if (frozen(eo[a]) && x[a] != kRankNone && eligible(a))
      take(a, prev->in[a]);
  });
  if (!K)
    return;
  for (const uint32_t a : ids) {
    if (!open || x[a] < floor)
      break;
    unsigned m = open & prev->in[a] & ~row.in[a];
    if (!m || !eligible(a))
      continue;
    if (x[a] < enter) {
      for (unsigned bits = m; bits; bits &= bits - 1) {
        const int j = std::countr_zero(bits);
        if (x[a] < keep[j])
          m &= ~(1u << j);
      }
    }
    if (m)
      take(a, m);
  }
  for (const uint32_t a : ids) {
    if (!open || x[a] < enter)
      break;
    const unsigned m = open & ~row.in[a];
    if (m && (eo[a] & kEoBuy) && eligible(a))
      take(a, m);
  }
}

// 一条链只带末批成员与各档漂移到交接点的实持权。首块预热成员, 资金从统计首批起算。
struct BufHeld {
  BufMembers members;
  std::vector<double> w[kBufs]; // 按各档成员升序密排。未分到资金用 NaN 占位, 区别于漂移后归零。
};

struct BufBooks {
  BufBands rows[kBufRowN];
  int size = 0;
  std::vector<BufHeld> held;
  void add(BufAt b) {
    assert(b.valid() && held.empty());
    int i = 0;
    while (i < size && rows[i].r != b.r)
      ++i;
    if (i == size)
      rows[size++].r = b.r;
    BufBands &v = rows[i];
    for (int j = 0; j < v.size; ++j)
      if (v.n[j] == b.n)
        return;
    v.n[v.size++] = b.n;
  }
  static BufBooks grid(const BookHold &q) {
    BufBooks b;
    b.size = kBufRowN;
    for (int r = 0; r < b.size; ++r) {
      BufBands &row = b.rows[r];
      row.r = r;
      row.size = q.linked() ? kBufs : 1;
      for (int n = 0; n < row.size; ++n)
        row.n[n] = n;
    }
    return b;
  }
};

struct BufRow : BookRow {
  double inv = 0.0;
  int count = 0;
};

struct BufWork {
  struct Member {
    uint32_t a;
    Payoff y;
    uint8_t before, now, after;
  };
  struct Order {
    const Member *m;
    double before, w, buy;
  };
  BufMembers cur, next;
  std::vector<Member> mem;
  std::vector<Order> orders;
  std::vector<std::pair<uint32_t, double>> exits;

  // 压缩轴保持资产顺序, 只需换成员位, 各档密排的权不动。
  void remap(BufMembers &old, std::span<const uint32_t> to, size_t A) {
    assert(old.in.size() == to.size());
    cur.reset(A);
    [[maybe_unused]] uint32_t last = 0;
    old.each([&](uint32_t a) {
      assert(to[a] < A && to[a] >= last);
      last = to[a] + 1;
      cur.mark(to[a], old.in[a]);
    });
    std::copy_n(old.count, kBufs, cur.count);
    std::swap(old, cur);
  }

  static void select(const Chain &c, const RankOrder &order, const BufBands &bands, const BufMembers *prev, BufMembers &out) {
    const int K = static_cast<int>(std::lround(bands.at(0).cap(c.lb.cap[c.t])));
    buf_row(order.at(c.t), c.eo, prev, out, K, bands, [&](uint32_t a) { return c.back(a) >= 0; });
  }

  // 新旧并集只走一次, 各档共享标签。旧位决定读权, 本位决定下单, 后位决定续持。
  void members(const Chain &c, const BufMembers *prev) {
    mem.clear();
    cur.each([&](uint32_t a) {
      const uint8_t before = prev ? prev->in[a] : 0, after = c.ahead ? next.in[a] : 0;
      const Payoff y = cur.in[a] ? payoff(c.lb, a, c.next(a), cpu::H2F{}) : Payoff{};
      mem.push_back({a, y, before, cur.in[a], after});
    },
             prev);
  }

  // 无交接时只会选中可买的新仓。与 book 同序累加买入需求, 不构造漂移权和调仓单。
  BufRow fresh(const Trades &tr, double cap) const {
    assert(tr.settle);
    BufRow out;
    out.count = static_cast<int>(mem.size());
    if (mem.empty())
      return out;
    const double target = 1.0 / book_den(out.count, cap);
    double ask = 0.0;
    for (int i = 0; i < out.count; ++i)
      ask += target;
    const double w = target * std::min(1.0, 1.0 / ask);
    for (const Member &m : mem) {
      tr.rebalance(out.flow, m.a, w);
      out.ret += w * m.y.close;
      out.inv += w;
    }
    for (const Member &m : mem)
      tr.close(out.flow, m.a, w, m.y.close, 1.0 + out.ret);
    return out;
  }

  // 超配减回目标, 封板或带内不动; 欠配补仓与新建仓共用卖后现金。
  BufRow book(const Trades &tr, std::vector<double> &weights, int j, double cap, bool ahead) {
    const uint8_t bit = static_cast<uint8_t>(1u << j);
    const uint8_t *eo = tr.entry.eo;
    BufRow out;
    out.count = cur.count[j];
    const double target = out.count ? 1.0 / book_den(out.count, cap) : 0.0;
    double kept = 0.0, ask = 0.0;
    orders.clear();
    exits.clear();
    size_t i = 0;
    for (const Member &m : mem) {
      const uint32_t a = m.a;
      assert(!(m.before & bit) || i < weights.size());
      const double prior = m.before & bit ? weights[i++] : std::numeric_limits<double>::quiet_NaN();
      const bool owned = !std::isnan(prior);
      if (!(m.now & bit)) {
        if (owned)
          exits.emplace_back(a, prior);
        continue;
      }
      const double w = owned ? prior : 0.0;
      const double gap = owned && frozen(eo[a]) ? 0.0 : target - w;
      const double base = gap < -rule::kRebalBand ? target : w;
      const double buy = !owned || gap > rule::kRebalBand ? gap : 0.0;
      kept += base;
      ask += buy;
      orders.push_back({&m, w, base, (eo[a] & kEoBuy) ? buy : 0.0});
    }
    assert(i == weights.size() && static_cast<int>(orders.size()) == out.count);
    const double scale = ask > 0.0 ? std::min(1.0, std::max(0.0, 1.0 - kept) / ask) : 0.0;
    double value = 1.0;
    for (Order &o : orders) {
      const Member &m = *o.m;
      o.w += o.buy * scale;
      tr.rebalance(out.flow, m.a, o.w - o.before);
      out.ret += o.w * m.y.ret(m.after & bit);
      out.inv += o.w;
      value += o.w * m.y.mark;
    }
    for (const auto &[a, w] : exits)
      tr.rebalance(out.flow, a, -w);
    weights.clear();
    if (tr.settle) {
      for (const Order &o : orders)
        tr.close(out.flow, o.m->a, o.w, o.m->y.close, 1.0 + out.ret);
    } else if (ahead) {
      for (const Order &o : orders)
        weights.push_back(o.w > 0.0 ? drift(o.w, o.m->y.mark, value) : std::numeric_limits<double>::quiet_NaN());
    }
    return out;
  }
};

// 同刻型按评估期行 mod h 切链; 分钟型在日界断链; 不交接的各档共用一本。
template <class Exec, class Sink>
inline void buffer_rows(Exec &ex, const BookBlock &block, const RankOrder &order, std::span<BufBooks> state, Sink &&sink) {
  assert(state.size() == static_cast<size_t>(block.size));
  const Span &s = block.s;
  int starts[rule::kHoldCount];
  const auto jobs = [&](int hi) { return state[hi].size * block.holds[hi].chains(s); };
  for (int hi = 0; hi < block.size; ++hi) {
    const BookHold &q = block.holds[hi];
    BufBooks &books = state[hi];
    assert(jobs(hi) > 0);
    starts[hi] = q.cross() && books.held.empty() ? 0 : s.t_lo;
    if (q.cross() && s.t_back)
      books.held.resize(jobs(hi));
    assert(books.held.empty() || static_cast<int>(books.held.size()) == jobs(hi));
  }
  block.parts(ex, jobs, [&](int hi, int part, int j0, int j1) {
    const BookHold &q = block.holds[hi];
    BufBooks &books = state[hi];
    const rule::Hold &hd = q.hd;
    const int stride = q.stride(), lanes = q.lanes(), start = starts[hi];
    const bool cross = q.cross(), linked = q.linked();
    BufWork w;
    BufHeld local;
    for (int j = j0; j < j1; ++j) {
      const BufBands &bands = books.rows[j % books.size];
      const int k = j / books.size;
      const int day = start + k / lanes * s.g.S;
      const int lane = cross ? ((k - (block.u0 + start) / stride) % lanes + lanes) % lanes : k % lanes;
      const int first = q.first(day + lane * stride);
      const int end = cross ? s.t_hi() : day + s.g.S;
      BufHeld &st = books.held.empty() ? local : books.held[j];
      // 首块前带只预热名单; 后续块的链末同时带有资金。
      const bool carried = !books.held.empty() && !st.members.in.empty();
      if (carried && !block.remap.empty())
        w.remap(st.members, block.remap, s.A);
      bool funded = carried && std::ranges::any_of(st.w, [](const auto &weights) { return !weights.empty(); });
      bool ready = false;
      for (int t = first; t < end; t += linked ? hd.h : stride) {
        if (!hd.opens(t))
          continue;
        const Chain c = block.chain(hi, t);
        if (!ready)
          w.select(c, order, bands, carried && c.nets(t) ? &st.members : nullptr, w.cur);
        if (c.ahead)
          w.select(block.chain(hi, t + hd.h), order, bands, &w.cur, w.next);
        if (t >= s.t_lo) {
          const Trades tr = block.trades(hi, t);
          const double cap = bands.at(0).cap(q.lb.cap[t]);
          const BookAt at = block.at(hi, part, t);
          w.members(c, funded ? &st.members : nullptr);
          if (linked) {
            for (int i = 0; i < bands.size; ++i)
              sink(at, bands.at(i), w.book(tr, st.w[i], i, cap, c.ahead));
            funded = c.ahead;
          } else {
            const BufRow x = w.fresh(tr, cap);
            for (int i = 0; i < bands.size; ++i)
              sink(at, bands.at(i), x);
          }
        }
        ready = c.ahead && t + hd.h < end;
        // 统计段短于 h 时, 有些链的首笔资金要到下一块才进场。
        if (funded || (c.ahead && !ready))
          std::swap(st.members, w.cur);
        else if (!c.ahead && !books.held.empty())
          st.members = {};
        if (ready)
          std::swap(w.cur, w.next);
      }
    }
  });
  if (!s.t_back)
    for (BufBooks &books : state)
      books.held.clear();
}

// ---- 池基准 (契约 Label::mk / cap; 与因子无关, 装载 / 造数同一份) ----
// 池内全部有标签的格各自做多 (可买才建仓 / 续持取名义值) 的等权收益 mk = 池均线的批收益,
//   满仓 cap = 有效格数 / kGroups. 交接链在平面内走 (平面外断链; 统计行由前后带盖住)
template <class Exec>
inline void pool_mean(Exec &ex, LabelPlanes &p, const uint8_t *eo, const rule::Hold &hd) {
  const int T = static_cast<int>(p.mk.size()), A = static_cast<int>(p.A());
  const Span s{T, A, hd.g};
  const Label lb = label_of(p);
  ex.rows(T, [&](int r0, int r1, int) {
    for (int t = r0; t < r1; ++t) {
      const Chain c{s, hd, lb, eo, t};
      double sum = 0.0;
      int n = 0, held = 0;
      for (int a = 0; a < A; ++a) {
        if (!c.lb.m[a])
          continue;
        ++n;
        if (c.back(a) >= 0)
          sum += c.position(a, 0, cpu::H2F{}).ret(0), ++held;
      }
      p.mk[static_cast<size_t>(t)] = held ? static_cast<float>(sum / held) : 0.f;
      p.cap[static_cast<size_t>(t)] = static_cast<float>(n) / kGroups;
    }
  });
}

} // namespace factor::stat
