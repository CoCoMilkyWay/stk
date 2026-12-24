// Book — 一块一持有期 BookBlock → 逐本逐批 BookRow (契约 Lines.hpp, 仓位 Pos.hpp) + 池基准 pool_mean
//   book_rows 合派各持有期: TargetBatch 按日切目标权 (两端 / 篮子 / 个股 / 选池) ⇄ BufferBatch 按链切实持权 (缓冲 / 组合)
//   一本做多账 = 成员判据 (Pos.hpp) × 目标权 × 满仓; 一行一持有期的若干本 = 账集 (使用方唯一要写的, 鸭子类型):
//     size()           本数 B
//     each(row)        按 (资产, 本号) 升序枚举目标; row.pos 判持仓, row.add 落目标权, row.limit 指定满仓权 (缺省按真持有权和归一)
//   格位 Slot = 资产 a 在本 b 里的一格: 本批收益 ret (续持口径) ⇄ 交接漂移 mark (名义收益)
//   目标权 w̄ = w / max(Σ_b w, cap_b); 前一批漂移到交接点 w̃ = w̄' (1 + r') / V', V' = 1 + Σ w̄' r'; Δ = w̄ − w̃ 逐格:
//     Δ⁺ 买 (本格不可买 → 加不了仓, 记 0) ⇄ Δ⁻ 卖; 本批平仓不与下一批交接 (settle) → 建仓时一并记整批平仓 w̄ (1 + r) / V (随价漂移)
//   本批收益 ret = Σ w̄ r (实现于 Hold::exit 行; 因子两端与 Row 的组 / 尾部同式, 对拍互证). 流水 TurnFlow (lib/rule/Fee.hpp 字段表) 两侧:
//     成交量 + 卖不出的量 + 各金额段的冲击 (量 × 成本模型在该价点该侧的冲击, 封顶 top; 卖不出的量付 top). 交接点在本行价点; 整批平仓在平仓价点
//     (lib/rule/Label.hpp 协议表 2): E (Hold::exit_e) 取平仓行的卖出冲击 (卖不出记 stuck)
//   费率在 Fee::parts 现乘 (lib/rule/Fee.hpp 唯一一式). 派生量 (三级 HoldStat × 一本的已实现量): 每期账目 Pnl / 年换手, 费率与口径段现选.
//   宿主专用 (换手不上设备). 出错策略: 只 assert. 【precise-math】编进 -fno-fast-math TU.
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
#include <iterator>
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

struct BookBlock {
  Span s;
  rule::Hold hd;
  Label lb;
  const uint8_t *eo;
  Impact imp{};
  int u0 = 0; // 块行 t ↔ 评估期行 u0 + t

  bool cross() const { return hold_kind(hd.id) == rule::HoldKind::Same; }
  int stride() const { return hd.row < 0 ? 1 : s.g.S; }
  bool linked() const { return hold_offset(hd.id) && hd.h >= stride(); }
  int first(int day) const { return day + std::max(0, hd.row); }
  Chain chain(int t) const { return {s, hd, lb, eo, t}; }
  Price price(int t) const {
    assert(t >= 0 && t < s.T && "价点须在块内");
    const size_t i = static_cast<size_t>(t) * s.A;
    return {eo + i, imp.at(i)};
  }
  Trades trades(int t) const {
    const bool settle = !hd.nets(t + hd.h);
    return {price(t), settle && hd.exit_e(t) ? price(hd.exit(t)) : Price{}, settle};
  }
};

// 一档一批任务。分片号由几何决定, 不随线程抢单顺序变化。
struct BookAt {
  int hi, part, u;
};
template <class Exec, class Batches, class Sink>
inline void book_rows(Exec &ex, const Batches &batch, Sink &&sink) {
  const int H = static_cast<int>(std::size(batch)), parts = ex.threads();
  assert(H > 0);
  ex.tasks(H * parts, [&](int i, int) {
    const int hi = i % H, part = i / H;
    const auto &b = batch[hi];
    const int width = (b.jobs + parts - 1) / parts, first = part * width;
    if (first < b.jobs)
      b.run(first, std::min(first + width, b.jobs), [&](int u, const auto &...row) { sink(BookAt{hi, part, u}, row...); });
  });
}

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
  int t = -1;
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

// 按建仓日切。同刻型逐链走, 一条链只补一次前批; 日内型逐行走。
template <class Books>
struct TargetBatch {
  BookBlock q;
  Books books;
  int jobs = q.s.days();

  void select(const Chain &c, Slots &out) const {
    out.t = c.t;
    out.cells.clear();
    out.sum.assign(books.size(), {});
    books.each(Targets{c, out});
  }

  template <class Sink>
  void run(int d0, int d1, Sink &&sink) const {
    const Span &s = q.s;
    const size_t B = books.size();
    assert(B > 0 && B <= INT32_MAX);
    Slots cur, pre;
    std::vector<BookRow> out(B);
    const auto emit = [&](int t) {
      const Chain c = q.chain(t);
      const Trades tr = q.trades(t);
      const bool net = c.nets(t);
      if (!net)
        pre.cells.clear();
      else if (pre.t != t - q.hd.h)
        select(q.chain(t - q.hd.h), pre);
      select(c, cur);
      for (size_t b = 0; b < B; ++b) {
        const double cap = cur.sum[b].den;
        cur.sum[b].den = book_den(cur.sum[b].raw, cap);
        if (net)
          pre.sum[b].den = book_den(pre.sum[b].raw, cap);
      }
      // 每批只漂移一次: 与后批交接, 或在本批整平。交接两侧共用当行满仓线。
      if (net)
        pre.drift_values();
      if (tr.settle)
        cur.drift_values();
      std::ranges::fill(out, BookRow{});
      turn_row(tr, cur, pre, out.data());
      sink(q.u0 + t, std::span<const BookRow>(out));
      std::swap(cur, pre);
    };
    const int begin = q.first(s.t_lo + d0 * s.g.S), end = s.t_lo + d1 * s.g.S;
    const int step = q.cross() ? q.hd.h : q.stride();
    for (int first = begin; first < std::min(end, begin + step); first += q.stride())
      for (int t = first; t < end; t += step)
        if (q.hd.opens(t))
          emit(t);
  }
};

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
  void each(Fn &&fn) const {
    for (size_t i = 0; i < active.size(); ++i)
      for (uint64_t bits = active[i]; bits; bits &= bits - 1)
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
  const auto take = [&](uint32_t a, int j) {
    row.mark(a, 1u << j);
    if (++row.count[j] >= K)
      open &= ~(1u << j);
  };
  prev->each([&](uint32_t a) {
    if (frozen(eo[a]) && x[a] != kRankNone && eligible(a))
      for (unsigned m = prev->in[a]; m; m &= m - 1)
        take(a, std::countr_zero(m));
  });
  if (!K)
    return;
  for (const uint32_t a : ids) {
    if (!open || x[a] < floor)
      break;
    unsigned m = open & prev->in[a] & ~row.in[a];
    if (!m || !eligible(a))
      continue;
    for (; m; m &= m - 1) {
      const int j = std::countr_zero(m);
      if (x[a] >= keep[j])
        take(a, j);
    }
  }
  for (const uint32_t a : ids) {
    if (!open || x[a] < enter)
      break;
    if ((eo[a] & kEoBuy) && eligible(a))
      for (unsigned m = open & ~row.in[a]; m; m &= m - 1)
        take(a, std::countr_zero(m));
  }
}

// 一条链只带末批成员与各档漂移到交接点的实持权。首块预热成员, 资金从统计首批起算。
struct BufHeld {
  BufMembers members;
  std::vector<std::pair<uint32_t, double>> w[kBufs];
};

struct BufBooks {
  BufBands rows[kBufRowN];
  int size = 0;
  std::vector<BufHeld> held;
  // 跨块留存的是上一批的成员与漂移权。下一块的前带包含上一批, 不允许丢仓。
  void remap(std::span<const uint32_t> to, size_t A) {
    BufMembers tmp;
    for (BufHeld &state : held) {
      BufMembers &old = state.members;
      if (old.in.empty())
        continue;
      assert(old.in.size() == to.size());
      tmp.reset(A);
      old.each([&](uint32_t a) {
        assert(to[a] < A);
        tmp.mark(to[a], old.in[a]);
      });
      std::copy_n(old.count, kBufs, tmp.count);
      std::swap(old, tmp);
      for (auto &weights : state.w)
        for (auto &x : weights) {
          assert(to[x.first] < A);
          x.first = to[x.first];
        }
    }
  }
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
  static BufBooks grid(int bands = kBufs) {
    BufBooks b;
    for (int r = 0; r < kBufRowN; ++r)
      for (int n = 0; n < bands; ++n)
        b.add({r, n});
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
  };
  struct Order {
    Member m;
    double before, w, buy;
  };
  BufMembers next;
  std::vector<Member> mem;
  std::vector<Order> cur;

  void select(const Chain &c, const RankOrder &order, const BufBands &bands, const BufMembers *prev) {
    const int K = static_cast<int>(std::lround(bands.at(0).cap(c.lb.cap[c.t])));
    buf_row(order.at(c.t), c.eo, prev, next, K, bands, [&](uint32_t a) {
      // 不可买只在查旧成员时到达, 核最近可买点仍在结清窗内。
      return (c.eo[a] & kEoBuy) ? c.lb.m[a] != 0 : c.held_level(a, InMask{c.lb.m + a}) >= 0;
    });
  }

  // 成员并集只解一次标签。交接漂移恒取 mark, 收益只有实际续持才取 mark。
  void members(const Chain &c, const BufHeld &st) {
    mem.clear();
    st.members.each([&](uint32_t a) { mem.push_back({a, payoff(c.lb, a, c.next(a), cpu::H2F{})}); });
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
  BufRow book(const Trades &tr, BufHeld &st, int j, double cap, bool ahead) {
    const uint8_t bit = static_cast<uint8_t>(1u << j);
    const uint8_t *eo = tr.entry.eo;
    auto &prev = st.w[j];
    auto it = prev.begin();
    BufRow out;
    out.count = st.members.count[j];
    const double target = out.count ? 1.0 / book_den(out.count, cap) : 0.0;
    double kept = 0.0, ask = 0.0;
    cur.clear();
    // 前批漂移权与本批成员均按资产升序, 同向合并即可区分新仓与零权旧仓。
    for (const Member &m : mem) {
      const uint32_t a = m.a;
      if (!(st.members.in[a] & bit))
        continue;
      while (it != prev.end() && it->first < a)
        ++it;
      const bool owned = it != prev.end() && it->first == a;
      const double w = owned ? it->second : 0.0;
      const double gap = owned && frozen(eo[a]) ? 0.0 : target - w;
      const double base = gap < -rule::kRebalBand ? target : w;
      const double buy = !owned || gap > rule::kRebalBand ? gap : 0.0;
      kept += base;
      ask += buy;
      cur.push_back({m, w, base, (eo[a] & kEoBuy) ? buy : 0.0});
    }
    assert(static_cast<int>(cur.size()) == out.count);
    const double scale = ask > 0.0 ? std::min(1.0, std::max(0.0, 1.0 - kept) / ask) : 0.0;
    double value = 1.0;
    for (Order &o : cur) {
      const uint32_t a = o.m.a;
      o.w += o.buy * scale;
      tr.rebalance(out.flow, a, o.w - o.before);
      out.ret += o.w * o.m.y.ret(ahead && (next.in[a] & bit));
      out.inv += o.w;
      value += o.w * o.m.y.mark;
    }
    for (const auto &[a, w] : prev)
      if (!(st.members.in[a] & bit))
        tr.rebalance(out.flow, a, -w);
    prev.clear();
    if (tr.settle) {
      for (const Order &o : cur)
        tr.close(out.flow, o.m.a, o.w, o.m.y.close, 1.0 + out.ret);
    } else if (ahead) {
      for (const Order &o : cur)
        if (o.w > 0.0)
          prev.emplace_back(o.m.a, drift(o.w, o.m.y.mark, value));
    }
    return out;
  }
};

// 同刻型按评估期行 mod h 切链; 分钟型在日界断链; 不交接的各档共用一本。
struct BufferBatch {
  BookBlock q;
  const RankOrder &order;
  BufBooks &books;
  bool linked = q.linked();
  int lanes = linked ? q.hd.h / q.stride() : 1;
  int jobs = books.size * lanes * (q.cross() ? 1 : q.s.days());
  int start = q.cross() && books.held.empty() ? 0 : q.s.t_lo;

  BufferBatch(BookBlock block, const RankOrder &rank, BufBooks &state) : q(block), order(rank), books(state) {
    assert(jobs > 0 && lanes > 0);
    if (q.cross() && q.s.t_back)
      books.held.resize(jobs);
    assert(books.held.empty() || static_cast<int>(books.held.size()) == jobs);
  }

  template <class Sink>
  void run(int j0, int j1, Sink &&sink) const {
    const Span &s = q.s;
    const rule::Hold &hd = q.hd;
    const int stride = q.stride();
    const bool cross = q.cross();
    BufWork w;
    BufHeld local;
    for (int j = j0; j < j1; ++j) {
      const BufBands &bands = books.rows[j % books.size];
      const int k = j / books.size;
      const int day = start + k / lanes * s.g.S;
      const int lane = cross ? ((k - (q.u0 + start) / stride) % lanes + lanes) % lanes : k % lanes;
      const int first = q.first(day + lane * stride);
      const int end = cross ? s.t_hi() : day + s.g.S;
      BufHeld &st = books.held.empty() ? local : books.held[j];
      bool ready = false;
      for (int t = first; t < end; t += linked ? hd.h : stride) {
        if (!hd.opens(t))
          continue;
        const Chain c = q.chain(t);
        if (!ready) {
          w.select(c, order, bands, c.nets(t) && !st.members.in.empty() ? &st.members : nullptr);
          std::swap(st.members, w.next);
        }
        if (c.ahead)
          w.select(q.chain(t + hd.h), order, bands, &st.members);
        if (t >= s.t_lo) {
          const Trades tr = q.trades(t);
          const double cap = bands.at(0).cap(q.lb.cap[t]);
          w.members(c, st);
          if (linked) {
            for (int i = 0; i < bands.size; ++i)
              sink(q.u0 + t, bands.at(i), w.book(tr, st, i, cap, c.ahead));
          } else {
            const BufRow x = w.fresh(tr, cap);
            for (int i = 0; i < bands.size; ++i)
              sink(q.u0 + t, bands.at(i), x);
          }
        }
        ready = c.ahead && t + hd.h < end;
        if (ready)
          std::swap(st.members, w.next);
      }
    }
  }
};

// ---- 池基准 (契约 Label::mk / cap; 与因子无关, 装载 / 造数同一份) ----
// 池内全部有标签的格各自做多 (可买才建仓 / 续持取名义值; 判据 InMask) 的等权收益 mk = 池均线的批收益,
//   满仓 cap = 有效格数 / kGroups. 交接链在平面内走 (平面外断链; 统计行由前后带盖住)
template <class Exec>
inline void pool_mean(Exec &ex, LabelPlanes &p, const uint8_t *eo, const rule::Hold &hd) {
  const int T = static_cast<int>(p.mk.size()), A = static_cast<int>(p.A());
  const BookBlock q{{T, A, hd.g}, hd, label_of(p), eo};
  ex.rows(T, [&](int r0, int r1, int) {
    for (int t = r0; t < r1; ++t) {
      const Chain c = q.chain(t);
      double s = 0.0;
      int n = 0, held = 0;
      for (int a = 0; a < A; ++a) {
        if (!c.lb.m[a])
          continue;
        ++n;
        const Pos x = c.cell(a, InMask{c.lb.m + a}, cpu::H2F{});
        if (x.held >= 0)
          s += x.ret(0), ++held;
      }
      p.mk[static_cast<size_t>(t)] = held ? static_cast<float>(s / held) : 0.f;
      p.cap[static_cast<size_t>(t)] = static_cast<float>(n) / kGroups;
    }
  });
}

} // namespace factor::stat
