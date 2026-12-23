// Book — 一块一持有期 BookBlock → 逐本逐批 BookRow (契约 Contract.hpp, 仓位 Pos.hpp) + 池基准 pool_mean
//   目标权按日并行 book_rows (因子两端 / 篮子 / 个股 / 选池) ⇄ 实持权沿链并行 buf_rows (调仓缓冲 / 组合); 两者同一份交接与平仓价点 Trades
//   一本做多账 = 成员判据 (Pos.hpp) × 目标权 × 满仓; 一行一持有期的若干本 = 账集 (使用方唯一要写的, 鸭子类型):
//     size()           本数 B
//     cap(t, b)        块内行 t 本 b 的满仓权 (0 = 按真持有权和归一)
//     each(t, row)     按 (资产, 本号) 升序枚举目标; row.pos 判持仓, row.add 落目标权, 同成员多本共用一次判据
//   格位 Slot = 资产 a 在本 b 里的一格: 本批收益 ret (续持口径) ⇄ 交接漂移 mark (名义收益)
//   目标权 w̄ = w / max(Σ_b w, cap_b); 前一批漂移到交接点 w̃ = w̄' (1 + r') / V', V' = 1 + Σ w̄' r'; Δ = w̄ − w̃ 逐格:
//     Δ⁺ 买 (本格不可买 → 加不了仓, 记 0) ⇄ Δ⁻ 卖; 本批平仓不与下一批交接 (settle) → 建仓时一并记整批平仓 w̄ (1 + r) / V (随价漂移)
//   本批收益 ret = Σ w̄ r (实现于 Hold::exit 行; 因子两端与 Row 的组 / 尾部同式, 对拍互证). 流水 TurnFlow (lib/rule/Fee.hpp 字段表) 两侧:
//     成交量 + 卖不出的量 + 各金额段的冲击 (量 × 成本模型在该价点该侧的冲击, 封顶 top; 卖不出的量付 top). 交接点在本行价点; 整批平仓在平仓价点
//     (lib/rule/Label.hpp 协议表 2): E (Hold::exit_e) 取平仓行的卖出冲击 (卖不出记 stuck)
//   费率在 Fee::parts 现乘 (lib/rule/Fee.hpp 唯一一式). 派生量 (三级 HoldStat × 一本的已实现量): 每期账目 Pnl / 年换手, 费率与口径段现选.
//   宿主专用 (换手不上设备). 出错策略: 只 assert. 【precise-math】编进 -fno-fast-math TU.
#pragma once

#include "lib/factor/stat/Contract.hpp"
#include "lib/factor/stat/Fold.hpp"
#include "lib/factor/stat/Pos.hpp"
#include "lib/factor/stat/Row.hpp"
#include "lib/rule/Fee.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <span>
#include <utility>
#include <vector>

namespace factor::stat {

// 块内的冲击平面: p = [金额段][侧][n] (n = 块格数 T·A; 成本模型, fp16 位; 输入不可用 = +inf → 封顶); 空 = 不付冲击. 封顶 top
struct Impact {
  const uint16_t *p = nullptr;
  size_t n = 0;
  float top = 0.f;
  Impact at(size_t i) const { return {p ? p + i : nullptr, n, top}; }
  double of(int k, int s, uint32_t a) const {
    return std::min(static_cast<double>(cpu::h2f(p[(static_cast<size_t>(k) * rule::kSideCount + static_cast<size_t>(s)) * n + a])), static_cast<double>(top));
  }
};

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
  Chain c;
  Label lb;
  const uint8_t *eo;
  Slots &out;

  template <class In>
  Pos pos(uint32_t a, const In &in) const { return cell(c, lb, eo, a, in, cpu::H2F{}); }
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

template <class Bk>
inline void book_slots(const BookBlock &q, const Bk &bk, int t, Slots &out) {
  const size_t i = static_cast<size_t>(t) * q.s.A;
  out.t = t;
  out.cells.clear();
  out.sum.assign(bk.size(), {});
  bk.each(t, Targets{chain_of(t, q.s, q.hd), q.lb.at(i), q.eo + i, out});
}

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

// 按建仓日切线程, 同日按行序 → sink(评估期行 u, 本号 b, 本批账)
template <class Exec, class Bk, class Sink>
inline void book_rows(Exec &ex, const BookBlock &q, const Bk &bk, Sink &&sink) {
  const Span &s = q.s;
  const size_t B = bk.size();
  assert(B <= INT32_MAX);
  ex.rows(s.days(), [&](int d0, int d1, int) {
    Slots cur, pre;
    std::vector<BookRow> out(B);
    for (int t = s.t_lo + d0 * s.g.S; t < s.t_lo + d1 * s.g.S; ++t) {
      if (!q.hd.opens(t))
        continue;
      const Trades tr = q.trades(t);
      const bool net = chain_of(t, s, q.hd).nets(t);
      if (!net)
        pre.cells.clear();
      else if (pre.t != t - q.hd.h)
        book_slots(q, bk, t - q.hd.h, pre);
      book_slots(q, bk, t, cur);
      for (size_t b = 0; b < B; ++b) {
        const double cap = bk.cap(t, b);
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
      for (size_t b = 0; b < B; ++b)
        sink(q.u0 + t, static_cast<int>(b), out[b]);
      std::swap(cur, pre);
    }
  });
}

// ---- 常用账集 ----
// 因子两端 × 层级 (本号 b = e · kLevels + l): rx = 块首的已定向 r16, cap = 块首的逐行满仓 (Label::cap), 层级满仓 = cap · level_frac(l)
inline constexpr int kFactorBooks = kEnds * kLevels;
struct FactorBooks {
  const uint16_t *rx = nullptr;
  int A = 0;
  const float *cap_ = nullptr;
  size_t size() const { return static_cast<size_t>(kFactorBooks); }
  double cap(int t, size_t b) const { return static_cast<double>(cap_[t]) * level_frac(static_cast<int>(b % static_cast<size_t>(kLevels))); }
  void each(int t, const Targets &row) const {
    const uint16_t *x = rx + static_cast<size_t>(t) * A;
    for (int a = 0; a < A; ++a) {
      if (x[a] == kRankNone)
        continue;
      const int g = group_of(x[a]);
      if (g == end_group(kTop) || g == end_group(kBot))
        row.add(a, (g == end_group(kTop) ? kTop : kBot) * kLevels, 1.f, row.pos(a, InRank{x + a, g}));
    }
  }
};

// ---- 调仓缓冲 (做多一本 × 持仓率行 × 缓冲率档; 全部持有期: 锚点型从不交接, 无前一批可留, 各缓冲率档同一份 = 持仓率前 M 整建整平) ----
//   进出只看信号强度 (秩分位), 只数只设上限: 持仓率行 kBufRatios (升序) M × 缓冲率档 N, TS / CS 同一判据
//     满仓 K = round(M · 池内标签有效数) 只; 留仓优先占位, 空位才建仓 —
//     留仓 = 前一批成员 ∧ 秩分位 ≥ (1 − M)(1 − N/2) (缓冲 = 入场线下方区域的 N/2), 按秩高留至满仓;
//     建仓 = 未持有 ∧ 秩分位 ≥ 1 − M ∧ 本价点可买, 按秩高补空位至满仓; 过线的不足 K 只 = 部分空仓 (同组的【持仓口径】)
//     留仓占位 ⇒ N 只降换手不拉宽持仓; 换因子时新因子下仍在留仓线以上的旧仓不动
//   缓冲率档 N = n / (kBufs − 1), n ∈ [0, kBufs); N = 0 的本 = 秩进前 M 即持, 跌出即卖 (持仓率 5% 的进出线 = G20 下边界)
//   持仓率 40% 起的行 = 拿池子的大半, 只剔秩最低的一截 (缓冲同式: 入场线 = 1 − M 分位, 留仓线随 N 再往下)
//   【涨跌停都不交易】(eo 已按 eo_no_limit 改码): 封板的持仓照持 (秩跌出也不卖), 封板的不买
//   成员 ≡ 真持有 (Pos.hpp held_level 同一判据): 成员只数即账里持仓只数
//   权 (buf_rows): 目标权 = 1 / max(成员只数, 满仓); 前一批的实持权随价漂移到交接点, 留仓的偏离目标权超过 kRebalBand (总仓位的比例) 才调回目标
//     (超配减 / 欠配补), 否则不动; 封板的留仓不动; 清仓 = 全卖, 建仓 = 目标权; 补仓与建仓按卖后现金同比缩 (不加杠杆)
inline constexpr double kBufRatios[] = {0.01, 0.02, 0.05, 0.10, 0.20, 0.40, 0.60, 0.80};
inline constexpr int kBufRowN = static_cast<int>(sizeof(kBufRatios) / sizeof(kBufRatios[0]));
inline constexpr int kBufs = 6;
static_assert(kBufs >= 2 && kBufs <= 8, "两档起; 一行的成员位集用 uint8_t");
constexpr double buf_n(int n) { return static_cast<double>(n) / (kBufs - 1); }
// 秩分位 q → r16 阈 (r ≥ 阈 ⟺ 分位 ≥ q; 与 group_of / tail_thr 同口径)
constexpr int rank_thr(double q) {
  const double x = q * (kRankMax + 1.0);
  const int i = static_cast<int>(x);
  return i < x ? i + 1 : i;
}
// 一本 = 持仓率行 × 缓冲率档。展示读池内前 in / out, 选股读同一对线的 r16 阈值。
struct BufAt {
  int r = -1, n = -1;
  auto operator<=>(const BufAt &) const = default;
  constexpr bool valid() const { return r >= 0 && r < kBufRowN && n >= 0 && n < kBufs; }
  constexpr double in() const { return kBufRatios[r]; }
  constexpr double floor() const { return (1.0 - in()) * (1.0 - buf_n(n) / 2); }
  constexpr double out() const { return 1.0 - floor(); }
  constexpr int enter() const { return rank_thr(1.0 - in()); }
  constexpr int keep() const { return rank_thr(floor()); }
  constexpr double cap(float group_cap) const { return in() * kGroups * group_cap; }
};
inline constexpr BufAt kBufTop{2, 0};
static_assert(kBufTop.in() * kGroups == 1.0 && kBufTop.keep() * kGroups >= (kGroups - 1) * (kRankMax + 1) &&
                  (kBufTop.keep() - 1) * kGroups < (kGroups - 1) * (kRankMax + 1),
              "无缓冲端组的留仓线 = G20 的下边界");
// 价点封板 (涨跌停都不交易: 两侧都不成交)
HOST_DEV inline constexpr bool frozen(uint8_t eo) { return !(eo & kEoBuy) || !(eo & kEoSell); }

// 同一持仓率的请求压成一行。第 j 位对应 n[j], 单本 (含实盘) 恒用最低位。
struct BufBands {
  int r = 0, size = 0, n[kBufs] = {};
  BufAt at(int j) const { return {r, n[j]}; }
  unsigned mask() const { return (1u << size) - 1; }
};

// 回测 ⇄ 实盘同一行核。候选按秩降序; 封板必留, 然后留仓, 最后建仓。满仓上限只约束后两步。
inline void buf_row(std::span<const uint16_t> cand, const uint16_t *x, const uint8_t *eo, const uint8_t *prev, uint8_t *row, int K, const BufBands &bands) {
  const int enter = bands.at(0).enter();
  unsigned open = bands.mask();
  if (!prev) {
    for (const uint32_t a : cand) {
      if (!K || x[a] < enter)
        break;
      if (eo[a] & kEoBuy)
        row[a] = static_cast<uint8_t>(open), --K;
    }
    return;
  }
  // 各档共扫候选。open 只留尚有空位的档, 每格只更新实际占位的那些档。
  int held[kBufs] = {};
  int keep[kBufs];
  int floor = enter;
  for (int j = 0; j < bands.size; ++j) {
    keep[j] = bands.at(j).keep();
    floor = std::min(floor, keep[j]);
  }
  const auto take = [&](uint32_t a, int j) {
    row[a] |= static_cast<uint8_t>(1u << j);
    if (++held[j] >= K)
      open &= ~(1u << j);
  };
  for (const uint32_t a : cand)
    if (prev[a] && frozen(eo[a]))
      for (unsigned m = prev[a]; m; m &= m - 1)
        take(a, std::countr_zero(m));
  if (!K)
    return;
  for (const uint32_t a : cand) {
    if (!open || x[a] < floor)
      break;
    for (unsigned m = open & prev[a] & ~row[a]; m; m &= m - 1) {
      const int j = std::countr_zero(m);
      if (x[a] >= keep[j])
        take(a, j);
    }
  }
  for (const uint32_t a : cand) {
    if (!open || x[a] < enter)
      break;
    if (eo[a] & kEoBuy)
      for (unsigned m = open & ~row[a]; m; m &= m - 1)
        take(a, std::countr_zero(m));
  }
}

// 一条链只带末批成员与各档漂移到交接点的实持权。首块预热成员, 资金从统计首批起算。
struct BufHeld {
  std::vector<uint8_t> in;
  std::vector<std::pair<uint32_t, double>> w[kBufs];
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
  static BufBooks grid() {
    BufBooks b;
    for (int r = 0; r < kBufRowN; ++r)
      for (int n = 0; n < kBufs; ++n)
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
  std::vector<uint16_t> cand;
  std::vector<uint8_t> next, owned;
  std::vector<Member> mem, cur;
  std::vector<double> pre, now;
  explicit BufWork(int A) : owned(A), pre(A), now(A) {
    cand.reserve(A), mem.reserve(A), cur.reserve(A);
  }

  void select(const BookBlock &q, const RankOrder &order, int t, const BufBands &bands, const uint8_t *prev) {
    const Chain c = chain_of(t, q.s, q.hd);
    const size_t o = static_cast<size_t>(t) * c.A;
    const uint8_t *m = q.lb.m + o, *eo = q.eo + o;
    next.assign(c.A, 0);
    cand.clear();
    const int K = static_cast<int>(std::lround(bands.at(0).cap(q.lb.cap[t])));
    const int enter = bands.at(0).enter();
    for (const uint16_t a : order.at(t)) {
      if (!prev && (static_cast<int>(cand.size()) >= K || order.rx[o + a] < enter))
        break;
      if (!m[a])
        continue;
      // 前批成员已真持有到最近可买点。封板续持只须核该点仍在本批的结清窗内。
      if (!(eo[a] & kEoBuy) && (!prev || !prev[a] || held_level(c, m + a, eo + a, InMask{m + a}) < 0))
        continue;
      cand.push_back(a);
    }
    buf_row(cand, order.rx + o, eo, prev, next.data(), K, bands);
  }

  // 成员并集只解一次标签。交接漂移恒取 mark, 收益只有实际续持才取 mark。
  void members(const BookBlock &q, const Chain &c, const BufHeld &st) {
    const size_t o = static_cast<size_t>(c.t) * c.A;
    const Label lb = q.lb.at(o);
    mem.clear();
    for (uint32_t a = 0; a < static_cast<uint32_t>(c.A); ++a)
      if (st.in[a]) {
        const uint8_t eo = c.ahead ? q.eo[o + c.step + a] : kEoSell;
        mem.push_back({a, payoff(lb, a, eo, cpu::H2F{})});
      }
  }

  // 超配减回目标, 封板或带内不动; 欠配补仓与新建仓共用卖后现金。
  void weigh(const uint8_t *eo, double target) {
    double kept = 0.0, ask = 0.0;
    for (const Member &m : cur) {
      const uint32_t a = m.a;
      const double gap = owned[a] && frozen(eo[a]) ? 0.0 : target - pre[a];
      now[a] = gap < -rule::kRebalBand ? target : pre[a];
      kept += now[a];
      if (!owned[a] || gap > rule::kRebalBand)
        ask += gap;
    }
    const double scale = ask > 0.0 ? std::min(1.0, std::max(0.0, 1.0 - kept) / ask) : 0.0;
    for (const Member &m : cur) {
      const uint32_t a = m.a;
      if (!owned[a])
        now[a] = (eo[a] & kEoBuy) ? target * scale : 0.0;
      else if (!frozen(eo[a]) && target - pre[a] > rule::kRebalBand)
        now[a] += (target - pre[a]) * scale;
    }
  }

  BufRow book(const Trades &tr, BufHeld &st, int j, double cap, bool ahead) {
    const uint8_t bit = static_cast<uint8_t>(1u << j);
    const uint8_t *eo = tr.entry.eo;
    auto &prev = st.w[j];
    for (const auto &[a, w] : prev)
      pre[a] = w, owned[a] = 1;
    cur.clear();
    for (const Member &m : mem)
      if (st.in[m.a] & bit)
        cur.push_back(m);
    if (!cur.empty())
      weigh(eo, 1.0 / book_den(static_cast<double>(cur.size()), cap));
    BufRow out;
    out.count = static_cast<int>(cur.size());
    double value = 1.0;
    for (const Member &m : cur) {
      const uint32_t a = m.a;
      tr.rebalance(out.flow, a, now[a] - pre[a]);
      out.ret += now[a] * m.y.ret(ahead && (next[a] & bit));
      out.inv += now[a];
      value += now[a] * m.y.mark;
    }
    for (const auto &[a, w] : prev) {
      if (!(st.in[a] & bit))
        tr.rebalance(out.flow, a, -pre[a]);
      pre[a] = 0.0, owned[a] = 0;
    }
    prev.clear();
    for (const Member &m : cur)
      if (tr.settle)
        tr.close(out.flow, m.a, now[m.a], m.y.close, 1.0 + out.ret);
      else if (ahead && now[m.a] > 0.0)
        prev.emplace_back(m.a, drift(now[m.a], m.y.mark, value));
    return out;
  }
};

inline bool buf_linked(const rule::Hold &hd) { return hold_offset(hd.id) && (hd.row < 0 || hd.h >= hd.g.S); }

// 同刻型按评估期行 mod h 切链; 分钟型在日界断链; 不交接的各档共用一本。预看一批定续持。
// sink(tid, 评估期行, 本, 本批账)。
template <class Exec, class Sink>
inline void buf_rows(Exec &ex, const BookBlock &q, const RankOrder &order, BufBooks &books, Sink &&sink) {
  const Span &s = q.s;
  const rule::Hold &hd = q.hd;
  const bool linked = buf_linked(hd), cross = hold_kind(hd.id) == rule::HoldKind::Same;
  const int stride = hd.row < 0 ? 1 : s.g.S;
  const int lanes = linked ? hd.h / stride : 1;
  const int jobs = books.size * lanes * (cross ? 1 : s.days());
  const int start = cross && books.held.empty() ? 0 : s.t_lo;
  assert(books.size && lanes > 0);
  if (cross && s.t_back)
    books.held.resize(jobs);
  assert(books.held.empty() || static_cast<int>(books.held.size()) == jobs);
  ex.rows(jobs, [&](int j0, int j1, int tid) {
    BufWork w(s.A);
    BufHeld local;
    for (int j = j0; j < j1; ++j) {
      const BufBands &bands = books.rows[j % books.size];
      const int k = j / books.size;
      const int day = start + k / lanes * s.g.S;
      const int lane = cross ? ((k - (q.u0 + start) / stride) % lanes + lanes) % lanes : k % lanes;
      const int first = day + lane * stride + std::max(0, hd.row);
      const int end = cross ? s.t_hi() : day + s.g.S;
      BufHeld &st = books.held.empty() ? local : books.held[j];
      bool ready = false;
      for (int t = first; t < end; t += linked ? hd.h : stride) {
        if (!hd.opens(t))
          continue;
        const Chain c = chain_of(t, s, hd);
        if (!ready) {
          w.select(q, order, t, bands, c.nets(t) && !st.in.empty() ? st.in.data() : nullptr);
          st.in.swap(w.next);
        }
        if (c.ahead)
          w.select(q, order, t + hd.h, bands, st.in.data());
        if (t >= s.t_lo) {
          const Trades tr = q.trades(t);
          const double cap = bands.at(0).cap(q.lb.cap[t]);
          w.members(q, c, st);
          const BufRow x = w.book(tr, st, 0, cap, c.ahead);
          sink(tid, q.u0 + t, bands.at(0), x);
          for (int i = 1; i < bands.size; ++i)
            sink(tid, q.u0 + t, bands.at(i), linked ? w.book(tr, st, i, cap, c.ahead) : x);
        }
        ready = c.ahead && t + hd.h < end;
        if (ready)
          st.in.swap(w.next);
      }
    }
  });
  if (!s.t_back)
    books.held.clear();
}

// ---- 池基准 (契约 Label::mk / cap; 与因子无关, 装载 / 造数同一份) ----
// 池内全部有标签的格各自做多 (可买才建仓 / 续持取名义值; 判据 InMask) 的等权收益 mk = 池均线的批收益,
//   满仓 cap = 有效格数 / kGroups. 交接链在平面内走 (平面外断链; 统计行由前后带盖住)
template <class Exec>
inline void pool_mean(Exec &ex, LabelPlanes &p, const uint8_t *eo, const rule::Hold &hd) {
  const int T = static_cast<int>(p.mk.size()), A = static_cast<int>(p.A());
  const Label lb = label_of(p);
  ex.rows(T, [&](int r0, int r1, int) {
    for (int t = r0; t < r1; ++t) {
      const size_t o = static_cast<size_t>(t) * A;
      const Label lr = lb.at(o);
      const Chain c{hd, t, T, A};
      double s = 0.0;
      int n = 0, held = 0;
      for (int a = 0; a < A; ++a) {
        if (!lr.m[a])
          continue;
        ++n;
        const Pos q = cell(c, lr, eo + o, a, InMask{lr.m + a}, cpu::H2F{});
        if (q.held >= 0)
          s += q.ret(0), ++held;
      }
      p.mk[static_cast<size_t>(t)] = held ? static_cast<float>(s / held) : 0.f;
      p.cap[static_cast<size_t>(t)] = static_cast<float>(n) / kGroups;
    }
  });
}

// ---- 派生量 (三级 HoldStat × 一本的已实现量; 流水已实现: 逐日 ÷ h̄ 记建仓日, 与 Realize 同约; 口径段与费率现选) ----
//   本 = 毛 + 流水: 多空本 (毛 ls_period, 流水 = 两端均) ⇄ 缓冲本 (毛 per_period(该本收益和), 流水 = 该本), 账目同一式 pnl
// 已实现的量 x (全期之和) 折成每期 (一批) 均值, 与 ls_period 同分母 n_all
inline double per_period(const HoldStat &s, double x) { return s.n_all > 0 ? x * s.hd().span() / static_cast<double>(s.n_all) : 0.0; }
// 一本的每期账目: 毛 / 成本 (两侧量 × 费率, 口径段 a) / 两侧量 + 每年满仓轮数 ppy (= span_per_year); 年化 = 每期 × ppy (净 ann ⇄ 买量 turn = 年换手)
struct Pnl {
  double gross = 0.0, cost = 0.0, buy = 0.0, sell = 0.0, ppy = 0.0;
  double net() const { return gross - cost; }
  double ann() const { return net() * ppy; }
  double turn() const { return buy * ppy; }
};
inline Pnl pnl(const HoldStat &s, double gross, const rule::TurnFlow &f, rule::AmountId a, const rule::Fee &fee) {
  return {gross, per_period(s, fee.cost(f, a)), per_period(s, f.volume(rule::kBuy)), per_period(s, f.volume(rule::kSell)), span_per_year(s)};
}
// 年化换手 (倍/年, 单边, 每本资金 1; 不涉费率的读者用) = 每期买量 × 每年满仓轮数 (与 Pnl::turn 同式)
inline double turn_ann(const HoldStat &s, const rule::TurnFlow &f) { return per_period(s, f.volume(rule::kBuy)) * span_per_year(s); }

} // namespace factor::stat
