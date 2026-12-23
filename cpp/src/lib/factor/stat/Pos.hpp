// Pos — 仓位感知唯一核 (Row 组 / 尾部 / 账集 Book.hpp / Agent 观察同一份; 契约 lib/factor/stat/Contract.hpp)
//   一个组合 (成员判据 In 由调用方给) 每行一批 (做多), 格 a 在行 t 的批里:
//     真持有 held: 行 t 价点可买 (eo & kEoBuy), 或 与前一批交接 (Hold::nets) 且前一批同组合 (m ∧ 成员) 并真持有 —— 续持者不必成交, 封板也照持.
//       递归沿链回走到可成交为止, 前一批至多在 t 前 kChainDays 个交易日 (= 平仓结清窗; 更早视为断链), 所以每格只看
//       [t − kChainDays 日 − h, t + h] 的行: 分块带够前后带即与整张量一致; 块外视为断链.
//     收益: 下一批 (t + h) 交接且同组合 (续持) → 不真平仓, 按名义价点估值: 名义价点可卖 → lv 即名义值, 否则 = nv;
//       不续持 → lv (含顺延). 非交接持有期 (收盘型 / 开盘型) 无链, 自然退化为"建仓须可买, 平仓顺延".
//   【成员层级】判据给层级而非真假: In::level(o) = 偏 o 格 (o = 行偏移 · A) 的层级, −1 = 非成员, 0..L 嵌套 (层级 j 的成员 ⊂ j − 1 的).
//     层级 j 真持有 ⟺ 链上 (本批起至首个可买价点) 各批层级 ≥ j ⟺ held_level ≥ j. 嵌套集合一次回走同出各级.
//   一格的出口 cell: 真持有层级 + 逐层收益; 判据族: InRank 因子组 (端组再按尾深分层) / InMask 成员位平面 /
//     InBit 位集含某位 / InInd 母集内某行业
//   池基准 pool_mean (与因子无关, 装载 / 造数同一份): 池内全部有标签的格各自做多 (InMask), 逐行等权 = 池均线的批收益 mk + 满仓 cap
#pragma once

#include "lib/factor/stat/Contract.hpp"

#include <cstddef>
#include <cstdint>

namespace factor::stat {

// 行 t 的批沿交接链的几何: t = 块内行号; 前一批越过 t 前 kChainDays 日 / 块外视为断链
struct Chain {
  rule::Hold hd;
  int t, T, A;
  ptrdiff_t step;
  bool ahead;
  HOST_DEV Chain(rule::Hold h, int row, int rows, int assets)
      : hd(h), t(row), T(rows), A(assets), step(static_cast<ptrdiff_t>(h.h) * assets), ahead(nets(row + h.h)) {}
  HOST_DEV bool nets(int u) const { // 行 u 的批与行 u − h 的批交接
    return u >= hd.h && u < T && t - (u - hd.h) <= rule::kChainDays * hd.g.S && hd.nets(u);
  }
};
HOST_DEV inline Chain chain_of(int t, const Span &s, const rule::Hold &hd) { return {hd, t, s.T, s.A}; }

// 已知本格标签有效。m / eo / in 均偏到本格, 可买时不查历史。
template <class In>
HOST_DEV inline int held_level(const Chain &c, const uint8_t *m, const uint8_t *eo, const In &in) {
  int lv = in.level(0);
  ptrdiff_t o = 0;
  for (int u = c.t; lv >= 0 && !(eo[o] & kEoBuy); u -= c.hd.h) {
    o -= c.step;
    if (!c.nets(u) || !m[o])
      return -1;
    const int l = in.level(o);
    lv = l < lv ? l : lv;
  }
  return lv;
}

// 平仓取 close, 漂移取 mark。只有交接点卖不出时两者才可能不同。
struct Payoff {
  float close = 0.f, mark = 0.f;
  HOST_DEV float ret(bool carry) const { return carry ? mark : close; }
};
struct Pos {
  int held = -1, nominal = -1;
  Payoff y;
  HOST_DEV float ret(int level) const { return y.ret(level <= nominal); }
};

template <class H2F>
HOST_DEV inline Payoff payoff(const Label &lb, ptrdiff_t a, uint8_t eo_next, const H2F &h2f) {
  const float close = h2f(lb.lv[a]);
  return {close, eo_next & kEoSell ? close : h2f(lb.nv[a])};
}

// lb / eo 已偏到行首, in 已偏到本格。
template <class In, class H2F>
HOST_DEV inline Pos cell(const Chain &c, const Label &lb, const uint8_t *eo, ptrdiff_t a, const In &in, const H2F &h2f) {
  if (!lb.m[a])
    return {};
  Pos p;
  p.held = held_level(c, lb.m + a, eo + a, in);
  if (p.held < 0)
    return p;
  const uint8_t next = c.ahead ? eo[a + c.step] : kEoSell;
  p.y = payoff(lb, a, next, h2f);
  if (!(next & kEoSell) && lb.m[a + c.step])
    p.nominal = in.level(c.step);
  return p;
}

// ---- 判据族 (in 已偏到本格) ----
// 因子组: 本格的组 g (rx 已定向); 同组 → 0, 端组再按尾部深度 1..kTails (Contract【尾部】嵌套); 他组 / 无秩 → −1
struct InRank {
  const uint16_t *rx;
  int g;
  HOST_DEV int level(ptrdiff_t o) const {
    const unsigned x = rx[o];
    if (x == kRankNone || group_of(x) != g)
      return -1;
    const int e = g == end_group(kTop) ? kTop : g == end_group(kBot) ? kBot
                                                                     : -1;
    int l = 0;
    if (e >= 0)
      for (int j = 0; j < kTails; ++j)
        l += in_tail(e, x, j);
    return l;
  }
};
// 成员位平面: 非 0 = 成员 (层级 0)
struct InMask {
  const uint8_t *p;
  HOST_DEV int level(ptrdiff_t o) const { return p[o] ? 0 : -1; }
};
// 位集平面含 bit
template <class M>
struct InBit {
  const M *in;
  M bit;
  int level(ptrdiff_t o) const { return (in[o] & bit) ? 0 : -1; }
};
// 位集含母集 base 且行业平面 = k
template <class M>
struct InInd {
  const M *in;
  M base;
  const uint8_t *ind;
  uint8_t k;
  int level(ptrdiff_t o) const { return (in[o] & base) && ind[o] == k ? 0 : -1; }
};

} // namespace factor::stat
