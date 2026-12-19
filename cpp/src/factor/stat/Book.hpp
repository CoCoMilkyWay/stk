#pragma once

// =============================================================================
// Book — 账集唯一核 (因子两端 × 层级 / 调仓缓冲 (持仓率 × 缓冲率) / 因子组合 / 池篮子 / 个股 / Beta 选池同一份; 契约 Contract.hpp, 仓位 Pos.hpp) + 池基准 pool_mean
// =============================================================================
//   一本做多账 = 成员判据 (Pos.hpp) × 目标权 × 满仓; 一行一持有期的若干本 = 账集 (使用方唯一要写的, 鸭子类型):
//     size()           本数 B
//     cap(t, b)        块内行 t 本 b 的满仓权 (0 = 按真持有权和归一)
//     each(t, a, put)  块内行 t 格 a 所属的本 (本号升序): put(b0, w, in) — 目标权原值 w, in 已偏到本格; 层级 l ≤ held 落本 b0 + l
//   格位 Slot = 资产 a 在本 b 里的一格: 本批 cur (r = 本批收益, 续持口径) ⇄ 前一批 pre (只交接时; r = 到交接点的名义收益)
//   目标权 w̄ = w / max(Σ_b w, cap_b); 前一批漂移到交接点 w̃ = w̄' (1 + r') / V', V' = 1 + Σ w̄' r'; Δ = w̄ − w̃ 逐格:
//     Δ⁺ 买 (本格不可买 → 加不了仓, 记 0) ⇄ Δ⁻ 卖; 本批平仓不与下一批交接 (settle) → 建仓时一并记整批平仓 w̄ (1 + r) / V (随价漂移)
//   本批收益 ret[b] = Σ w̄ r (实现于 Hold::exit 行; 因子两端与 Row 的组 / 尾部同式, 对拍互证). 流水 TurnFlow (rule/Fee.hpp 字段表) 两侧:
//     成交量 + 卖不出的量 + 各金额段的冲击 (量 × 成本模型在该价点该侧的冲击, 封顶 top; 卖不出的量付 top). 交接点在本行价点; 整批平仓在平仓价点
//     (rule/Label.hpp 协议表 2): E (Hold::exit_e) 取平仓行的卖出冲击 (卖不出记 stuck)
//   费率在 Fee::parts 现乘 (rule/Fee.hpp 唯一一式). 派生量 (三级 HoldStat × 一本的已实现量): 每期账目 Pnl / 年换手, 费率与口径段现选.
//   调仓缓冲本不走账集: 留仓守偏离带 (kRebalBand), 实持权沿交接链路径依赖, 另由 buf_rows 沿链逐批记 (同式同流水字段)
//   宿主专用 (换手不上设备). 出错策略: 只 assert. 【precise-math】编进 -fno-fast-math TU.
// =============================================================================

#include "factor/stat/Contract.hpp"
#include "factor/stat/Fold.hpp"
#include "factor/stat/Host.hpp"
#include "factor/stat/Pos.hpp"
#include "rule/Fee.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <limits>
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

// 一格在一本账里: 资产 a / 本号 b / 目标权原值 w / 收益 r
struct Slot {
  uint32_t a = 0, b = 0;
  float w = 0.f, r = 0.f;
};
// 每线程的行工作区 (跨行复用)
struct Work {
  std::vector<double> W, PW, V, PV, cap; // [B] 本批 / 前一批的目标权和与资金 (1 + Σ w̄ r) / 本行满仓
  std::vector<Slot> cur, pre;            // 一行的两列格位
};

// 行 c.t 的两列格位 (各按 (a, b) 升序): lb / eo = 块首的标签视图 / 建仓可成交码
template <class Bk>
inline void book_slots(const Bk &bk, const Chain &c, const Label &lb, const uint8_t *eo, Work &w) {
  w.cur.clear(), w.pre.clear();
  const bool net = c.nets(c.t);
  const Chain pc = c.back();
  const size_t row = static_cast<size_t>(c.t) * c.A, prow = net ? static_cast<size_t>(pc.t) * c.A : row;
  const Label lr = lb.at(row), lp = lb.at(prow);
  const uint8_t *er = eo + row, *ep = eo + prow;
  for (uint32_t a = 0; a < static_cast<uint32_t>(c.A); ++a) {
    bk.each(c.t, a, [&](uint32_t b0, float weight, const auto &in) {
      float y[2];
      const Pos p = cell(c, lr, er, a, in, cpu::H2F{}, y);
      for (int l = 0; l <= p.held; ++l)
        w.cur.push_back({a, b0 + static_cast<uint32_t>(l), weight, ret_at(p, l, y)});
    });
    if (net)
      bk.each(pc.t, a, [&](uint32_t b0, float weight, const auto &in) {
        float y[2];
        const Pos p = cell(pc, lp, ep, a, in, cpu::H2F{}, y);
        for (int l = 0; l <= p.held; ++l)
          w.pre.push_back({a, b0 + static_cast<uint32_t>(l), weight, hold_ret(true, er[a], y)});
      });
  }
  const auto key = [](const Slot &s) { return static_cast<uint64_t>(s.a) << 32 | s.b; };
  assert(std::ranges::is_sorted(w.cur, {}, key) && std::ranges::is_sorted(w.pre, {}, key) && "账集 each 须按本号升序给");
  (void)key;
}

// 价点 (eo / c 已偏到其行首) 上卖出 v: 可卖 → 各金额段冲击; 卖不出 → stuck, 各段付封顶 top
inline void sell_at(rule::TurnFlow &o, double v, const uint8_t *eo, const Impact &c, uint32_t a) {
  const bool stuck = !(eo[a] & kEoSell);
  if (stuck)
    o[rule::kFlowStuck] += v;
  if (c.p)
    for (int k = 0; k < rule::kAmtCount; ++k)
      o[flow_imp(static_cast<rule::AmountId>(k), rule::kSell)] += v * (stuck ? static_cast<double>(c.top) : c.of(k, rule::kSell, a));
}

// 一行: 两列格位 → ret[b] += 本批收益, out[b] += 两侧流水. eo / c = 本行价点 (交接 / 建仓); xe / xc = 整批平仓的 E 价点 (平仓行; 不平仓或撮合价 → xe 空)
inline void turn_row(Work &w, const uint8_t *eo, const Impact &c, const uint8_t *xe, const Impact &xc, bool settle, double *ret, rule::TurnFlow *out) {
  const size_t B = w.cap.size();
  w.W.assign(B, 0.0), w.PW.assign(B, 0.0), w.V.assign(B, 1.0), w.PV.assign(B, 1.0);
  for (const Slot &s : w.cur)
    w.W[s.b] += s.w;
  for (const Slot &s : w.pre)
    w.PW[s.b] += s.w;
  const auto weight = [&](const Slot &s, const std::vector<double> &W) { return s.w / book_den(W[s.b], w.cap[s.b]); };
  for (const Slot &s : w.cur) {
    const double x = weight(s, w.W) * s.r;
    w.V[s.b] += x, ret[s.b] += x;
  }
  for (const Slot &s : w.pre)
    w.PV[s.b] += weight(s, w.PW) * s.r;
  const auto key = [](const Slot &s) { return static_cast<uint64_t>(s.a) << 32 | s.b; };
  for (size_t i = 0, j = 0; i < w.cur.size() || j < w.pre.size();) {
    const bool has_c = i < w.cur.size() && (j == w.pre.size() || key(w.cur[i]) <= key(w.pre[j]));
    const bool has_p = j < w.pre.size() && (i == w.cur.size() || key(w.pre[j]) <= key(w.cur[i]));
    const Slot &s = has_c ? w.cur[i] : w.pre[j];
    const double x = has_c ? weight(s, w.W) : 0.0, price = has_p ? weight(w.pre[j], w.PW) * (1.0 + w.pre[j].r) / w.PV[s.b] : 0.0;
    const double d = x - price;
    rule::TurnFlow &o = out[s.b];
    if (d > 0.0 && (eo[s.a] & kEoBuy)) {
      o[rule::kFlowBuy] += d;
      if (c.p)
        for (int k = 0; k < rule::kAmtCount; ++k)
          o[flow_imp(static_cast<rule::AmountId>(k), rule::kBuy)] += d * c.of(k, rule::kBuy, s.a);
    } else if (d < 0.0) {
      o[rule::kFlowSell] -= d;
      sell_at(o, -d, eo, c, s.a);
    }
    if (settle && has_c) {
      const double v = x * (1.0 + s.r) / w.V[s.b];
      o[rule::kFlowSell] += v;
      if (xe)
        sell_at(o, v, xe, xc, s.a);
    }
    i += has_c, j += has_p;
  }
}

// 账集一趟: 统计行 [t_lo, t_hi) 的开仓行 (Hold::opens) 逐行 book_slots + turn_row → sink(tid, t, ret[B], flow[B]).
//   按日切线程 (同日的行同一线程, 行序; 期线可经 Realize 直落); lb / eo = 块首的标签视图 / 建仓可成交码 (一个持有期 hd);
//   c = 块首的冲击平面 (Impact{} = 不付冲击, 只记量); 整批平仓的 E 价点在后带内 (平仓行 < T)
template <class Exec, class Bk, class Sink>
inline void book_rows(Exec &ex, const Span &s, const rule::Hold &hd, const Label &lb, const uint8_t *eo, const Bk &bk, const Impact &c, Sink &&sink) {
  const size_t B = bk.size();
  const int S = s.g.S;
  ex.rows(s.days(), [&](int d0, int d1, int tid) {
    Work w;
    w.cap.resize(B);
    std::vector<double> ret(B);
    std::vector<rule::TurnFlow> flow(B);
    for (int t = s.t_lo + d0 * S; t < s.t_lo + d1 * S; ++t) {
      if (!hd.opens(t))
        continue;
      const size_t row = static_cast<size_t>(t) * s.A;
      book_slots(bk, chain_of(t, s, hd), lb, eo, w);
      for (size_t b = 0; b < B; ++b)
        w.cap[b] = bk.cap(t, b);
      std::fill(ret.begin(), ret.end(), 0.0);
      std::fill(flow.begin(), flow.end(), rule::TurnFlow{});
      const bool settle = !hd.nets(t + hd.h), at_e = settle && hd.exit_e(t);
      const size_t xrow = at_e ? static_cast<size_t>(hd.exit(t)) * s.A : row;
      assert((!at_e || hd.exit(t) < s.T) && "整批平仓的 E 价点须在块内 (后带 ≥ hold_reach)");
      turn_row(w, eo + row, c.at(row), at_e ? eo + xrow : nullptr, c.at(xrow), settle, ret.data(), flow.data());
      sink(tid, t, ret.data(), flow.data());
    }
  });
}

// ---- 常用账集 ----
// 因子两端 × 层级 (本号 b = e · levels + l): rx = 块首的已定向 r16, cap = 块首的逐行满仓 (Label::cap), 层级满仓 = cap · level_frac(l);
//   只要前 ends 端 (kTop 起) × 前 levels 级的本 (组合账 = 顶端整组一本: ends = levels = 1), 不算用不到的本
inline constexpr int kFactorBooks = kEnds * kLevels;
struct FactorBooks {
  const uint16_t *rx = nullptr;
  int A = 0;
  const float *cap_ = nullptr;
  int ends = kEnds, levels = kLevels;
  size_t size() const { return static_cast<size_t>(ends * levels); }
  double cap(int t, size_t b) const { return static_cast<double>(cap_[t]) * level_frac(static_cast<int>(b % static_cast<size_t>(levels))); }
  template <class Put>
  void each(int t, uint32_t a, Put &&put) const {
    const size_t i = static_cast<size_t>(t) * A + a;
    if (rx[i] == kRankNone)
      return;
    const int g = group_of(rx[i]);
    for (int e = 0; e < ends; ++e)
      if (g == end_group(e))
        put(static_cast<uint32_t>(e * levels), 1.f, InCap<InRank>{InRank{rx + i, g}, levels - 1});
  }
};

// ---- 调仓缓冲 (做多一本 × 持仓率行 × 缓冲率档; 全部持有期: 锚点型从不交接, 无前一批可留, 各缓冲率档同一份 = 持仓率前 M 整建整平) ----
//   进出只看信号强度 (秩分位), 只数只设上限: 持仓率行 kBufRatios (升序) M × 缓冲率档 N, TS / CS 同一判据
//     满仓 K = round(M · 池内标签有效数) 只 (buf_cap); 留仓优先占位, 空位才建仓 —
//     留仓 = 前一批成员 ∧ 秩分位 ≥ (1 − M)(1 − N/2) (缓冲 = 入场线下方区域的 N/2), 按秩高留至满仓;
//     建仓 = 未持有 ∧ 秩分位 ≥ 1 − M ∧ 本价点可买, 按秩高补空位至满仓; 过线的不足 K 只 = 部分空仓 (同组的【持仓口径】)
//     留仓占位 ⇒ N 只降换手不拉宽持仓; 换因子时新因子下仍在留仓线以上的旧仓不动
//   缓冲率档 N = n / (kBufs − 1), n ∈ [0, kBufs); N = 0 的本 = 秩进前 M 即持, 跌出即卖 (持仓率 5% 的进出线 = G20 下边界)
//   持仓率 40% 起的行 = 拿池子的大半, 只剔秩最低的一截 (缓冲同式: 入场线 = 1 − M 分位, 留仓线随 N 再往下)
//   【涨跌停都不交易】(eo 已按 eo_no_limit 改码): 封板的持仓照持 (秩跌出也不卖), 封板的不买
//   成员 ≡ 真持有 (Pos.hpp walk 同一判据): 成员只数即账里持仓只数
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
// 持仓率 M 缓冲 n 的留仓线 (r16): 秩 ≥ 它才留; n = 0 即入场线
constexpr int buf_keep(double M, int n) { return rank_thr((1.0 - M) * (1.0 - buf_n(n) / 2)); }
static_assert(buf_keep(0.05, 0) * kGroups >= (kGroups - 1) * (kRankMax + 1) && (buf_keep(0.05, 0) - 1) * kGroups < (kGroups - 1) * (kRankMax + 1),
              "持仓率 5% / N = 0 的留仓线 = G20 (group_of) 的下边界");
// 价点封板 (涨跌停都不交易: 两侧都不成交)
HOST_DEV inline constexpr bool frozen(uint8_t eo) { return !(eo & kEoBuy) || !(eo & kEoSell); }
// 持仓率 M 的满仓只数 = M · 池内标签有效数 (= M · kGroups · Label::cap)
inline double buf_cap(double M, float cap) { return M * kGroups * static_cast<double>(cap); }

// 一行的缓冲候选: 有秩 (x 已定向) ∧ ok (nullptr = 不另限) 的格, 秩降序 (同秩按格序)
inline void buf_cand(const uint16_t *x, const uint8_t *ok, int A, std::vector<uint32_t> &cand) {
  cand.clear();
  for (uint32_t a = 0; a < static_cast<uint32_t>(A); ++a)
    if (x[a] != kRankNone && (!ok || ok[a]))
      cand.push_back(a);
  std::sort(cand.begin(), cand.end(), [&](uint32_t p, uint32_t q) { return x[p] != x[q] ? x[p] > x[q] : p < q; });
}
// 一行一本的缓冲成员 (回测 buf_members 逐行逐档 ⇄ 实盘调仓名单同一份): cand = buf_cand; eo = 可成交码 (已改码); prev = 前一批成员 (nullptr = 无前一批);
//   row = 本行成员 (调用前已清), 本的位 bit; K = 满仓只数; keep / enter = 留仓线 / 入场线 (r16); held(a) = 留下的前一批成员仍真持有 (否则撤回) → 本行成员只数
template <class Held>
inline int buf_row(std::span<const uint32_t> cand, const uint16_t *x, const uint8_t *eo, const uint8_t *prev, uint8_t *row, uint8_t bit, int K, int keep, int enter,
                   Held &&held) {
  int k = 0;
  const auto stay = [&](uint32_t a) {
    row[a] |= bit;
    if (held(a))
      ++k;
    else
      row[a] &= static_cast<uint8_t>(~bit);
  };
  // 留仓: 封板的必留 (不受满仓限); 其余秩 ≥ 留仓线的按秩高留, 至多满仓
  if (prev) {
    for (const uint32_t a : cand)
      if ((prev[a] & bit) && frozen(eo[a]))
        stay(a);
    for (const uint32_t a : cand) {
      if (k >= K || x[a] < keep)
        break;
      if ((prev[a] & bit) && !frozen(eo[a]))
        stay(a);
    }
  }
  // 建仓: 秩 ≥ 入场线的未持有 ∧ 可买, 按秩高补空位, 至多满仓
  for (const uint32_t a : cand) {
    if (k >= K || x[a] < enter)
      break;
    if (!(row[a] & bit) && (eo[a] & kEoBuy))
      row[a] |= bit, ++k;
  }
  return k;
}

// 全部持仓率行的成员位平面 in[r] [T][A] (位 n = 缓冲 n 的成员) + 逐行成员只数 n [r][T][kBufs]: 行 [t0, T) 逐行定, 行 [0, t0) 由调用方给
//   (前块带来; 首块 t0 = 0); 不开仓的行 (Hold::opens 假) 空. 成员只依赖同行 t − h 行: (持仓率行, 交接链 t mod h) 互不相干, 一对一线程
//   (日层 T+1 只一条链, 并行全靠行); rx 已定向 (高 = 做多端), eo 建仓可成交码 (块形, 已改码)
template <class Exec>
inline void buf_members(Exec &ex, const Span &s, const rule::Hold &hd, const Label &lb, const uint8_t *eo, const uint16_t *rx, int t0, uint8_t *const *in,
                        uint16_t *n) {
  const int A = s.A, T = s.T, h = hd.h;
  assert(h >= 1 && t0 >= 0 && t0 <= T);
  ex.rows(kBufRowN * h, [&](int j0, int j1, int) {
    std::vector<uint32_t> cand; // 本行有秩 ∧ 标签有效的格, 秩降序 (同秩按格序)
    cand.reserve(static_cast<size_t>(A));
    for (int j = j0; j < j1; ++j) {
      const int ri = j / h, r = j % h;
      const double M = kBufRatios[ri];
      int thr[kBufs]; // 缓冲 n 的留仓线; thr[0] = 入场线
      for (int n = 0; n < kBufs; ++n)
        thr[n] = buf_keep(M, n);
      for (int t = t0 + ((r - t0) % h + h) % h; t < T; t += h) {
        const size_t o = static_cast<size_t>(t) * A;
        uint8_t *row = in[ri] + o;
        uint16_t *nc = n + (static_cast<size_t>(ri) * T + static_cast<size_t>(t)) * kBufs;
        std::fill_n(row, A, uint8_t{0});
        std::fill_n(nc, kBufs, uint16_t{0});
        if (!hd.opens(t))
          continue;
        const uint16_t *x = rx + o;
        const uint8_t *e = eo + o;
        buf_cand(x, lb.m + o, A, cand);
        const int K = static_cast<int>(std::lround(buf_cap(M, lb.cap[t])));
        const uint8_t *prev = t >= h && hd.nets(t) ? row - static_cast<size_t>(h) * A : nullptr;
        const Chain c = chain_of(t, s, hd);
        for (int n = 0; n < kBufs; ++n) {
          const uint8_t bit = static_cast<uint8_t>(1u << n);
          nc[n] = static_cast<uint16_t>(buf_row(cand, x, e, prev, row, bit, K, thr[n], thr[0], [&](uint32_t a) { // 沿交接链核真持有
            return walk(c, lb.m + o + a, e + a, InBit<uint8_t>{row + a, bit}).held >= 0;
          }));
        }
      }
    }
  });
}

// 一条链 (持仓率行 × 交接链) 末一批的实持权: u = 该批的评估期行 (无 = INT_MIN), w[n] = 缓冲 n 的 (格, 建仓后实持权); 分块时随块带过去
struct BufHeld {
  int u = std::numeric_limits<int>::min();
  std::vector<std::pair<uint32_t, double>> w[kBufs];
};

// 缓冲本逐批记账 (权见上【调仓缓冲】): 统计行 [t_lo, t_hi) 的开仓行, 链 = (持仓率行 r, 评估期行 mod h), 链内按行序 (路径依赖), 链间一对一线程.
//   in = buf_members 的成员位平面 (块形); lb / eo / c = 块首的标签视图 / 建仓可成交码 (已改码) / 冲击平面; u0 = 块行 0 的评估期行;
//   held [kBufRowN · h] 进出 (下标 r · h + 链); 整批平仓 (不交接) 同 book_rows: 建仓时记平仓量 (随价漂移), E 价点付平仓行卖出冲击.
//   sink(tid, t, r, n, v, inv, k, flow): 绝对收益 v = Σ 实持权 · 收益 / 在仓比例 inv = Σ 实持权 (超额换算 v − inv · mk) / 成员只数 k / 两侧流水
template <class Exec, class Sink>
inline void buf_rows(Exec &ex, const Span &s, const rule::Hold &hd, const Label &lb, const uint8_t *eo, const uint8_t *const *in, const Impact &c, int u0,
                     BufHeld *held, Sink &&sink) {
  const int A = s.A, h = hd.h;
  ex.rows(kBufRowN * h, [&](int j0, int j1, int tid) {
    std::vector<double> x(A), weight(A), ry(A);
    std::vector<uint8_t> pre_in(A, 0);
    std::vector<uint32_t> mem, cur;
    for (int j = j0; j < j1; ++j) {
      const int ri = j / h, ch = j % h;
      const double M = kBufRatios[ri];
      BufHeld &st = held[j];
      for (int t = s.t_lo + ((ch - (u0 + s.t_lo)) % h + h) % h; t < s.t_hi(); t += h) {
        if (!hd.opens(t))
          continue;
        const size_t row = static_cast<size_t>(t) * A;
        const Label lr = lb.at(row);
        const uint8_t *er = eo + row;
        const Chain cc = chain_of(t, s, hd);
        const bool pre = cc.nets(t) && st.u == u0 + t - h;
        assert((!pre || t >= h) && "前一批的价点须在块内 (前带 ≥ hold_reach)");
        const Label lp = pre ? lb.at(row - static_cast<size_t>(h) * A) : lr;
        const bool settle = !hd.nets(t + h), at_e = settle && hd.exit_e(t);
        const size_t xrow = at_e ? static_cast<size_t>(hd.exit(t)) * A : row;
        assert((!at_e || hd.exit(t) < s.T) && "整批平仓的 E 价点须在块内 (后带 ≥ hold_reach)");
        const Impact ci = c.at(row), xc = c.at(xrow);
        const uint8_t *xe = at_e ? eo + xrow : nullptr;
        const double capb = buf_cap(M, lb.cap[t]);
        const uint8_t *inr = in[ri] + row;
        mem.clear();
        for (uint32_t a = 0; a < static_cast<uint32_t>(A); ++a)
          if (inr[a])
            mem.push_back(a);
        for (int n = 0; n < kBufs; ++n) {
          const uint8_t bit = static_cast<uint8_t>(1u << n);
          std::vector<std::pair<uint32_t, double>> &P = st.w[n];
          cur.clear();
          for (const uint32_t a : mem)
            if (inr[a] & bit) {
              float y[2];
              const Pos p = cell(cc, lr, er, a, InBit<uint8_t>{inr + a, bit}, cpu::H2F{}, y);
              assert(p.held >= 0 && "缓冲成员须真持有");
              ry[a] = ret_at(p, 0, y);
              cur.push_back(a);
            }
          // 前一批的实持权随价漂移到交接点: w̃ = w (1 + r') / V', V' = 1 + Σ w r' (余下现金不动)
          if (pre) {
            double PV = 1.0;
            for (const auto &[a, w] : P) {
              assert(lp.m[a] && "前一批成员须有标签");
              float y[2];
              label_cell(lp, a, cpu::H2F{}, y);
              weight[a] = hold_ret(true, er[a], y);
              PV += w * weight[a];
            }
            for (const auto &[a, w] : P)
              weight[a] = w * (1.0 + weight[a]) / PV, pre_in[a] = 1;
          }
          // 本批实持权: 留仓偏离 ≤ 带 / 封板 → 不动, 超配 → 目标; 欠配补仓与建仓按卖后现金同比缩
          const double tgt = 1.0 / book_den(static_cast<double>(cur.size()), capb);
          double kept = 0.0, ask = 0.0;
          for (const uint32_t a : cur)
            if (pre_in[a]) {
              const double g = frozen(er[a]) ? 0.0 : tgt - weight[a];
              x[a] = g < -rule::kRebalBand ? tgt : weight[a];
              kept += x[a];
              ask += g > rule::kRebalBand ? g : 0.0;
            } else {
              ask += tgt;
            }
          const double sc = ask > 0.0 ? std::min(1.0, std::max(0.0, 1.0 - kept) / ask) : 0.0;
          for (const uint32_t a : cur)
            if (!pre_in[a])
              x[a] = tgt * sc;
            else if (!frozen(er[a]) && tgt - weight[a] > rule::kRebalBand)
              x[a] = weight[a] + (tgt - weight[a]) * sc;
          // 流水: 两侧 Δ (留仓的补 / 减, 建仓, 清仓) + 整批平仓
          rule::TurnFlow o;
          double v = 0.0, inv = 0.0;
          for (const uint32_t a : cur) {
            if (!(er[a] & kEoBuy) && x[a] > (pre_in[a] ? weight[a] : 0.0)) // 不可买 (链首批承接的封板成员) → 加不了仓
              x[a] = pre_in[a] ? weight[a] : 0.0;
            const double d = x[a] - (pre_in[a] ? weight[a] : 0.0);
            if (d > 0.0) {
              o[rule::kFlowBuy] += d;
              if (ci.p)
                for (int k = 0; k < rule::kAmtCount; ++k)
                  o[flow_imp(static_cast<rule::AmountId>(k), rule::kBuy)] += d * ci.of(k, rule::kBuy, a);
            } else if (d < 0.0) {
              o[rule::kFlowSell] -= d;
              sell_at(o, -d, er, ci, a);
            }
            v += x[a] * ry[a], inv += x[a];
          }
          if (pre)
            for (const auto &[a, w] : P)
              if (!(inr[a] & bit)) {
                o[rule::kFlowSell] += weight[a];
                sell_at(o, weight[a], er, ci, a);
              }
          if (settle)
            for (const uint32_t a : cur) {
              const double q = x[a] * (1.0 + ry[a]) / (1.0 + v);
              o[rule::kFlowSell] += q;
              if (xe)
                sell_at(o, q, xe, xc, a);
            }
          sink(tid, t, ri, n, v, inv, static_cast<int>(cur.size()), o);
          for (const auto &[a, w] : P)
            pre_in[a] = 0;
          P.clear();
          for (const uint32_t a : cur)
            if (x[a] > 0.0)
              P.emplace_back(a, x[a]);
        }
        st.u = u0 + t;
      }
    }
  });
}

// ---- 池基准 (契约 Label::mk / cap; 与因子无关, 装载 / 原料带 / 造数同一份) ----
// 平面 p 的行 [t0, t1): 池内全部有标签的格各自做多 (可买才建仓 / 续持取名义值; 判据 InMask) 的等权收益 mk = 池均线的批收益,
//   满仓 cap = 有效格数 / kGroups. 交接链在平面内走 (平面外断链; 统计行由前后带盖住)
template <class Exec>
inline void pool_mean(Exec &ex, LabelPlanes &p, const uint8_t *eo, const rule::Hold &hd, int t0, int t1) {
  const int T = static_cast<int>(p.mk.size()), A = static_cast<int>(p.A());
  assert(0 <= t0 && t0 <= t1 && t1 <= T);
  const Label lb = label_of(p);
  ex.rows(t1 - t0, [&](int r0, int r1, int) {
    for (int t = t0 + r0; t < t0 + r1; ++t) {
      const size_t o = static_cast<size_t>(t) * A;
      const Label lr = lb.at(o);
      const Chain c{hd, t, T, A};
      double s = 0.0;
      int n = 0, held = 0;
      for (int a = 0; a < A; ++a) {
        if (!lr.m[a])
          continue;
        ++n;
        float y[2];
        const Pos q = cell(c, lr, eo + o, a, InMask{lr.m + a}, cpu::H2F{}, y);
        if (q.held >= 0)
          s += ret_at(q, 0, y), ++held;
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
