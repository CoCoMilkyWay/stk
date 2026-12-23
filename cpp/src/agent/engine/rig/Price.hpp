// 行情叶视图、盘面标签与池基准。
#pragma once

#include "agent/engine/rig/Observe.hpp"
#include "alpha/engine/factors/load/Job.hpp"
#include "features/engine/method/Ts.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/rule/Bench.hpp"

#include <cmath>
#include <vector>

namespace agent::stream {

// ---- K 线直读视图: 块的 K 线叶平面 (定位 = 字段表 alpha::factors::BCols, 全仓一处) 按列的 Tf 还原原值 (ts::raw), 零平面拷贝 ----
using alpha::factors::Bar;
using alpha::factors::Bar::Close, alpha::factors::Bar::High, alpha::factors::Bar::Low, alpha::factors::Bar::Volume, alpha::factors::Bar::Amount, alpha::factors::Bar::PreClose, alpha::factors::Bar::LimUp,
    alpha::factors::Bar::LimDn, alpha::factors::Bar::Ind, alpha::factors::Bar::Shares;
using BarMask = uint16_t;
inline constexpr BarMask bit(Bar b) { return static_cast<BarMask>(1u << static_cast<int>(b)); }
inline constexpr BarMask kViewBars = bit(Close) | bit(High) | bit(Low) | bit(Volume) | bit(Amount) | bit(PreClose) | bit(LimUp) | bit(LimDn) | bit(Ind) | bit(Shares); // 观察读的全部 (开盘不读)

struct Price {
  struct Binding {
    const float *v = nullptr;
    const uint8_t *m = nullptr;
    features::ts::TfId tf = features::ts::TfId::None;
  } b[alpha::factors::kBars];
  int A = 0, seg = 1, open = 0;

  Price(const alpha::factors::Block &blk, const alpha::factors::BCols &bc, BarMask mask, int open_) : A(blk.s.A), seg(blk.s.g.S), open(open_) {
    for (int i = 0; i < alpha::factors::kBars; ++i)
      if ((mask & (1u << i)) && bc.at[i].leaf != alpha::factors::kNoCol)
        if (const alpha::factors::Leaf *lf = blk.x.find(bc.at[i].leaf))
          b[i] = {lf->v.data(), lf->m.data(), bc.at[i].tf};
  }
  double operator()(Bar bar, int t, int a) const {
    const Binding &p = b[static_cast<int>(bar)];
    if (!p.v)
      return kNaN;
    const size_t k = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
    return p.m[k] ? static_cast<double>(features::ts::raw(p.tf, p.v[k])) : kNaN;
  }
  bool traded(int t, int a) const { return !b[static_cast<int>(Volume)].v || (*this)(Volume, t, a) > 0.0; }
  // 行 t 的前收 (已除权; alpha::factors::BCols): 分钟层 = 本行 as-of 的前一交易日 L_1day 行 ⇄ 日层 = 上一行 (L_1day 行 D 的前收是 D+1 的)
  double pre(int t, int a) const {
    const double p = seg > 1 ? (*this)(PreClose, t, a) : t > 0 ? (*this)(PreClose, t - 1, a)
                                                               : kNaN;
    return p > 0.0 ? p : kNaN;
  }
};

// ---- 盘面标签 (只看块内同日行 [t - t%seg, t], 恒在当前块内) ----
enum class Tag : uint8_t { Open,
                           Last,
                           NearUp,
                           NearDn,
                           Up,
                           Down,
                           High,
                           Low,
                           Surge };
struct TagDef {
  const char *cn, *brief;
};
inline constexpr TagDef kTags[] = {{"竞价段 (09:15–09:30 的行)", "竞价"},
                                   {"尾盘最后一段", "尾盘"},
                                   {"近涨停 (收 ≥ 涨停价 × 0.995)", "近涨停"},
                                   {"近跌停 (收 ≤ 跌停价 × 1.005)", "近跌停"},
                                   {"当日涨 > 5%", "大涨"},
                                   {"当日跌 > 5%", "大跌"},
                                   {"日内高位 (当日高低区间 ≥ 0.8)", "高位"},
                                   {"日内低位 (≤ 0.2)", "低位"},
                                   {"放量 (≥ 当日此前有成交行均量 3 倍)", "放量"}};
inline constexpr int kTagCount = static_cast<int>(std::size(kTags));

struct Mark {
  uint32_t m = 0;
  double chg = kNaN, pos = kNaN;
  void set(Tag t) { m |= 1u << static_cast<int>(t); }
};
inline Mark mark_of(const Price &price, int t, int a) {
  const int seg = price.seg, k = t % seg, t0 = t - k;
  Mark r;
  const double c = price(Close, t, a);
  r.chg = c / price.pre(t, a) - 1.0;
  if (r.chg > 0.05)
    r.set(Tag::Up);
  if (r.chg < -0.05)
    r.set(Tag::Down);
  if (seg > 1 && k < price.open)
    r.set(Tag::Open);
  if (seg > 1 && k >= seg - part_rows(seg, price.open))
    r.set(Tag::Last);
  if (c >= price(LimUp, t, a) * 0.995)
    r.set(Tag::NearUp);
  if (c <= price(LimDn, t, a) * 1.005)
    r.set(Tag::NearDn);
  double hi = -INFINITY, lo = INFINITY, vs = 0.0;
  int vn = 0;
  for (int u = t0; u <= t; ++u) {
    if (price.traded(u, a))
      hi = std::fmax(hi, price(High, u, a)), lo = std::fmin(lo, price(Low, u, a));
    if (const double v = price(Volume, u, a); u < t && v > 0.0)
      vs += v, ++vn;
  }
  if (hi > lo && std::isfinite(c)) {
    r.pos = (c - lo) / (hi - lo);
    if (r.pos >= 0.8)
      r.set(Tag::High);
    if (r.pos <= 0.2)
      r.set(Tag::Low);
  }
  if (vn >= 3 && vs > 0.0 && price(Volume, t, a) >= 3.0 * vs / vn)
    r.set(Tag::Surge);
  return r;
}

// 块内逐格超额对数步长 = 本格对数步长 − 池等权基准一步的对数 (lib/rule/Bench.hpp, 门控 = 池内 ∧ 当日至此已有成交; F.S.ex 全核并行; view 因子模式的对照与开仓前后)
inline std::vector<double> block_excess_steps(base::exec::ForkJoin &ex, const alpha::factors::Block &blk, const Price &price) {
  const int T = blk.s.T, A = blk.s.A, seg = blk.s.g.S;
  std::vector<double> e(static_cast<size_t>(T) * static_cast<size_t>(A));
  ex.rows(T, [&](int t0, int t1, int) {
    for (int t = t0; t < t1; ++t) {
      rule::BenchStep m;
      const size_t base = static_cast<size_t>(t) * static_cast<size_t>(A);
      const int u = blk.u0 + t;
      double *stp = e.data() + base;
      for (int a = 0; a < A; ++a) {
        const double c = price(Close, t, a);
        const double b = t % seg == 0 ? (seg == 1 && u <= 0 ? kNaN : price.pre(t, a)) : price(Close, t - 1, a);
        stp[static_cast<size_t>(a)] = c > 0.0 && b > 0.0 ? std::log(c / b) : kNaN;
        if (blk.y.gate[base + static_cast<size_t>(a)])
          m.add(c, b);
      }
      const double mk = std::log1p(m.ret());
      for (int a = 0; a < A; ++a)
        stp[a] = static_cast<float>((std::isfinite(stp[a]) ? stp[a] : 0.0) - mk);
    }
  });
  return e;
}

} // namespace agent::stream
