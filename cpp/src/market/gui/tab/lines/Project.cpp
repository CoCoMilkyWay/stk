#include "lib/rule/Geo.hpp"
#include "market/gui/tab/lines/View.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <memory>
#include <span>
#include <utility>

namespace market::gui::detail {

// src (升序) 各日在 axis (升序) 上的 lower_bound 下标 (双指针)
std::vector<size_t> days_on(const std::vector<base::Ymd> &axis, const std::vector<base::Ymd> &src) {
  std::vector<size_t> di(src.size());
  size_t j = 0;
  for (size_t i = 0; i < src.size(); ++i) {
    while (j < axis.size() && axis[j] < src[i])
      ++j;
    di[i] = j;
  }
  return di;
}

namespace {

// ---- 线的来路 (两种线源: 腿集合成 mix / 价格指数 levels): 源 → 点位 Levels → project (日并集轴) → Line ----
// 源点位: 点 i 在日 date[i] 的槽 slot[i], 点位 lv[i]; 首点 = 首日日界 (槽 kEdge) 上的起点 (前收)
struct Levels {
  std::vector<base::Ymd> date;
  std::vector<double> slot, lv;
  void push(base::Ymd d, double s, double v) { date.push_back(d), slot.push_back(s), lv.push_back(v); }
};

// 腿 (Realize 已实现口径, 与池指数对齐): 行 t 的净增量 (BookLines::net: 毛 − Fee::cost(该期流水, 账的口径段)) / 增仓量
struct LedgerLine {
  const alpha::app::PortfolioLedger &b;
  int line;
  LedgerLine(const LinesLeg &lg) : b(*lg.b), line(static_cast<int>(lg.line)) {}
  double inc(size_t t, const rule::Fee &f) const { return b.net(line, static_cast<int>(t), f, b.amount); }
  double buy(size_t t) const { return b.flow_of(rule::kFlowBuy, static_cast<size_t>(line))[t]; }
};

// 腿集合成 (线源 s 的 legs, 费率 fee): 稠密格 [日并集轴][M] (M = 各腿层的行末槽之并; 行末分钟经 row_slot, 竞价段并入首根), 腿的行 t 落进 (所在日, 行末槽) 的格;
//   腿的日在轴范围外 → 弃, 范围内而轴上没有 → 整日并进下一个轴上的日的该腿首格 (同 project: 收益并进下一个轴上的日);
//   净值约定同 lib/rule/Label.hpp 协议表 2 (日内求和, 跨日复利): 一腿一日的路径 = 并入的轴外日逐日复利 × (1 + 当日行增量的累计和) − 1,
//   跨腿按份额 1 / 当日有数据的腿数加和 ⇒ 一腿 = 该账线自身 (与 Inspect Realize 的日净值同一口径)
// 点位 = 首个有增量的格所在日首根前的起点 1, 各日 = 前日末点位 × (1 + 当日至该格的累计组合收益); 年换手 = 增仓量同份额累加到日, 自首个有增仓的日起在有腿的日上的日均 × 每年交易日
struct Mix {
  Levels lv;
  double turn = kNaN; // 倍/年; 无增仓 = NaN
};
Mix mix(const std::vector<base::Ymd> &axis, const LineSrc &s, const rule::Fee &fee) {
  const std::vector<LinesLeg> &legs = s.legs;
  const size_t D = axis.size();
  assert(D > 0);
  // 腿层 g 的行 ts → 槽
  const auto slot_of = [](const rule::Geo &g, int ts) { return static_cast<size_t>(row_slot(static_cast<size_t>(g.minute(ts)))); };
  std::array<int, kSlots> col; // [槽] 格列 (−1 = 无腿在此收行)
  col.fill(-1);
  for (const LinesLeg &lg : legs) {
    const rule::Geo g = factor_level(lg.b->lv).geo();
    for (int ts = 0; ts < g.S; ++ts)
      col[slot_of(g, ts)] = 0;
  }
  std::vector<int> slots; // [格列] 槽
  for (size_t m = 0; m < col.size(); ++m)
    if (col[m] == 0)
      col[m] = static_cast<int>(slots.size()), slots.push_back(static_cast<int>(m));
  const size_t M = slots.size(), X = D * M;
  std::vector<std::vector<size_t>> dix(legs.size()); // [腿][腿的日] → 并入的轴日 (SIZE_MAX = 范围外)
  std::vector<int> n_act(D, 0);                      // [轴日] 当日有数据的腿数
  for (size_t q = 0; q < legs.size(); ++q) {
    const std::vector<base::Ymd> &ds = legs[q].b->dates;
    dix[q] = days_on(axis, ds);
    for (size_t i = 0, last = SIZE_MAX; i < ds.size(); ++i) {
      size_t &d = dix[q][i];
      if (ds[i] < axis.front() || ds[i] > axis.back()) {
        d = SIZE_MAX;
      } else if (d != last) {
        ++n_act[d];
        last = d;
      }
    }
  }
  std::vector<double> acc(X, 0.0); // [格] 份额加权的当日累计组合收益增量 (同日各格之和 = 当日组合收益)
  std::vector<uint8_t> hit(X, 0);
  std::vector<double> buy(D, 0.0);
  for (size_t q = 0; q < legs.size(); ++q) {
    const alpha::app::PortfolioLedger &b = *legs[q].b;
    const rule::Geo g = factor_level(b.lv).geo();
    const size_t S = static_cast<size_t>(g.S);
    assert(static_cast<size_t>(b.ret.P) == b.dates.size() * S);
    const LedgerLine bl(legs[q]);
    size_t cur = SIZE_MAX; // 在攒的轴日
    double pend = 1.0;     // 本腿并入该轴日的轴外日的复利乘数
    for (size_t i = 0; i < b.dates.size(); ++i) {
      const size_t d = dix[q][i];
      if (d == SIZE_MAX)
        continue;
      if (d != cur)
        cur = d, pend = 1.0;
      const double k = 1.0 / n_act[d];
      if (axis[d] != b.dates[i]) { // 轴外日: 整日一笔并进该轴日的本腿首格
        double day = 0.0;
        for (size_t ts = 0; ts < S; ++ts)
          day += bl.inc(i * S + ts, fee), buy[d] += bl.buy(i * S + ts) * k;
        const size_t c = d * M + static_cast<size_t>(col[slot_of(g, 0)]);
        acc[c] += k * pend * day, hit[c] = 1;
        pend *= 1.0 + day;
        continue;
      }
      for (size_t ts = 0; ts < S; ++ts) {
        const size_t t = i * S + ts, c = d * M + static_cast<size_t>(col[slot_of(g, static_cast<int>(ts))]);
        acc[c] += k * pend * bl.inc(t, fee), hit[c] = 1;
        buy[d] += bl.buy(t) * k;
      }
    }
  }
  Mix o;
  size_t c0 = 0;
  while (c0 < X && !hit[c0])
    ++c0;
  if (c0 < X) {
    o.lv.push(axis[c0 / M], kEdge, 1.0);
    double base = 1.0;
    for (size_t d = c0 / M; d < D; ++d) {
      double cum = 0.0;
      for (size_t m = 0; m < M; ++m)
        if (const size_t c = d * M + m; hit[c]) {
          cum += acc[c];
          o.lv.push(axis[d], static_cast<double>(slots[m]), base * (1.0 + cum));
        }
      base *= 1.0 + cum;
    }
  }
  size_t d0 = 0;
  while (d0 < D && !(buy[d0] > 0))
    ++d0;
  if (d0 < D) {
    double sum = 0.0;
    size_t days = 0;
    for (size_t d = d0; d < D; ++d)
      sum += buy[d], days += n_act[d] > 0;
    o.turn = rule::per_year(sum, static_cast<double>(days));
  }
  return o;
}
// 点位 s 之后接全史 k 在日 after 之后的各根: 点位 × 收 / 前收 (前收链; 个股 = 后复权, 篮子点位本已接续 ⇒ 即收盘)
void chain(Levels &s, const quote::Series &k, base::Ymd after) {
  assert(!s.lv.empty());
  const auto it = std::ranges::upper_bound(k.daily, after, {}, &quote::Candle::date);
  for (auto c = it; c != k.daily.end(); ++c) {
    assert(c->ref > 0 && "前收链: 接续的日根须有前收");
    s.push(c->date, kLastSlot, s.lv.back() * c->close / c->ref);
  }
}
// 全史: 起点 = 首根前收 (无 → 首根收盘) + 首根收盘, 其后接前收链
Levels levels(const quote::Series &k) {
  Levels s;
  if (k.daily.empty())
    return s;
  const quote::Candle &c0 = k.daily.front();
  s.push(c0.date, kEdge, c0.ref > 0 ? c0.ref : c0.close);
  s.push(c0.date, kLastSlot, c0.close);
  chain(s, k, c0.date);
  return s;
}

void finish(Line &c) {
  rule::Daily w;
  c.prefix.reserve(1 + c.e.size() / Line::kBlock);
  c.prefix.push_back(w);
  for (size_t i = 1; i < c.e.size(); ++i) {
    if (std::isnan(c.e[i]))
      c.e[i] = c.e[i - 1];
    w.add(c.ret(i));
    if (i % Line::kBlock == 0)
      c.prefix.push_back(w);
  }
}

// 点位 s → 日并集轴 axis 上的线 (见 Line): 只取 axis 范围内的点; 首个取到的点不是起点 → 补其前一点为起点 (所在日首根前);
// 不在轴上的日只差点位, 收益自然并进下一个轴上的日. 同时建日末视图
Line project(const std::vector<base::Ymd> &axis, const Levels &s) {
  Line c;
  if (axis.empty())
    return c;
  const std::vector<size_t> di = days_on(axis, s.date);
  std::vector<int> day; // [点] 所在日
  const auto push = [&](size_t d, double m, size_t i) {
    c.x.push_back(slot_x(d, m)), c.y.push_back(s.lv[i]), day.push_back(static_cast<int>(d));
  };
  for (size_t i = 0; i < s.date.size(); ++i) {
    if (s.date[i] < axis.front() || s.date[i] > axis.back())
      continue;
    if (c.x.empty() && s.slot[i] >= 0) {
      assert(i > 0);
      push(di[i], kEdge, i - 1);
    }
    if (axis[di[i]] == s.date[i])
      push(di[i], s.slot[i], i);
  }
  if (c.x.empty())
    return c;
  c.f = day.front();
  c.l = c.x.size() > 1 ? day.back() : c.f - 1;
  const size_t n = static_cast<size_t>(c.l - c.f + 2);
  bool daily = c.x.size() == n && c.x.front() == day_edge(static_cast<size_t>(c.f));
  for (size_t j = 1; daily && j < n; ++j)
    daily = c.x[j] == slot_x(static_cast<size_t>(c.f) + j - 1, kLastSlot);
  if (daily) {
    c.e = std::move(c.y);
    c.x = std::vector<double>{};
  } else {
    c.e.assign(n, kNaN);
    for (size_t j = 0; j < c.x.size(); ++j)
      c.e[j == 0 ? 0 : static_cast<size_t>(day[j] - c.f + 1)] = c.y[j];
  }
  finish(c);
  return c;
}

} // namespace

// 日线的起点与当日尾不动。各日以末个有根槽为锚, 无分钟的日仍画日末一点。
void intraday(const std::vector<base::Ymd> &axis, const quote::Series &m, LinesSlice &s, const LinesSlice *other) {
  const size_t begin = s.j0 + 1, end = s.history();
  if (begin >= end)
    return;
  if (other && other->path && end - begin == other->history() - other->j0 - 1) {
    size_t j = begin;
    while (j < end && s.c.x(j) == other->c.x(other->j0 + 1 + j - begin))
      ++j;
    if (j == end) {
      s.path = other->path;
      return;
    }
  }
  auto p = std::make_shared<MinutePath>();
  p->first = s.c.day(begin);
  p->anchor.resize(static_cast<size_t>(s.c.day(end - 1) - p->first + 1));
  p->points.reserve((end - begin) * kSlots);
  p->ends.reserve(end - begin);
  p->lod.reserve((end - begin) * 4);
  size_t i = static_cast<size_t>(std::ranges::lower_bound(m.daily, axis[static_cast<size_t>(p->first)], {}, &quote::Candle::date) - m.daily.begin());
  for (size_t j = begin; j < end; ++j) {
    const int k = s.c.day(j);
    assert(j == begin || k > s.c.day(j - 1));
    const base::Ymd date = axis[static_cast<size_t>(k)];
    while (i < m.daily.size() && m.daily[i].date < date)
      ++i;
    const size_t first = p->points.size();
    size_t lo = first, hi = first;
    if (const auto b = m.minutes(i); b && m.daily[i].date == date) {
      const size_t last = static_cast<size_t>(slot_at(s.c.x(j)));
      for (size_t a = 0; a <= last; ++a)
        if (const float v = b.has(a) ? b.close(a) : 0.f; v > 0) {
          p->points.push_back({static_cast<uint32_t>(static_cast<size_t>(k) * kSlots + a), v});
          if (v < p->points[lo].close)
            lo = p->points.size() - 1;
          if (v > p->points[hi].close)
            hi = p->points.size() - 1;
        }
    }
    if (p->points.size() == first)
      p->points.push_back({static_cast<uint32_t>(s.c.x(j)), 1.f});
    p->anchor[static_cast<size_t>(k - p->first)] = p->points.back().close;
    p->ends.push_back(static_cast<uint32_t>(p->points.size()));
    std::array<size_t, 4> q{first, lo, hi, p->points.size() - 1};
    std::ranges::sort(q);
    for (size_t a = 0; a < q.size(); ++a)
      if (a == 0 || q[a] != q[a - 1])
        p->lod.push_back(static_cast<uint32_t>(q[a] + 1));
  }
  s.path = std::move(p);
}

// 日账单腿在连续日轴上直接落日末, 与 mix 的一腿一格同式。
Line build_line(const std::vector<base::Ymd> &axis, const LineSrc &s, const rule::Fee &fee) {
  if (axis.empty() || (!s.price && s.legs.empty()))
    return {};
  Line c;
  if (s.legs.empty()) {
    c = project(axis, levels(*s.price));
  } else {
    const LedgerLine leg(s.legs.front());
    const auto &ds = leg.b.dates;
    if (s.legs.size() == 1 && !s.price && !ds.empty() && leg.b.ret.P == static_cast<int>(ds.size())) {
      const size_t f = static_cast<size_t>(std::ranges::lower_bound(axis, ds.front()) - axis.begin());
      if (f + ds.size() <= axis.size() && axis[f + ds.size() - 1] == ds.back() && std::ranges::equal(ds, std::span(axis).subspan(f, ds.size()))) {
        c.f = static_cast<int>(f), c.l = static_cast<int>(f + ds.size() - 1);
        c.e.resize(ds.size() + 1);
        c.e[0] = 1.0;
        size_t start = ds.size();
        double buy = 0;
        for (size_t i = 0; i < ds.size(); ++i) {
          c.e[i + 1] = c.e[i] * (1.0 + leg.inc(i, fee));
          const double x = leg.buy(i);
          if (start == ds.size() && x > 0)
            start = i;
          if (i >= start)
            buy += x;
        }
        if (start < ds.size())
          c.turn = rule::per_year(buy, static_cast<double>(ds.size() - start));
        finish(c);
        return c;
      }
    }
    Mix m = mix(axis, s, fee);
    if (s.price && !m.lv.lv.empty())
      chain(m.lv, *s.price, m.lv.date.back());
    c = project(axis, m.lv);
    c.turn = m.turn;
  }
  return c;
}
// 线 c 接当日 y 于日轴第 k 日 (y 接得上日脊 ⇒ c 止于 k 之前; 外盘挂本轴, 末日并进 k 则无尾) 的尾: 锚 = 末点, 点位 = 锚 × 收 / 前收; minutes = 各有根 / 估值槽一点 (同日内形),
// 否则此刻 (末个有根 / 估值槽; 都无 = 末根) 一点. 空线 / 无前收 → 无尾
void append_tail(LineTail &o, const Line &c, size_t k, const quote::Day &y, bool minutes) {
  if (c.e.empty() || !(y.candle.ref > 0))
    return;
  if (c.l >= static_cast<int>(k)) { // 外盘本轴的末日可并进日轴的当日 (不在轴上的日并进其后首个轴日): 无尾
    assert(y.bars.axis != quote::AxisId::A);
    return;
  }
  assert(!minutes || y.bars.axis == quote::AxisId::A);
  o.k = static_cast<int>(k);
  const double a = c.e.back() / y.candle.ref;
  const quote::Bars &b = y.bars;
  const quote::SlotBits at = b.has | b.guess;
  int last = kLastSlot;
  while (y.bars.axis == quote::AxisId::A && last >= 0 && !at[static_cast<size_t>(last)]) // 别的轴的槽不在日轴格上: 此刻一点落在末格
    --last;
  if (minutes && last >= 0) {
    o.x.reserve(kSlots), o.y.reserve(kSlots), o.est.reserve(kSlots);
    for (int s = 0; s <= last; ++s)
      if (at[static_cast<size_t>(s)])
        o.x.push_back(slot_x(k, s)), o.y.push_back(a * b.cell[static_cast<size_t>(s)].close), o.est.push_back(b.guess[static_cast<size_t>(s)]);
  } else {
    o.x.push_back(slot_x(k, last >= 0 ? last : kLastSlot)), o.y.push_back(a * y.candle.close), o.est.push_back(last >= 0 && b.guess[static_cast<size_t>(last)]);
  }
  o.r = c.e.back() > 0 ? o.y.back() / c.e.back() - 1.0 : 0.0;
}

} // namespace market::gui::detail
