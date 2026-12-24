#include "market/engine/quote/base/Fold.hpp"

#include <cassert>

namespace market::quote {

namespace {

// 一根 → 一格的比 (价 / 基准) + 额, 净流入 / 缺口 / 估值待填 0; 无根 → 平于 at, 额 0
void ratio(const Cell *c, double inv, double at, double *q) {
  if (c)
    q[0] = c->open * inv, q[1] = c->high * inv, q[2] = c->low * inv, q[3] = c->close * inv, q[4] = c->amount;
  else
    q[0] = q[1] = q[2] = q[3] = at, q[4] = 0;
  q[5] = q[6] = q[7] = 0;
}

// 一格 (比 × 权之和) → 一根 (× f = 1 / Σ w)
Cell weighed(const double *a, double f) {
  return {static_cast<float>(a[0] * f), static_cast<float>(a[1] * f), static_cast<float>(a[2] * f), static_cast<float>(a[3] * f), a[4]};
}

} // namespace

Fold::Fold(size_t baskets) : sw_(baskets), froze_(baskets * kCells * kQ) {}

void Fold::open(int slots) {
  assert(0 <= slots && slots <= kSlots);
  const size_t lo = (1 + static_cast<size_t>(std::min(touch_, slots_))) * kQ, hi = (1 + static_cast<size_t>(slots_)) * kQ;
  for (size_t b = 0; b < live_.size(); b += kCells * kQ) {
    double *l = live_.data() + b;
    std::fill_n(l, kQ, 0.0);
    std::fill(l + lo, l + hi, 0.0);
  }
  slots_ = touch_ = slots;
  end_ = fend_;
  std::fill(sw_.begin(), sw_.end(), 0.0);
}

void Fold::reset() {
  std::fill(froze_.begin(), froze_.end(), 0.0);
  end_ = fend_ = -1;
}

void Fold::split(const rule::Members &m, size_t threads) {
  live_.resize(froze_.size());
  const size_t n = sw_.size();
  std::vector<size_t> cum(n + 1, 0);
  for (const auto &w : m.ws)
    ++cum[w.key + 1];
  for (size_t b = 0; b < n; ++b)
    cum[b + 1] += cum[b];
  std::vector<size_t> cut(threads, n);
  for (size_t t = 1; t < threads; ++t)
    cut[t - 1] = static_cast<size_t>(std::ranges::lower_bound(cum, cum[n] * t / threads) - cum.begin());
  shards_.resize(threads);
  for (uint32_t k = 0; k < m.size(); ++k) {
    size_t t = 0;
    for (uint32_t i = m.at[k]; i < m.at[k + 1];) {
      while (m.ws[i].key >= cut[t])
        ++t;
      const uint32_t lo = i++;
      while (i < m.at[k + 1] && m.ws[i].key < cut[t])
        ++i;
      shards_[t].slices.push_back({k, lo, i});
    }
  }
  carry_.resize(m.size());
  next_.resize(m.size());
}

bool Fold::update(base::exec::ForkJoin &ex, const rule::Members &m, std::span<const Update> legs, int slots) {
  const int last = end_;
  bool all = shards_.empty();
  if (shards_.empty())
    split(m, static_cast<size_t>(ex.threads()));
  assert(legs.size() == m.size() && carry_.size() == legs.size());
  for (size_t k = 0; k < legs.size(); ++k) {
    const auto &[g, freeze, touched] = legs[k];
    const Carry &c = carry_[k];
    if (c.at && (touched < c.at || freeze < c.at || g.base != c.base)) {
      all = true;
      reset();
      std::ranges::fill(carry_, Carry{});
      break;
    }
  }
  open(slots);
  ex.tasks(static_cast<int>(shards_.size()), [&](int ti, int) {
    Shard &s = shards_[static_cast<size_t>(ti)];
    int end = end_, fend = fend_, touch = slots;
    for (const auto &[k, lo, hi] : s.slices) {
      const Update &u = legs[k];
      Carry c = carry_[k];
      if (u.leg.base > 0) {
        touch = std::min(touch, u.freeze);
        scatter(u.leg, std::span(m.ws).subspan(lo, hi - lo), true, u.freeze, c, end, fend);
      } else
        c = {};
      if (lo == m.at[k]) // 首键所在段独写该成员的接续
        next_[k] = c;
    }
    s.end = end, s.fend = fend, s.touch = touch;
  });
  carry_.swap(next_);
  for (const Shard &s : shards_)
    end_ = std::max(end_, s.end), fend_ = std::max(fend_, s.fend), touch_ = std::min(touch_, s.touch);
  return all || last != end_;
}

void Fold::day(const rule::Members &m, std::span<const Leg> legs, base::Ymd d, std::span<Day> out) {
  assert(legs.size() == m.size() && shards_.empty());
  const int w = static_cast<int>(std::clamp<size_t>(kCache / (std::max<size_t>(sw_.size(), 1) * kQ * sizeof(double)), 1, kSlots));
  reset();
  open(kSlots);
  carry_.assign(m.size(), Carry{});
  for (int lo = 0; lo < kSlots; lo += w) {
    slots_ = std::min(lo + w, kSlots);
    for (size_t k = 0; k < m.size(); ++k)
      if (legs[k].base > 0)
        scatter(legs[k], m.of(k), lo == 0, slots_, carry_[k], end_, fend_);
  }
  assert(out.size() == sw_.size());
  for (size_t b = 0; b < out.size(); ++b)
    finish(b, d, 1.0, out[b]);
}

void Fold::scatter(const Leg &g, std::span<const rule::Members::Weight> ws, bool daily, int freeze, Carry &k, int &end, int &fend) {
  std::array<double, kCells * kQ> r;
  const int from = k.at;
  const float base = g.base;
  assert(g.bars.slots() == kSlots);
  assert(base > 0 && (!k.at || k.base == base));
  assert(k.at <= freeze && freeze <= slots_);
  if (k.at == 0)
    k = {base, 0, 0, 1, base};
  const double inv = 1.0 / base;
  if (daily) {
    ratio(g.day, inv, 1, r.data());
    r[6] = g.day != nullptr;
  }
  double c = k.c, price = k.price;
  int dir = k.dir;
  for (int s = k.at; s < slots_; ++s) {
    if (s == freeze)
      k = {base, freeze, dir, c, price};
    const size_t j = static_cast<size_t>(s);
    const bool gs = g.bars.guess(j);
    const bool has = g.bars.has(j) || gs;
    const Cell b = has ? g.bars.cell(j) : Cell{};
    double *q = r.data() + (1 + j) * kQ;
    ratio(has ? &b : nullptr, inv, c, q);
    q[6] = g.bars.hole(j) && !gs, q[7] = gs;
    if (has) {
      c = q[3], end = std::max(end, s);
      if (s < freeze)
        fend = std::max(fend, s);
    }
    if (has && !gs) {
      dir = tick_dir(b.close, price, dir);
      q[5] = dir * b.amount, price = b.close;
    }
  }
  if (freeze == slots_)
    k = {base, freeze, dir, c, price};
  // 一格两组连续四量: 价格乘权, 额 / 流 / 缺口 / 估值直加。
  const size_t a = (1 + static_cast<size_t>(from)) * kQ, z = (1 + static_cast<size_t>(freeze)) * kQ, e = (1 + static_cast<size_t>(slots_)) * kQ;
  for (const rule::Members::Weight &w : ws) {
    const double ww = w.w;
    const size_t o = static_cast<size_t>(w.key) * kCells * kQ;
    const auto at = [&](std::vector<double> &acc, size_t i0, size_t i1) {
      double *x = acc.data() + o;
      for (size_t i = i0; i < i1; i += kQ) {
        for (size_t j = 0; j < 4; ++j)
          x[i + j] += r[i + j] * ww;
        for (size_t j = 4; j < kQ; ++j)
          x[i + j] += r[i + j];
      }
    };
    if (daily) {
      sw_[w.key] += w.w;
      at(live_.empty() ? froze_ : live_, 0, kQ);
    }
    at(froze_, a, z);
    if (z < e)
      at(live_, z, e);
  }
}

void Fold::finish(size_t b, base::Ymd d, double level, Day &o) const {
  const double *f = froze_.data() + b * kCells * kQ, *l = live_.empty() ? f : live_.data() + b * kCells * kQ;
  if (!(sw_[b] > 0 && l[6] > 0)) {
    o.candle.date = 0;
    return;
  }
  assert(level > 0);
  const double w = 1.0 / sw_[b];
  const auto price = [&](const double *q) {
    const Cell c = weighed(q, w);
    return level == 1.0 ? c : scaled(c, level);
  };
  o.candle = {price(l), d, static_cast<float>(level)};
  o.call = !(l[4] > 0);
  o.bars.clear();
  for (int s = 0; s <= end_; ++s) {
    const size_t i = static_cast<size_t>(s), j = (1 + i) * kQ;
    double sum[kQ];
    const double *q = f + j;
    if (s >= touch_) {
      for (size_t a = 0; a < kQ; ++a)
        sum[a] = q[a] + l[j + a];
      q = sum;
    }
    if (q[6] > 0) {
      o.bars.hole.set(i);
      continue;
    }
    o.bars.cell[i] = price(q);
    if (q[7] > 0)
      o.bars.hole.set(i), o.bars.guess.set(i);
    else
      o.bars.has.set(i), o.bars.net[i] = q[5];
  }
  o.candle.flow = day_flow(o.bars);
}

} // namespace market::quote
