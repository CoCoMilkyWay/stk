#include "market/engine/quote/base/Bars.hpp"

#include "features/engine/schema/Schema.hpp" // FeatureFloat

#include <cassert>
#include <cmath>
#include <memory>
#include <vector>

namespace market::quote {

namespace {

constexpr double kQMax = 65534, kAmount = 2048, kNet = 32767;

// 个股存价落成 f16 (库段本就是, 逐位不变) / f16 在 x 处的步长
float f16(float v) { return static_cast<float>(static_cast<features::FeatureFloat>(v)); }
float ulp16(float x) {
  int e = 0;
  std::frexp(x, &e);
  return std::ldexp(1.f, std::max(e - 11, -24));
}

// 一槽的额格 → 额 (查表)
double amount_of(uint16_t a) {
  static const std::vector<double> t = [] {
    std::vector<double> v(65536);
    for (size_t q = 0; q < v.size(); ++q)
      v[q] = std::expm1(static_cast<double>(q) / kAmount);
    return v;
  }();
  return t[a];
}

} // namespace

Scale pack(const Bars &b, std::span<const double> net, bool half, std::span<Slot> m) {
  const size_t N = static_cast<size_t>(b.slots());
  assert(net.size() == N && m.size() == N);
  const auto price = [half](float v) { return half ? f16(v) : v; };
  float lo = INFINITY, hi = -INFINITY;
  for (size_t s = 0; s < N; ++s)
    if (b.has[s])
      for (const float v : {b.cell[s].open, b.cell[s].high, b.cell[s].low, b.cell[s].close})
        lo = std::min(lo, price(v)), hi = std::max(hi, price(v));
  float step = half ? ulp16(lo) : static_cast<float>((hi - lo) / kQMax);
  while (half && (hi - lo) / step > kQMax)
    step *= 2;
  const auto q = [&](float v) { return static_cast<uint16_t>(step > 0 ? std::clamp(std::lround((price(v) - lo) / step), 0L, static_cast<long>(kQMax)) : 0L); };
  for (size_t s = 0; s < N; ++s) {
    if (!b.has[s]) {
      m[s] = {0, 0, 0, kNoBar, 0, 0};
      continue;
    }
    const Cell &c = b.cell[s];
    const long a = std::lround(std::log1p(std::max(c.amount, 0.0)) * kAmount), n = c.amount > 0 ? std::lround(net[s] / c.amount * kNet) : 0L;
    m[s] = {q(c.open), q(c.high), q(c.low), q(c.close), static_cast<uint16_t>(std::clamp(a, 0L, 65535L)), static_cast<int16_t>(std::clamp(n, -32767L, 32767L))};
  }
  return {lo, step};
}

double unpack_amount(const Slot &x) {
  assert(x.c != kNoBar);
  return amount_of(x.a);
}

Cell unpack(const Slot &x, Scale k, double a) {
  return {k.price(x.o, a), k.price(x.h, a), k.price(x.l, a), k.price(x.c, a), unpack_amount(x)};
}

double unpack_net(const Slot &x) { return x.n / kNet * unpack_amount(x); }

void guess_holes(Bars &b, float open, float ref) {
  b.guess.reset();
  if (b.hole.none())
    return;
  float pa = open > 0 ? open : ref; // 段前末收 (点 l = 槽 l − 1 收; 点 0 = 今开)
  const int N = b.slots();
  for (int s = 0; s < N;) {
    const size_t i = static_cast<size_t>(s);
    if (!b.hole[i]) {
      if (b.has[i])
        pa = b.cell[i].close;
      ++s;
      continue;
    }
    int h = s; // 段 [s, h]
    while (h + 1 < N && b.hole[static_cast<size_t>(h + 1)])
      ++h;
    int e = h + 1; // 段后首根 (槽 t 收 = 点 t + 1)
    while (e < N && !b.has[static_cast<size_t>(e)])
      ++e;
    if (pa > 0)
      for (int t = s; t <= h; ++t) {
        const float p = e < N ? pa + (b.cell[static_cast<size_t>(e)].close - pa) * static_cast<float>(t + 1 - s) / static_cast<float>(e + 1 - s) : pa;
        b.cell[static_cast<size_t>(t)] = {p, p, p, p, 0};
        b.guess.set(static_cast<size_t>(t));
      }
    s = h + 1;
  }
}

bool Day::operator==(const Day &b) const {
  const Bars &x = bars, &y = b.bars;
  if (candle != b.candle || prev != b.prev || call != b.call || auction != b.auction || x.axis != y.axis || x.has != y.has || x.hole != y.hole || x.guess != y.guess)
    return false;
  const SlotBits on = x.has | x.guess;
  for (size_t s = 0; s < static_cast<size_t>(x.slots()); ++s)
    if (on[s] && (x.cell[s] != y.cell[s] || x.net[s] != y.net[s]))
      return false;
  return true;
}

std::shared_ptr<const Day> keep_day(const std::shared_ptr<const Day> &was, const Day &now) {
  return was && *was == now ? was : std::make_shared<const Day>(now);
}

namespace {
DayFlow summary(const Bars &b, std::span<const double> net, double n, double a) {
  DayFlow o{static_cast<float>(n), static_cast<float>(a), static_cast<float>(net.front()) + static_cast<float>(net.back())};
  for (const size_t s : {size_t{0}, b.cell.size() - 1})
    if (b.has[s])
      o.edge_amount += static_cast<float>(b.cell[s].amount);
  return o;
}
} // namespace

DayFlow TickFlow::update(const Bars &b, float base, std::span<double> out, int split, int changed_end) {
  const int stop = std::max({split, end, changed_end});
  assert(out.size() == kSlots && b.slots() == kSlots && at <= split && stop <= kSlots);
  if (!at)
    price = base;
  const auto advance = [&](TickFlow &f, int to) {
    for (; f.at < to; ++f.at) {
      const size_t s = static_cast<size_t>(f.at);
      if (!b.has[s]) {
        out[s] = 0;
        continue;
      }
      const Cell &c = b.cell[s];
      f.end = f.at + 1;
      if (base > 0)
        f.dir = tick_dir(c.close, f.price, f.dir), f.price = c.close;
      out[s] = f.dir * c.amount;
      f.net += out[s], f.amount += c.amount;
    }
  };
  advance(*this, split);
  TickFlow total = *this;
  total.end = split;
  advance(total, stop);
  end = total.end;
  return summary(b, out, total.net, total.amount);
}

DayFlow day_flow(const Bars &b) {
  double n = 0, a = 0;
  for (size_t s = 0; s < b.cell.size(); ++s)
    if (b.has[s])
      n += b.net[s], a += b.cell[s].amount;
  return summary(b, b.net, n, a);
}

} // namespace market::quote
