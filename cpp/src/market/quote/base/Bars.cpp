#include "market/quote/base/Bars.hpp"

#include "features/schema/Levels.hpp" // FeatureFloat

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

Cell unpack(const Slot &x, Scale k, double a) {
  assert(x.c != kNoBar);
  const auto price = [&](uint16_t q) { return static_cast<float>((k.lo + static_cast<float>(q) * k.step) * a); };
  return {price(x.o), price(x.h), price(x.l), price(x.c), amount_of(x.a)};
}

double unpack_net(const Slot &x) {
  assert(x.c != kNoBar);
  return x.n / kNet * amount_of(x.a);
}

bool unpack(const Slot *m, AxisId ax, Scale k, double a, Bars &b, int lo, int hi) {
  if (b.axis != ax || b.slots() != axis_def(ax).slots)
    b.on(ax);
  if (hi < 0)
    hi = b.slots();
  assert(0 <= lo && lo <= hi && hi <= b.slots());
  b.has.reset(), b.hole.reset(), b.guess.reset();
  for (size_t s = static_cast<size_t>(lo); s < static_cast<size_t>(hi); ++s)
    if (const Slot &x = m[s]; x.c != kNoBar)
      b.cell[s] = unpack(x, k, a), b.net[s] = unpack_net(x), b.has.set(s);
    else
      b.net[s] = 0;
  return b.has.any();
}

void guess_holes(Bars &b, float open, float ref) {
  b.guess.reset();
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

void net_flow(const Bars &b, float base, std::span<double> net) {
  assert(net.size() == static_cast<size_t>(b.slots()));
  std::ranges::fill(net, 0.0);
  if (!(base > 0))
    return;
  double price = base;
  int dir = 0;
  for (size_t s = 0; s < net.size(); ++s)
    if (b.has[s]) {
      const Cell &c = b.cell[s];
      dir = tick_dir(c.close, price, dir);
      net[s] = dir * c.amount, price = c.close;
    }
}

std::shared_ptr<const Day> keep_day(const std::shared_ptr<const Day> &was, const Day &now) {
  const auto same = [](const Day &a, const Day &b) { // 两日同值 (无根的格不比)
    const Bars &x = a.bars, &y = b.bars;
    if (!(a.candle == b.candle) || a.prev != b.prev || a.call != b.call || !(a.auction == b.auction) || x.axis != y.axis || x.has != y.has || x.hole != y.hole || x.guess != y.guess)
      return false;
    const SlotBits on = x.has | x.guess;
    for (size_t s = 0; s < static_cast<size_t>(x.slots()); ++s)
      if (on[s] && (!(x.cell[s] == y.cell[s]) || x.net[s] != y.net[s]))
        return false;
    return true;
  };
  return was && same(*was, now) ? was : std::make_shared<const Day>(now);
}

DayFlow day_flow(const Bars &b, std::span<const double> net) {
  assert(net.size() == static_cast<size_t>(b.slots()));
  double n = 0, a = 0;
  for (size_t s = 0; s < net.size(); ++s)
    if (b.has[s])
      n += net[s], a += b.cell[s].amount;
  DayFlow o{static_cast<float>(n), static_cast<float>(a), 0, 0};
  for (const size_t s : {size_t{0}, net.size() - 1})
    if (b.has[s])
      o.edge_net += static_cast<float>(net[s]), o.edge_amount += static_cast<float>(b.cell[s].amount);
  return o;
}

} // namespace market::quote
