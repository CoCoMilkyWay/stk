#pragma once
#include "data/tape.hpp"
#include <algorithm>
#include <cmath>

namespace flow {
struct Bid {
  double best{}, bottom{}, cash{}, front{};
  int levels{};
  void add(double p, double amount) {
    if (!levels) {
      best = p;
      front = amount;
    }
    ++levels;
    bottom = p;
    cash += amount;
  }
  bool contains(double price) const { return cash > 0 && price >= bottom - .001 && price <= best + .001; }
};
struct Bucket {
  double add{}, pull{}, sell{}, below{}, largest{};
  int prints{};
};
struct Totals {
  double depth{}, front{}, sell{}, below{}, add{}, pull{}, loss{}, hit{}, impact{}, defend{}, walk{}, slide{};
  double failed{}, recover{}, dry{}, out{}, big{}, late{}, burst{}, prints{}, active{}, observations{};
  double pullFirst{}, follow{}, delayed{}, intact{}, cashHit{}, vanished{};

  // Same price band for additions and cancellations, fixed before the bucket.
  void update(const Bid &b, const Bid &now, const Bucket &f, const Bucket &prior, int slot) {
    observations++;
    depth += b.cash;
    front += b.front;
    sell += f.sell;
    below += f.below;
    add += f.add;
    pull += f.pull;
    prints += f.prints;
    big += f.largest;
    if (slot >= 9)
      late += f.sell;
    if (!b.cash)
      return;
    const double shrink = (b.cash - now.cash) / (b.cash + now.cash);
    bool lower = now.best < b.best - .001;
    loss += shrink;
    slide += lower;
    vanished += !now.cash;
    out += f.pull / (b.cash + f.pull);
    if (!f.sell && f.pull > .25 * b.cash)
      dry++;
    if (prior.sell > 0) {
      follow += f.sell > 0;
      delayed += f.add;
      recover += now.cash > b.cash && !lower;
    }
    if (!f.sell)
      return;
    active++;
    cashHit += b.cash;
    hit += f.sell / (b.cash + f.sell);
    burst += f.sell > b.front;
    walk += lower;
    intact += now.best >= b.best - .001;
    if (now.best > 0)
      impact += std::clamp((b.best - now.best) / b.best * 1e4, -100., 100.);
    defend += !lower && now.cash >= b.cash;
    failed += lower && shrink > .15;
    pullFirst += prior.pull > prior.add;
  }
};
struct Day {
  Stamp stamp;
  std::array<Totals, M> row;
};
inline fs::path path(int date) { return fs::path("cache/flow") / (std::to_string(date) + ".bin"); }
} // namespace flow
