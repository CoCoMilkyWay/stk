#include "live/engine/trade/Quote.hpp"

#include "lib/rule/Sec.hpp"
#include "lib/rule/Sweep.hpp"

#include <algorithm>

namespace live {

namespace {

double reach(std::span<const Level> side, double notional) {
  double spent = 0;
  for (const Level &l : side) {
    spent += l.price * l.volume;
    if (spent >= notional - 1e-6)
      return l.price;
  }
  return side.back().price;
}

} // namespace

Quote quote_of(const data::api::sina::Quote &q) {
  Quote o{.sec = q.sec, .price = q.price > 0 ? q.price : q.last_close, .last_close = q.last_close};
  const auto side = [&](int s, const auto &price, const auto &volume) {
    for (int i = 0; i < data::api::sina::kLevels; ++i)
      if (price[i] > 0 && volume[i] > 0)
        o.levels[s][o.count[s]++] = {price[i], volume[i]};
  };
  side(kBuy, q.ask, q.ask_volume);
  side(kSell, q.bid, q.bid_volume);
  return o;
}

bool auction(const Quote &q) {
  const auto ask = q.book(kBuy), bid = q.book(kSell);
  return !ask.empty() && !bid.empty() && ask[0].price <= bid[0].price;
}

std::optional<double> ref(const Quote &q) { return q.price > 0 ? std::optional<double>(q.price) : std::nullopt; }

std::optional<double> order_price(const Quote &q, int s, PriceMode mode, double notional) {
  const bool opp = mode != PriceMode::Own, sweep = mode == PriceMode::Sweep;
  const double pct = mode == PriceMode::Opp1 ? 1 : 0;
  const auto side = q.book(opp ? s : -s);
  if (side.empty())
    return std::nullopt;
  return (sweep && !auction(q) ? reach(side, notional) : side[0].price) * (1 + s * pct / 100);
}

int64_t shares_of(std::string_view code, int s, double yuan, double price) {
  const auto [first, step] = rule::kBoardDefs[rule::board_of(code)].lot;
  const int64_t n = static_cast<int64_t>(yuan / price) / step * step;
  return s == kSell ? std::max(n, first) : n;
}

std::optional<Slip> slip(const Quote &q, int s, double notional) {
  if (!ref(q) || auction(q))
    return std::nullopt;
  const auto side = q.book(s);
  const rule::Swept o = rule::sweep(static_cast<int>(side.size()), [&](int i, double &p, double &v) {
    const Level &l = side[static_cast<size_t>(i)];
    p = l.price, v = l.volume; }, notional);
  if (!o.price)
    return std::nullopt;
  const double rel = s * (o.price - q.price) / q.price;
  return Slip{o.price, rel * 1e4, rel * notional, o.left <= 1e-6};
}

} // namespace live
