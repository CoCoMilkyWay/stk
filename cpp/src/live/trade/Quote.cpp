#include "live/trade/Quote.hpp"

#include "lib/rule/Sec.hpp"
#include "lib/rule/Sweep.hpp"

#include <algorithm>

namespace live {

namespace {

double reach(const std::vector<Level> &side, double notional) {
  double spent = 0;
  for (const Level &l : side) {
    spent += l.price * l.volume;
    if (spent >= notional - 1e-6)
      return l.price;
  }
  return side.back().price;
}

// 吃 notional 元 (lib/rule/Sweep.hpp 吃单核, 与成本模型的目标样本同一份): {均价 (一股没吃到 → 无), 5 档吃满}
std::pair<std::optional<double>, bool> eat(const std::vector<Level> &side, double notional) {
  const rule::Swept o = rule::sweep(static_cast<int>(side.size()), [&](int i, double &p, double &q) { p = side[static_cast<size_t>(i)].price, q = side[static_cast<size_t>(i)].volume; }, notional);
  return {o.price > 0 ? std::optional<double>(o.price) : std::nullopt, o.left <= 1e-6};
}

} // namespace

Quote quote_of(const data::api::sina::Quote &q) {
  Quote o{.sym = q.sym,
          .date = q.date,
          .sec = q.sec,
          .price = q.price > 0 ? q.price : q.last_close,
          .last_close = q.last_close,
          .open = q.open,
          .high = q.high,
          .low = q.low,
          .volume = q.volume};
  for (int i = 0; i < data::api::sina::kLevels; ++i) {
    if (q.ask[i] > 0 && q.ask_volume[i] > 0)
      o.book[kBuy].push_back({q.ask[i], q.ask_volume[i]});
    if (q.bid[i] > 0 && q.bid_volume[i] > 0)
      o.book[kSell].push_back({q.bid[i], q.bid_volume[i]});
  }
  return o;
}

bool auction(const Quote &q) {
  const auto &ask = q.book[kBuy], &bid = q.book[kSell];
  return !ask.empty() && !bid.empty() && ask[0].price <= bid[0].price;
}

std::optional<double> ref(const Quote &q) { return q.price > 0 ? std::optional<double>(q.price) : std::nullopt; }

std::optional<double> order_price(const Quote &q, int s, PriceMode mode, double notional) {
  const bool opp = mode != PriceMode::Own, sweep = mode == PriceMode::Sweep;
  const double pct = mode == PriceMode::Opp1 ? 1 : 0;
  const auto &side = q.book[opp ? s : -s];
  if (side.empty())
    return std::nullopt;
  return (sweep && !auction(q) ? reach(side, notional) : side[0].price) * (1 + s * pct / 100);
}

int64_t shares_of(std::string_view code, int s, double yuan, double price) {
  const auto [first, step] = rule::kBoardDefs[rule::board_of(code)].lot;
  const int64_t n = static_cast<int64_t>(yuan / price) / step * step;
  return s == kSell ? std::max(n, first) : n;
}

std::pair<std::optional<double>, bool> cost(const Quote &q, int s, double notional) {
  const auto r = ref(q);
  if (!r || auction(q))
    return {std::nullopt, false};
  const auto [mean, full] = eat(q.book[s], notional);
  return {mean ? std::optional<double>(s * (*mean - *r) / *r * notional) : std::nullopt, full};
}

Slips slips(const Quote &q, double r) {
  Slips out;
  for (const int s : kSides) {
    for (size_t i = 0; i < kNotionals.size(); ++i) {
      const double n = kNotionals[i];
      const auto [mean, full] = eat(q.book[s], n);
      Slip &x = out[s][i];
      x.full = full;
      if (!mean)
        continue;
      const double rel = s * (*mean - r) / r;
      x.price = mean;
      x.pct = rel * 1e4;
      x.cost = rel * n;
    }
  }
  return out;
}

} // namespace live
