#include "live/trade/Board.hpp"

#include "live/broker/Base.hpp"

#include <algorithm>
#include <cmath>

namespace live::board {

namespace {

std::optional<double> pct(double x, double den) {
  return den ? std::optional<double>(x / den * 100) : std::nullopt;
}

void depth(Row &r) {
  for (const int s : kSides)
    for (size_t i = 0; i < kNotionals.size(); ++i)
      r.slips[s][i] = slip(*r.quote, s, kNotionals[i]);
}

void hold(Row &r, const Position &h) {
  const double price = r.quote->price, d = (price - h.price) * static_cast<double>(h.balance);
  r.balance = h.balance;
  r.market_value = h.market_value + d;
  r.pnl = h.pnl + d;
  if (h.cost > 0)
    r.pnl_pct = (price / h.cost - 1) * 100;
  if (h.financed)
    r.margin_value = static_cast<double>(*h.financed) * price;
  r.sellable_value = static_cast<double>(h.available) * price;
  depth(r);
}

void today(Row &r, const Traded *f) {
  const double bal = static_cast<double>(r.balance);
  const double traded = f ? static_cast<double>(f->qty[kBuy] - f->qty[kSell]) : 0;
  const double bought = f ? f->amount[kBuy] : 0, sold = f ? f->amount[kSell] : 0;
  const double base = (bal - traded) * r.quote->last_close;
  r.day_pnl = bal * r.quote->price - base - (bought - sold);
  r.day_pnl_pct = pct(*r.day_pnl, base + bought);
}

double cents(double x) { return std::round(x * 100) / 100; }

} // namespace

std::optional<Frame> view(const Snapshot &s, const Quotes &quotes) {
  Frame fr;
  fr.rows.reserve(s.positions.list.size() + s.fills.by_code.list.size());
  const Position *top = nullptr;
  double held = 0;
  Grid<double> num, den;
  const auto append = [&](const Sec &sec, const Position *h, const Traded *f) {
    const auto q = quotes.find(sec.code);
    if (q == quotes.end())
      return false;
    Row &r = fr.rows.emplace_back();
    r.code = sec.code, r.name = sec.name, r.closed = !h, r.quote = &q->second;
    if (h) {
      hold(r, *h);
      fr.market_value += *r.market_value;
      fr.pnl += *r.pnl;
      for (const int side : kSides)
        for (size_t i = 0; i < kNotionals.size(); ++i)
          if (const auto &x = r.slips[side][i]) {
            num[side][i] += x->pct * *r.market_value;
            den[side][i] += *r.market_value;
          }
    }
    if (!h || synced(*h, f)) {
      today(r, f);
      fr.day_pnl += *r.day_pnl;
    } else
      fr.synced = false;
    return true;
  };
  for (const Position &h : s.positions.list) {
    held += h.market_value;
    if (!top || h.position_pct.value_or(0) > top->position_pct.value_or(0))
      top = &h;
    if (h.balance <= 0)
      continue;
    const Traded *f = s.fills.by_code.find(h.code);
    if (f)
      need(h.exch == f->exch, "%s %s 成交与持仓的市场不一致 (持仓 %s, 成交 %s)", h.code.c_str(), h.name.c_str(), rule::kExchDefs[h.exch].name, rule::kExchDefs[f->exch].name);
    if (!append(h, &h, f))
      return std::nullopt;
  }
  for (const Traded &f : s.fills.by_code.list)
    if (s.balance(f.code) <= 0 && !append(f, nullptr, &f))
      return std::nullopt;

  if (top && top->position_pct.value_or(0)) {
    const double base = top->market_value / *top->position_pct * 100 + fr.market_value - held;
    for (Row &r : fr.rows)
      if (r.market_value) {
        r.position_pct = pct(*r.market_value, base);
        fr.top = std::max(fr.top, r.position_pct.value_or(0));
      }
  }
  for (const int side : kSides)
    for (size_t i = 0; i < kNotionals.size(); ++i)
      if (den[side][i])
        fr.slips[side][i] = num[side][i] / den[side][i];
  fr.market_value = cents(fr.market_value);
  fr.pnl = cents(fr.pnl);
  fr.day_pnl = cents(fr.day_pnl);
  if (fr.synced)
    fr.day_pnl_pct = pct(fr.day_pnl, s.account.cash + fr.market_value - s.account.debt - fr.day_pnl);
  return fr;
}

Row candidate(const std::string &code, const std::string &name, const Quote *q) {
  Row r{.code = code, .name = name, .quote = q};
  if (q) {
    if (q->last_close > 0)
      r.day_pnl_pct = (q->price / q->last_close - 1) * 100;
    depth(r);
  }
  return r;
}

} // namespace live::board
