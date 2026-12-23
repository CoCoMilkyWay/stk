#include "market/quote/base/Quote.hpp"

#include "data/api/Sina.hpp"
#include "features/pool/Select.hpp"      // pool::next_day
#include "market/quote/base/Account.hpp"
#include "market/quote/base/Foreign.hpp" // ForeignClocks / ForeignView: 外盘本键的两件

#include <algorithm>
#include <cassert>

namespace market::quote {

base::Ymd Calendar::next(base::Ymd d) const { return features::pool::next_day(days, d); }

base::Ymd Calendar::prev(base::Ymd d) const {
  const size_t k = base::lower(days, d);
  assert(k > 0 && "交易日历缺前一交易日");
  return days[k - 1];
}

size_t Series::find(base::Ymd d) const { return find_key(daily, d, &Candle::date); }

size_t Source::find(base::Ymd d) const {
  if (joined() && today->candle.date == d)
    return daily().size();
  const size_t i = find_key(daily(), d, &Candle::date);
  return i < daily().size() ? i : size();
}

MinuteView Source::minutes(size_t i) const {
  if (i < daily().size())
    return history->minutes(i);
  if (i != daily().size() || !joined())
    return {};
  const Bars &b = today->bars;
  return b.has.any() || b.guess.any() ? MinuteView{.live = &b} : MinuteView{};
}

double Source::adj(size_t i) const {
  assert(i < size());
  if (!history)
    return 1.0;
  if (i < daily().size())
    return history->factor(i);
  const float ref = today->candle.ref;
  return history->factor(i - 1) * (ref > 0 ? daily().back().close / ref : 1.f);
}

Flow Source::flow_of(base::Ymd d, bool ends) const {
  const size_t i = find(d);
  return i < size() ? candle(i).flow.of(ends) : Flow{};
}

const data::api::sina::Quote *StockLive::quote(uint32_t id) const { return id < quotes.size() ? quotes[id].get() : nullptr; }

RouteCell RouteStatus::col(int l) const {
  RouteCell o;
  for (const RouteRow &r : rows) {
    const RouteCell &c = r.cells[static_cast<size_t>(l)];
    o.has = o.has || c.has, o.n += c.n, o.got += c.got, o.lack += c.lack, o.fail += c.fail;
  }
  return o;
}

RouteCell RouteStatus::sum() const {
  RouteCell o;
  for (int l = 0; l < kRouteCols; ++l) {
    const RouteCell c = col(l);
    o.has = o.has || c.has, o.n += c.n, o.got += c.got, o.lack += c.lack, o.fail += c.fail;
  }
  return o;
}

bool RouteStatus::stalled() const { return std::chrono::steady_clock::now() - oldest > std::chrono::seconds(stall); }

bool Frame::covers(Ref r, Depth depth) const {
  assert(r.ok());
  if (!view)
    return !lack.empty();
  const auto &s = view->at(r);
  return view->tape[r.kind] && (!s || s->depth >= depth);
}

Source Frame::of(Ref r) const {
  assert(r.ok());
  Source o{.ref = r, .history = view ? view->at(r) : nullptr, .today = row_at(live.days[r.kind], r.key)};
  if (r.is(kAccount)) {
    assert(r.key == 0);
    o.past.account = view ? view->extra.account : nullptr, o.now.account = live.account;
    if (o.past.account)
      o.equity = o.joined() ? live.net : o.past.account->nav;
  } else if (r.is(kForeign)) {
    assert(r.key < kForeigns);
    if (view && view->extra.foreign)
      o.past.foreign = view->extra.foreign->s[r.key];
    if (live.raw)
      o.now.foreign = live.raw->now(r.key);
  }
  return o;
}

Recent recent_of(std::span<const Mark> m) {
  Recent r;
  const size_t n = m.size();
  if (n >= 1 && m[0].ref > 0)
    r.chg = m[0].close / m[0].ref - 1.0;
  if (n >= kMarks && std::all_of(m.begin(), m.begin() + kMarks - 1, [](const Mark &x) { return x.ref > 0; })) {
    double c = m[0].close, f = 1; // f = 第 i 日收折到最新一日口径的前复权比 (前收链)
    for (size_t i = 1; i < kMarks; ++i) {
      f *= m[i - 1].ref / m[i].close;
      c += m[i].close * f;
    }
    r.ma5 = m[0].close / (c / kMarks) - 1.0;
  }
  return r;
}

Recent recent_of(const Source &src) {
  Mark m[kMarks];
  size_t n = 0;
  for (size_t i = src.size(); i-- > 0 && n < kMarks;)
    m[n++] = {src.candle(i).close, src.candle(i).ref};
  return recent_of({m, n});
}

} // namespace market::quote
