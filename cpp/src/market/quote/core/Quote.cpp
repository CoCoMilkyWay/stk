#include "market/quote/core/Quote.hpp"

#include "data/api/Sina.hpp"
#include "features/pool/Select.hpp"      // pool::next_day
#include "market/quote/core/Foreign.hpp" // ForeignClocks / ForeignView: 外盘本键的两件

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

float Series::close(size_t i, int s) const {
  assert(has(i));
  const Mins &m = mins[i];
  const Slot &x = m.p[static_cast<size_t>(s)];
  return x.c == kNoBar ? 0.f : unpack(x, m.k, m.a).close;
}

bool Series::bar(size_t i, int s, Cell &c) const {
  assert(has(i));
  const Mins &m = mins[i];
  const Slot &x = m.p[static_cast<size_t>(s)];
  if (x.c == kNoBar)
    return false;
  c = unpack(x, m.k, m.a);
  return true;
}

bool Series::Mins::bars(Bars &b) const {
  if (p)
    return unpack(p, axis, k, a, b);
  b.axis == axis ? b.clear() : b.on(axis);
  return false;
}

bool Series::bars(size_t i, Bars &b) const {
  assert(minute && i < daily.size());
  return mins[i].bars(b);
}

size_t Source::find(base::Ymd d) const {
  if (const size_t i = find_key(daily, d, &Candle::date); i < daily.size())
    return i;
  return joined && today->candle.date == d ? daily.size() : size();
}

bool Source::bars(size_t i, Bars &b) const {
  if (i >= size())
    return false;
  if (i == daily.size()) {
    b = today->bars;
    return (b.has | b.guess).any();
  }
  if (se && se->minute)
    return se->bars(i, b);
  return i + tail.size() >= daily.size() && tail[i + tail.size() - daily.size()].bars(b);
}

double Source::adj(size_t i) const {
  assert(i < size());
  if (se && i < daily.size())
    return se->adj[i];
  size_t k = se ? daily.size() - 1 : 0;
  double f = se ? se->adj[k] : 1.0;
  for (; k < i; ++k)
    if (const Candle &c = candle(k + 1); c.ref > 0)
      f *= candle(k).close / c.ref;
  return f;
}

Flow Source::flow_of(base::Ymd d, bool ends) const {
  const size_t i = find(d);
  return i < size() ? candle(i).flow.of(ends) : Flow{};
}

size_t Tails::find(uint32_t key) const { return find_key(ids, key); }

const Series *Tape::line(uint32_t key) const {
  const size_t k = find(key);
  return k < keys.size() ? list[k].get() : nullptr;
}

const Series *PriceView::series(Ref r) const {
  assert(r.ok() && lack.empty());
  return tape[r.kind]->line(r.key);
}

const Day *Today::at(Ref r) const {
  assert(r.ok());
  const Days *x = days[r.kind].get();
  return x && r.key < x->size() ? (*x)[r.key].get() : nullptr;
}

const data::api::sina::Quote *Today::quote(uint32_t id) const { return quotes && id < quotes->size() ? (*quotes)[id].get() : nullptr; }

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

bool Frame::covers(Ref r, bool minute) const {
  assert(r.ok());
  if (!view)
    return !lack.empty();
  const Tape &t = *view->tape[r.kind];
  const size_t k = t.find(r.key);
  return k < t.keys.size() && (!t.list[k] || !minute || t.list[k]->minute);
}

Source Frame::of(Ref r) const {
  assert(r.ok());
  Source o{.ref = r};
  if (const Days *x = live ? live->days[r.kind].get() : nullptr; x && r.key < x->size())
    o.today = (*x)[r.key];
  base::Ymd through = 0; // 日线所覆盖的末日
  if (view) {
    const Tape &t = *view->tape[r.kind];
    if (const size_t k = t.find(r.key); k < t.keys.size() && t.list[k])
      o.se = t.list[k], o.daily = o.se->daily, through = o.se->through;
    if (const Tails *tl = r.kind < kMarkets ? view->tails[r.kind].get() : nullptr)
      if (const size_t k = tl->find(r.key); k < tl->ids.size()) {
        o.tails = view->tails[r.kind];
        if (!o.se)
          o.daily = tl->daily[k], through = tl->through;
        o.tail = tl->mins[k];
        assert(o.tail.size() <= o.daily.size() && o.daily.back().date == tl->daily[k].back().date && "日脊末段须与全史同尾");
      }
  }
  if (r.is(kAccount))
    o.past.account = view ? view->extra.account : nullptr, o.now.account = live ? live->extra.account : nullptr;
  if (r.is(kForeign)) {
    const ForeignClocks *clocks = view ? view->extra.foreign.get() : nullptr;
    const ForeignView *raw = live ? live->extra.foreign.get() : nullptr;
    o.past.foreign = clocks ? clocks->s[r.key] : nullptr, o.now.foreign = raw ? raw->now(r.key) : nullptr;
  }
  o.joined = o.today && (o.daily.empty() || o.today->prev == through);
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
