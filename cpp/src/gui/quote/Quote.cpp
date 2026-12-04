#include "gui/quote/Quote.hpp"

#include "api/sina/client.hpp"
#include "features/Panel/PoolSelect.hpp" // pool::next_day

#include <algorithm>
#include <cassert>
#include <iterator>

namespace GUI::Quote {

misc::Ymd Calendar::next(misc::Ymd d) const { return pool::next_day(days, d); }

misc::Ymd Calendar::prev(misc::Ymd d) const {
  const auto it = std::ranges::lower_bound(days, d);
  assert(it != days.begin() && "交易日历缺前一交易日");
  return *std::prev(it);
}

size_t Series::find(misc::Ymd d) const {
  const auto it = std::ranges::lower_bound(daily, d, {}, &Candle::date);
  return it != daily.end() && it->date == d ? static_cast<size_t>(it - daily.begin()) : daily.size();
}

float Series::close(size_t i, int s) const {
  assert(has(i));
  const Mins &m = mins[i];
  const Slot &x = m.p->s[static_cast<size_t>(s)];
  return x.c == kNoBar ? 0.f : unpack(x, m.k, m.a).close;
}

bool Series::bar(size_t i, int s, Cell &c) const {
  assert(has(i));
  const Mins &m = mins[i];
  const Slot &x = m.p->s[static_cast<size_t>(s)];
  if (x.c == kNoBar)
    return false;
  c = unpack(x, m.k, m.a);
  return true;
}

bool Series::bars(size_t i, Bars &b) const {
  if (has(i))
    return unpack(*mins[i].p, mins[i].k, mins[i].a, b);
  b.has.reset(), b.hole.reset(), b.guess.reset();
  b.net.fill(0);
  return false;
}

size_t Source::find(misc::Ymd d) const {
  const auto it = std::ranges::lower_bound(daily, d, {}, &Candle::date);
  if (it != daily.end() && it->date == d)
    return static_cast<size_t>(it - daily.begin());
  return joined && today->candle.date == d ? daily.size() : size();
}

bool Source::bars(size_t i, Bars &b) const {
  if (i >= size())
    return false;
  if (i == daily.size()) {
    b = today->bars;
    return (b.has | b.guess).any();
  }
  return se && se->minute && se->bars(i, b);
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

Flow Source::flow_of(misc::Ymd d, bool ends) const {
  const size_t i = find(d);
  return i < size() ? candle(i).flow.of(ends) : Flow{};
}

size_t Tails::find(uint32_t id) const {
  const auto it = std::ranges::lower_bound(ids, id);
  return it != ids.end() && *it == id ? static_cast<size_t>(it - ids.begin()) : ids.size();
}

const Series *Tape::line(uint32_t key) const {
  const size_t k = find(key);
  return k < keys.size() ? list[k].get() : nullptr;
}

const Series *PriceView::series(Ref r) const {
  assert(r.ok());
  return lack.empty() ? tape[r.side]->line(r.key) : nullptr;
}

bool PriceView::covers(Ref r, bool minute) const {
  assert(r.ok());
  if (!lack.empty())
    return true;
  const Tape &t = *tape[r.side];
  const size_t k = t.find(r.key);
  return k < t.keys.size() && (!t.list[k] || !minute || t.list[k]->minute);
}

const Day *Live::at(Ref r) const {
  assert(r.ok());
  const Days *x = days[r.side].get();
  return x && r.key < x->size() ? (*x)[r.key].get() : nullptr;
}

const sina::Quote *Live::quote(uint32_t id) const { return quotes && id < quotes->size() ? (*quotes)[id].get() : nullptr; }

const sina::Quote *Live::watched(std::string_view sym) const {
  if (!watch)
    return nullptr;
  const auto it = std::ranges::lower_bound(*watch, sym, {}, [](const sina::Quote &q) { return std::string_view(q.sym); });
  return it != watch->end() && it->sym == sym ? &*it : nullptr;
}

const Tape *Joint::tape() const { return view && view->lack.empty() ? view->tape[side].get() : nullptr; }

misc::Ymd Joint::today() const {
  const Days *x = live ? live->days[side].get() : nullptr;
  const bool has = x && (side == kStock || std::ranges::any_of(*x, [](const auto &y) { return y != nullptr; }));
  return has && view && view->joins(live->prev) ? live->date : 0;
}

Source Joint::of(uint32_t key) const {
  Source o;
  o.today = live ? live->at({side, key}) : nullptr;
  if (const Tape *t = tape()) {
    if ((o.se = t->line(key))) {
      o.daily = o.se->daily;
    } else if (const Tails *tl = side == kStock ? view->tails.get() : nullptr) {
      if (const size_t k = tl->find(key); k < tl->ids.size())
        o.daily = tl->daily[k];
    }
  }
  o.joined = o.today && (o.daily.empty() || view->joins(live->prev));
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

} // namespace GUI::Quote
