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

size_t Series::find(misc::Ymd d) const { return find_key(daily, d, &Candle::date); }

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

size_t Source::find(misc::Ymd d) const {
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

Flow Source::flow_of(misc::Ymd d, bool ends) const {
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
  return tape[r.side]->line(r.key);
}

const Day *Live::at(Ref r) const {
  assert(r.ok());
  const Days *x = days[r.side].get();
  return x && r.key < x->size() ? (*x)[r.key].get() : nullptr;
}

const sina::Quote *Live::quote(uint32_t id) const { return quotes && id < quotes->size() ? (*quotes)[id].get() : nullptr; }

void Lap::add(std::chrono::steady_clock::time_point sent, std::chrono::steady_clock::time_point got) {
  const auto ms = [](auto d) { return std::chrono::duration<double, std::milli>(d).count(); };
  const auto ema = [](double o, double x) { return o > 0 ? o + kEma * (x - o) : x; };
  net = ema(net, ms(got - sent)), lock = ema(lock, ms(std::chrono::steady_clock::now() - got));
}

FeedPart FeedStatus::sum() const {
  FeedPart o;
  for (const FeedPart &p : parts)
    o.pending += p.pending, o.done += p.done, o.lack += p.lack, o.last = std::max(o.last, p.last);
  return o;
}

bool Frame::covers(Ref r, bool minute) const {
  assert(r.ok());
  if (!view)
    return !lack.empty();
  const Tape &t = *view->tape[r.side];
  const size_t k = t.find(r.key);
  return k < t.keys.size() && (!t.list[k] || !minute || t.list[k]->minute);
}

Source Frame::of(Ref r) const {
  assert(r.ok());
  Source o{.ref = r};
  if (const Days *x = live ? live->days[r.side].get() : nullptr; x && r.key < x->size())
    o.today = (*x)[r.key];
  if (view) {
    const Tape &t = *view->tape[r.side];
    if (const size_t k = t.find(r.key); k < t.keys.size() && t.list[k])
      o.se = t.list[k], o.daily = o.se->daily;
    if (const Tails *tl = r.side < kMarkets ? view->tails[r.side].get() : nullptr)
      if (const size_t k = tl->find(r.key); k < tl->ids.size()) {
        o.tails = view->tails[r.side];
        if (!o.se)
          o.daily = tl->daily[k];
        o.tail = tl->mins[k];
        assert(o.tail.size() <= o.daily.size() && o.daily.back().date == tl->daily[k].back().date && "日脊末段须与全史同尾");
      }
  }
  if (r.side == kForeign) { // 外盘挂本轴: 当日接在全史之后 = 其日晚于全史末日 (不看 A 股日脊)
    o.clock = view ? view->extra.foreign : nullptr, o.raw = extra.foreign;
    o.joined = o.today && (o.daily.empty() || o.today->candle.date > o.daily.back().date);
    return o;
  }
  o.joined = o.today && (o.daily.empty() || today());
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
