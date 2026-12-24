#include "market/engine/quote/base/Account.hpp"
#include "live/engine/broker/Broker.hpp"

#include "data/engine/fund/Axis.hpp"
#include "live/engine/broker/Base.hpp"
#include "live/engine/pull/Ledger.hpp" // ledger::load (账本)

#include <algorithm>
#include <array>
#include <cassert>
#include <iterator>
#include <map>
#include <span>
#include <unordered_map>
#include <utility>

namespace market::quote {

namespace {

// 一条逐槽点位 v (前收 ref) 成一日 (见文件头); guess 的槽成估值 (缺口带估价)
void path_day(Day &y, base::Ymd d, float ref, std::span<const double> v, const SlotBits &guess = {}) {
  assert(v.size() <= static_cast<size_t>(kSlots));
  y.bars.has.reset(), y.bars.hole.reset(), y.bars.guess.reset();
  float prev = ref, hi = ref, lo = ref;
  for (size_t s = 0; s < v.size(); ++s) {
    const float x = static_cast<float>(v[s]);
    y.bars.cell[s] = cell(prev, std::max(prev, x), std::min(prev, x), x, 0);
    if (guess[s])
      y.bars.hole.set(s), y.bars.guess.set(s);
    else
      y.bars.has.set(s);
    hi = std::max(hi, x), lo = std::min(lo, x), prev = x;
  }
  y.candle = {cell(ref, hi, lo, prev, 0), d, ref, {}};
}

} // namespace

Holding holding(live::nav::Hold h) {
  const data::fund::AssetAxis &ax = data::fund::asset_axis();
  const size_t id = ax.find(code_ex(h.code, rule::exch_of(h.code)));
  return {std::move(h), id < ax.size() ? static_cast<uint32_t>(id) : Ref::kNone};
}

double Holdings::now(const StockLive &y) const {
  double v = net;
  for (const Holding &h : list)
    if (const Day *d = y.at(h.id))
      v += h.qty * (d->candle.close - h.price);
  return v;
}

Trades rebin(const Trades &t, int span) {
  assert(span >= 1 && kSlots % span == 0);
  std::map<std::pair<base::Ymd, int>, TradeMark> by;
  for (const TradeMark &m : t.marks) {
    const int s = m.slot / span * span;
    TradeMark &b = by[{m.date, s}];
    b.date = m.date, b.slot = s, b.span = span;
    for (const int side : live::kSides)
      b.amount[side] += m.amount[side];
    for (const TradeSec &x : m.secs) {
      auto it = std::ranges::find(b.secs, x.code, &TradeSec::code);
      if (it == b.secs.end())
        it = b.secs.insert(it, TradeSec{.code = x.code, .name = x.name});
      for (const int side : live::kSides)
        it->amount[side] += x.amount[side], it->qty[side] += x.qty[side];
    }
  }
  Trades o;
  o.marks.reserve(by.size());
  for (auto &[k, m] : by)
    o.marks.push_back(std::move(m));
  return o;
}

live::nav::Trade trade_of(const live::Fill &x, int last, const rule::Fee &fee) {
  return {std::clamp(sec_slot(x.sec), 0, last), x.code, x.side * static_cast<double>(x.qty), x.price, -x.side * x.amount - live::fee(x.amount, x.side, fee)};
}

TradeMark mark_of(base::Ymd d, const live::Fill &x) {
  TradeMark m{.date = d, .slot = std::clamp(sec_slot(x.sec), 0, kSlots - 1)};
  m.amount[x.side] = x.amount;
  m.secs.push_back({x.code, x.name});
  m.secs.back().amount[x.side] = x.amount, m.secs.back().qty[x.side] = static_cast<double>(x.qty);
  return m;
}

double Equity::pnl(base::Ymd day, double idx, double ref, bool broker) const {
  assert(!days.empty());
  if (day > days.back().date) {
    const double b = today_base(broker);
    return days.back().pnl + (b > 0.0 && ref > 0.0 ? b * (idx / ref - 1.0) : 0.0);
  }
  const auto it = std::ranges::lower_bound(days, day, {}, &EquityDay::date);
  assert(it != days.end() && it->date == day && "账户线点所属日须在回放日内");
  return it != days.begin() && it->base > 0.0 && ref > 0.0 ? std::prev(it)->pnl + it->base * (idx / ref - 1.0) : it->pnl;
}

namespace {

struct LegPrice {
  MinuteView bars;
  float ref = 0;
};

// 历史与当日都只取分钟收: 无根沿用上一根, 首根前 = 前收.
template <class Of>
void day_of(Day &out, const live::nav::Day &d, double nav0, double idx0, std::span<const live::nav::Trade> trades, size_t n, const Of &of) {
  assert(n >= 1 && n <= static_cast<size_t>(kSlots));
  std::array<float, kSlots> p;
  std::array<double, kSlots> idx;
  const std::span<float> ps = std::span(p).first(n);
  SlotBits guess; // 有一只取了估值的槽
  const auto path = [&](const std::string &code) -> std::span<const float> {
    const auto [b, ref] = of(code);
    if (!b)
      return {};
    assert(n <= static_cast<size_t>(b.slots()));
    float c = ref;
    for (size_t s = 0; s < n; ++s)
      ps[s] = c = b.has(s) || b.guess(s) ? b.close(s) : c;
    if (b.live)
      guess |= b.live->guess;
    return ps;
  };
  const std::span<double> is = std::span(idx).first(n);
  live::nav::intraday(d, nav0, idx0, trades, path, is);
  path_day(out, d.date, static_cast<float>(idx0), is, guess);
}

} // namespace

Derived<AccountIn, Equity> account_history(const AccountIn &in, const std::vector<base::Ymd> &dates, const Minutes &minutes) {
  auto tape = std::make_shared<Tape>(1);
  Derived<AccountIn, Equity> o{in, tape, nullptr};
  const live::ledger::Cache cache = live::ledger::load();
  const live::Ledger &l = cache.ledger;
  const size_t D = dates.size();
  const size_t i0 = l.flows.empty() ? D : base::lower(dates, l.flows.front().date);
  if (i0 == D)
    return o;
  // 各证券自 i0 起的连分钟全史 (库里无根的不收 → 回放按成交价 / 券商现价插值)
  const data::fund::AssetAxis &ax = data::fund::asset_axis();
  struct Position {
    std::shared_ptr<const Series> history;
    size_t at = 0;
  };
  std::unordered_map<std::string, Position> held;
  live::nav::Closes price;
  for (const std::string &s : live::nav::securities(l.flows))
    if (const size_t id = ax.find(code_ex(s, rule::exch_of(s))); id < ax.size())
      if (auto se = minutes(static_cast<uint32_t>(id), i0)) {
        auto &closes = price[s];
        for (const Candle &c : se->daily)
          closes.emplace_hint(closes.end(), c.date, c.close);
        held.emplace(s, Position{std::move(se)});
      }
  const std::vector<live::nav::Day> ds = live::nav::replay(l.flows, cache.rate, std::vector<base::Ymd>(dates.begin() + static_cast<ptrdiff_t>(i0), dates.end()), price, in.spot);
  assert(ds.size() == D - i0 && "账户回放: 日数与日脊不符");
  std::map<base::Ymd, std::vector<live::nav::Trade>> trades; // 日 → 该日的历史成交 (回推用)
  Trades marks;
  for (const live::Deal &x : l.deals)
    if (x.date >= ds.front().date && x.date <= ds.back().date) {
      trades[x.date].push_back(trade_of(x, kSlots - 1, in.fee));
      marks.marks.push_back(mark_of(x.date, x));
    }
  auto block = std::make_shared<std::vector<Packed>>(ds.size());
  auto se = std::make_shared<Series>();
  se->daily.reserve(ds.size()), se->mins.reserve(ds.size());
  std::array<double, kSlots> flat; // 首日: 平于首日指数
  flat.fill(ds.front().index);
  Day y;
  path_day(y, ds.front().date, 1.f, flat);
  for (size_t k = 0; k < ds.size(); ++k) {
    const live::nav::Day &d = ds[k];
    const auto of = [&](const std::string &code) -> LegPrice {
      const auto it = held.find(code);
      if (it == held.end())
        return {};
      // 回放与各证券日根同序, 同日多笔成交共用一个位置。
      auto &[history, j] = it->second;
      const Series &h = *history;
      if (j < h.daily.size() && h.daily[j].date < d.date) {
        ++j;
        if (j < h.daily.size() && h.daily[j].date < d.date) {
          const auto rest = std::span(h.daily).subspan(j);
          j += static_cast<size_t>(std::ranges::lower_bound(rest, d.date, {}, &Candle::date) - rest.begin());
        }
      }
      if (j == h.daily.size() || h.daily[j].date != d.date)
        return {};
      return {h.minutes(j), h.daily[j].ref};
    };
    const auto t = trades.find(d.date);
    const std::span<const live::nav::Trade> ts = t != trades.end() ? std::span<const live::nav::Trade>(t->second) : std::span<const live::nav::Trade>{};
    if (k)
      day_of(y, d, ds[k - 1].nav, ds[k - 1].index, ts, static_cast<size_t>(kSlots), of);
    Packed &m = (*block)[k];
    se->daily.push_back(y.candle);
    se->mins.push_back(y.bars.has.any() ? Mins{m.s, pack(y.bars, y.bars.net, false, m)} : Mins{});
  }
  se->hold = {block};
  auto eq = std::make_shared<Equity>();
  eq->nav = ds.back().nav, eq->after = live::nav::flow_after(l.flows, ds.back().date);
  eq->days.reserve(ds.size());
  double pnl = 0;
  for (size_t k = 0; k < ds.size(); ++k) {
    if (k > 0)
      pnl += ds[k].nav - ds[k - 1].nav - ds[k].flow;
    eq->days.push_back({ds[k].date, k > 0 ? fund_base(ds[k - 1].nav, ds[k].flow) : 0.0, pnl});
    eq->in += ds[k].flow;
  }
  for (const live::nav::Hold &h : ds.back().hold)
    eq->hold.push_back(holding(h));
  eq->trades = rebin(marks, 1);
  se->through = dates.back();
  (*tape)[0] = std::move(se);
  o.extra = std::move(eq);
  return o;
}

void account_today(AccountLive &out, const Equity &e, float idx0, std::span<const live::Fill> fills, const StockLive &y, const rule::Fee &fee) {
  const Holdings &h = *out.view->hold;
  out.net = h.now(y);
  const size_t n = static_cast<size_t>(std::clamp(sec_slot(y.sec), 0, kSlots - 1)) + 1;
  live::nav::Day d{y.date, out.net, e.today_flow(h.broker), 1, std::vector<live::nav::Hold>(h.list.begin(), h.list.end())};
  const auto &id = out.view->legs;
  std::vector<live::nav::Trade> trades; // 今日成交 → 日内回推 (槽至多到此刻的槽)
  if (h.broker) {
    trades.reserve(fills.size());
    for (const live::Fill &x : fills)
      trades.push_back(trade_of(x, static_cast<int>(n) - 1, fee));
  }
  const auto of = [&](const std::string &code) -> LegPrice {
    const auto it = id.find(code);
    const Day *s = it != id.end() ? y.at(it->second) : nullptr;
    return s ? LegPrice{{.live = &s->bars}, s->candle.ref} : LegPrice{};
  };
  Day day;
  day_of(day, d, e.nav, idx0, trades, n, of);
  day.prev = y.prev;
  const std::shared_ptr<const Day> &was = row_at(out.days, 0);
  if (std::shared_ptr<const Day> k = keep_day(was, day); k != was)
    out.days = std::make_shared<const Days>(Days{std::move(k)});
}

} // namespace market::quote
