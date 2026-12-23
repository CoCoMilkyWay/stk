#include "live/app/hub/AccountHub.hpp"

#include "data/engine/fund/Axis.hpp"
#include "lib/base/text/Format.hpp"
#include "live/engine/pull/Ledger.hpp" // ledger::generation (账本代)
#include "shared/app/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace live::app {

namespace {

using base::strf;

// 持仓 (见 market::quote::Holdings): 快照 s 的信用账户有净资产 → 券商持仓 (计价 = 券商现价) + 今日成交; 否则回放末日 (末日净值 ≤ 0 → 空)
std::shared_ptr<const market::quote::Holdings> holdings_of(const market::quote::Equity &e, const live::Snapshot *s) {
  auto h = std::make_shared<market::quote::Holdings>();
  if (s && s->account.net > 0) {
    h->broker = true, h->net = s->account.net;
    for (const live::Position &p : s->positions.list)
      if (p.balance != 0)
        h->list.push_back(market::quote::holding({p.code, static_cast<double>(p.balance), p.price}));
    for (const live::Activity &x : s->traded())
      h->amount += x.amount[live::kBuy] + x.amount[live::kSell], h->buy += x.amount[live::kBuy];
  } else if (e.nav > 0) {
    h->net = e.nav, h->list = e.hold;
  } else {
    return nullptr;
  }
  std::ranges::stable_sort(h->list, std::greater{}, [](const market::quote::Holding &x) { return x.qty * x.price; });
  return h;
}

// 账户行的悬停: 口径 (回放 se 的首末日) + 持仓 h (可空) + 累计盈亏
std::string note_of(const market::quote::Series &se, const market::quote::Equity &e, const market::quote::Holdings *h) {
  const std::vector<market::quote::Candle> &d = se.daily;
  std::string s = strf("账户\n资金流水逐日回放 %s ~ %s, 时间加权 (银证转账 / 担保品划入不计收益; 入金计日初, 出金计日末)", base::dash(d.front().date).c_str(),
                       base::dash(d.back().date).c_str());
  if (!h)
    return s;
  s += strf("\n持仓 = %s %zu 只 (▸ 展开 = 其中个股, 市值降序; 仓位 = 市值 / 净资产)", h->broker ? "券商实时持仓" : base::dash(d.back().date).append(" 收后持仓").c_str(),
            h->list.size());
  for (const market::quote::Holding &k : h->list)
    if (k.id == market::quote::Ref::kNone)
      s += strf("\n• 库轴外 %s 仓位 %.1f%% (不列成分)", k.code.c_str(), 100 * h->weight(k));
  s += h->broker ? "\n当日 (接得上日脊) = 持仓 × 新浪分钟收, 今日成交按时刻回推 (费用按费率估), 末槽 = 净资产 + 各只自计价起的涨跌"
                 : "\n当日 (接得上日脊) = 持仓 × 新浪分钟收, 末槽 = 净资产 + 各只自计价起的涨跌";
  const double in = e.in + (h->broker ? e.after : 0);
  s += strf("\n累计盈亏 %+.0f = 净资产 %.0f − 累计净转入 %.0f (净资产计于%s)", h->net - in, h->net, in, h->broker ? "券商现价" : "末日收盘");
  return s;
}

// 快照里库轴外持仓 (ETF / LOF) 的券商现价, 记于今日
nav::Spot spot_of(const live::Snapshot &s) {
  nav::Spot o{.date = base::today_ymd()};
  const data::fund::AssetAxis &ax = data::fund::asset_axis();
  for (const live::Position &p : s.positions.list)
    if (ax.find(code_ex(p.code, p.exch)) >= ax.size())
      o.price[p.code] = p.price;
  return o;
}

// 合并的条款 t 里融资标的的全局 id (升序; 资产轴外的不取)
std::shared_ptr<const std::vector<uint32_t>> fin_of(const live::Terms &t) {
  auto o = std::make_shared<std::vector<uint32_t>>();
  const data::fund::AssetAxis &ax = data::fund::asset_axis();
  for (const live::Term &x : t.list)
    if (const size_t id = ax.find(code_ex(x.code, x.exch)); x.financeable && id < ax.size())
      o->push_back(static_cast<uint32_t>(id));
  std::ranges::sort(*o);
  return o;
}

// 成交点与回推只依赖这些字段, 券商刷新现价不重聚历史成交.
bool same_fills(const live::Snapshot *a, const live::Snapshot *b) {
  const auto fields = [](const live::Fill &x) { return std::tie(x.code, x.name, x.sec, x.side, x.qty, x.price, x.amount); };
  return a == b || (a && b && std::ranges::equal(a->fills, b->fills, {}, fields, fields));
}

// 成交点两档: 回放的今日前成交 + 券商今日成交
market::quote::TradeBins trades_of(const market::quote::Trades &h, std::span<const live::Fill> fills, base::Ymd today) {
  market::quote::Trades all;
  all.marks.reserve(h.marks.size() + fills.size());
  for (const market::quote::TradeMark &m : h.marks)
    if (m.date < today)
      all.marks.push_back(m);
  for (const live::Fill &x : fills) {
    assert(x.sec >= 0);
    all.marks.push_back(market::quote::mark_of(today, x));
  }
  market::quote::TradeBins out;
  if (!all.marks.empty())
    for (int b = 0; b < market::quote::kTradeBins; ++b)
      out[b] = std::make_shared<const market::quote::Trades>(market::quote::rebin(all, market::quote::kBinSlots[b]));
  return out;
}

} // namespace

void AccountHub::feed(const std::shared_ptr<const live::Snapshot> &snap, const std::shared_ptr<const live::Terms> &terms) {
  spot_.update(snap, [&](auto &s) { s = snap ? spot_of(*snap) : nav::Spot{}; });
  fin_.update(terms, [&](auto &f) { f = terms ? fin_of(*terms) : nullptr; });
}

market::quote::AccountIn AccountHub::in(const state::SharedData &data) { return {live::ledger::generation(), spot_.val, data.cfg.fee}; }

bool AccountHub::DayKey::operator==(const DayKey &o) const {
  if (view != o.view || date != o.date || slot != o.slot || fee != o.fee)
    return false;
  return stocks == o.stocks || std::ranges::all_of(view->legs, [&](const auto &x) {
           return market::quote::row_at(stocks, x.second) == market::quote::row_at(o.stocks, x.second);
         });
}

market::quote::AccountLive AccountHub::today(const market::quote::AccountIn &in, const market::quote::PriceView *view, const market::quote::StockLive *sina) {
  const std::shared_ptr<const market::quote::Tape> t = view ? view->tape[market::quote::kAccount] : nullptr;
  const market::quote::Series *se = market::quote::row_at(t, 0).get();
  const market::quote::Equity *eq = t ? view->extra.account.get() : nullptr;
  assert(!se == !eq && "账户全史与回放摘要同有同无");
  const ViewKey cur{t, spot_.key, fin_.val, base::today_ymd()};
  const ViewKey &prev = held_.key;
  const auto *snap = cur.snap.get();
  const std::span<const live::Fill> fills = snap ? std::span(snap->fills) : std::span<const live::Fill>{};
  const bool reuse = t == prev.tape && cur.date == prev.date && same_fills(snap, prev.snap.get());
  held_.update(cur, [&](std::shared_ptr<const market::quote::AccountView> &x) {
    if (!se) {
      x = nullptr;
      return;
    }
    auto h = holdings_of(*eq, snap);
    if (h && x && x->hold && *h == *x->hold)
      h = x->hold;
    if (reuse && x->hold == h && x->fin == cur.fin)
      return;
    auto v = std::make_shared<market::quote::AccountView>();
    v->hold = std::move(h);
    if (v->hold) {
      for (const auto &p : v->hold->list)
        if (p.id != market::quote::Ref::kNone)
          v->legs.emplace(p.code, p.id);
      if (v->hold->broker)
        for (const auto &p : snap->traded())
          if (!v->legs.contains(p.code))
            if (const auto k = market::quote::holding({p.code}); k.id != market::quote::Ref::kNone)
              v->legs.emplace(p.code, k.id);
    }
    v->fin = cur.fin;
    v->note = note_of(*se, *eq, v->hold.get());
    v->trades = reuse ? x->trades : trades_of(eq->trades, fills, cur.date);
    x = std::move(v);
  });
  const market::quote::AccountView *x = held_.val.get();
  if (!(x && x->hold && sina && eq->nav > 0 && view->joins(sina->prev)))
    return {nullptr, held_.val};
  DayKey key{held_.val, sina->days[market::quote::kStock], sina->date, market::quote::sec_slot(sina->sec), in.fee};
  if (key != key_) {
    day_.view = held_.val;
    market::quote::account_today(day_, *eq, se->daily.back().close, fills, *sina, in.fee);
  }
  key_ = std::move(key); // 非持仓股变化也推进整表身份, 同一份行情只比一次持仓
  return day_;
}

} // namespace live::app
