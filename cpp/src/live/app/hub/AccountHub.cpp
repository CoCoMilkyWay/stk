#include "live/app/hub/AccountHub.hpp"

#include "data/fund/Axis.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/state/SharedData.hpp"
#include "live/pull/Ledger.hpp" // ledger::generation (账本代)

#include <algorithm>
#include <cassert>
#include <functional>
#include <memory>
#include <string>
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
    for (const live::Traded &x : s->fills.by_code.list)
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

// 成交点两档: 历史 h (回放的, 今日不取; 可空) + 今日成交 f (可空) 并起来, 各按档聚合; 都没有 → 空
market::quote::TradeBins trades_of(const market::quote::Trades *h, const live::Fills *f) {
  const base::Ymd today = base::today_ymd();
  market::quote::Trades all;
  if (h)
    for (const market::quote::TradeMark &m : h->marks)
      if (m.date < today)
        all.marks.push_back(m);
  if (f)
    for (const live::Fill &x : f->rows) {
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
  fed_.update({snap.get(), terms.get()}, [&](Fed &f) { f = {snap, snap ? spot_of(*snap) : nav::Spot{}, terms ? fin_of(*terms) : nullptr}; });
}

market::quote::AccountIn AccountHub::in(const state::SharedData &data) { return {live::ledger::generation(), fed_.val.spot, data.cfg.fee}; }

std::shared_ptr<const market::quote::Today> AccountHub::today(const market::quote::AccountIn &in, const std::shared_ptr<const market::quote::PriceView> &view,
                                                              const std::shared_ptr<const market::quote::Today> &sina) {
  const std::shared_ptr<const market::quote::Tape> t = view ? view->tape[market::quote::kAccount] : nullptr;
  const market::quote::Series *se = t ? t->line(0) : nullptr;
  const market::quote::Equity *eq = t ? view->extra.account.get() : nullptr;
  assert(!se == !eq && "账户全史与回放摘要同有同无");
  const Fed &f = fed_.val;
  held_.update({t, fed_.gen}, [&](std::shared_ptr<const market::quote::AccountView> &x) {
    if (!se) {
      x = nullptr;
      return;
    }
    auto v = std::make_shared<market::quote::AccountView>();
    std::shared_ptr<const market::quote::Holdings> h = holdings_of(*eq, f.snap.get());
    v->hold = h && x && x->hold && *h == *x->hold ? x->hold : std::move(h);
    v->fin = f.fin;
    v->note = note_of(*se, *eq, v->hold.get());
    v->trades = trades_of(&eq->trades, f.snap ? &f.snap->fills : nullptr);
    x = std::move(v);
  });
  const market::quote::AccountView *x = held_.val.get();
  day_.update({held_.gen, sina ? sina->days[market::quote::kStock] : nullptr, in.fee}, [&](std::shared_ptr<const market::quote::Days> &d) {
    if (!(x && x->hold && sina && eq->nav > 0 && view->joins(sina->prev))) {
      d = nullptr;
      return;
    }
    market::quote::Day y;
    market::quote::account_today(*eq, se->daily.back().close, *x->hold, f.snap ? &f.snap->fills : nullptr, *sina, in.fee, y);
    if (std::shared_ptr<const market::quote::Day> k = market::quote::keep_day(d ? (*d)[0] : nullptr, y); !d || k != (*d)[0])
      d = std::make_shared<const market::quote::Days>(market::quote::Days{std::move(k)});
  });
  out_.update({held_.gen, day_.gen}, [&](std::shared_ptr<const market::quote::Today> &y) {
    auto j = std::make_shared<market::quote::Today>();
    j->days[market::quote::kAccount] = day_.val, j->extra.account = held_.val;
    y = std::move(j);
  });
  return out_.val;
}

} // namespace live::app
