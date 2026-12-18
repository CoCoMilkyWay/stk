#include "gui/account/AccountHub.hpp"

#include "fundamental/AssetAxis.hpp"
#include "live/Flows.hpp" // flows::generation (账本代)
#include "shared/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Account {

namespace {

using live::strf;

// 持仓 (见 Quote::Holdings): 快照 s 的信用账户有净资产 → 券商持仓 (计价 = 券商现价) + 今日成交; 否则回放末日 (末日净值 ≤ 0 → 空)
std::shared_ptr<const Quote::Holdings> holdings_of(const Quote::Equity &e, const live::Snapshot *s) {
  auto h = std::make_shared<Quote::Holdings>();
  if (s && s->acct.net > 0) {
    h->broker = true, h->net = s->acct.net;
    for (const live::Position &p : s->pos.list)
      if (p.balance != 0)
        h->list.push_back(Quote::holding({p.code, static_cast<double>(p.balance), p.price}));
    for (const live::Traded &x : s->fills.by_code.list)
      h->amount += x.amount[live::kBuy] + x.amount[live::kSell], h->buy += x.amount[live::kBuy];
  } else if (e.nav > 0) {
    h->net = e.nav, h->list = e.hold;
  } else {
    return nullptr;
  }
  std::ranges::stable_sort(h->list, std::greater{}, [](const Quote::Holding &x) { return x.qty * x.px; });
  return h;
}

// 账户行的悬停: 口径 (回放 se 的首末日) + 持仓 h (可空) + 累计盈亏
std::string note_of(const Quote::Series &se, const Quote::Equity &e, const Quote::Holdings *h) {
  const std::vector<Quote::Candle> &d = se.daily;
  std::string s = strf("账户\n资金流水逐日回放 %s ~ %s, 时间加权 (银证转账 / 担保品划入不计收益; 入金计日初, 出金计日末)", misc::dash(d.front().date).c_str(),
                       misc::dash(d.back().date).c_str());
  if (!h)
    return s;
  s += strf("\n持仓 = %s %zu 只 (▸ 展开 = 其中个股, 市值降序; 仓位 = 市值 / 净资产)", h->broker ? "券商实时持仓" : misc::dash(d.back().date).append(" 收后持仓").c_str(),
            h->list.size());
  for (const Quote::Holding &k : h->list)
    if (k.id == Quote::Ref::kNone)
      s += strf("\n• 库轴外 %s 仓位 %.1f%% (不列成分)", k.code.c_str(), 100 * h->weight(k));
  s += h->broker ? "\n当日 (接得上日脊) = 持仓 × 新浪分钟收, 今日成交按时刻回推 (费用按费率估), 末槽 = 净资产 + 各只自计价起的涨跌"
                 : "\n当日 (接得上日脊) = 持仓 × 新浪分钟收, 末槽 = 净资产 + 各只自计价起的涨跌";
  const double in = e.in + (h->broker ? e.after : 0);
  s += strf("\n累计盈亏 %+.0f = 净资产 %.0f − 累计净转入 %.0f (净资产计于%s)", h->net - in, h->net, in, h->broker ? "券商现价" : "末日收盘");
  return s;
}

// 快照里库轴外持仓 (ETF / LOF) 的券商现价, 记于今日
account::Spot spot_of(const live::Snapshot &s) {
  account::Spot o{.date = misc::today_ymd()};
  const AssetAxis &ax = asset_axis();
  for (const live::Position &p : s.pos.list)
    if (ax.find(live::asset_sym(p.mkt, p.code)) >= ax.size())
      o.px[p.code] = p.price;
  return o;
}

// 成交点两档: 历史 h (回放的, 今日不取; 可空) + 今日成交 f (可空) 并起来, 各按档聚合; 都没有 → 空
Quote::TradeBins trades_of(const Quote::Trades *h, const live::Fills *f) {
  const misc::Ymd today = misc::today_ymd();
  Quote::Trades all;
  if (h)
    for (const Quote::TradeMark &m : h->marks)
      if (m.date < today)
        all.marks.push_back(m);
  if (f)
    for (const live::Fill &x : f->rows) {
      assert(x.sec >= 0);
      all.marks.push_back(Quote::mark_of(today, x));
    }
  Quote::TradeBins out;
  if (!all.marks.empty())
    for (int b = 0; b < Quote::kTradeBins; ++b)
      out[b] = std::make_shared<const Quote::Trades>(Quote::rebin(all, Quote::kBinSlots[b]));
  return out;
}

} // namespace

void AccountHub::feed(const std::shared_ptr<const live::Snapshot> &snap) {
  fed_.update(snap.get(), [&](Fed &f) { f = {snap, snap ? spot_of(*snap) : account::Spot{}}; });
}

Quote::AccountIn AccountHub::in(const SharedData &data) { return {live::flows::generation(), fed_.val.spot, data.config.fee}; }

std::shared_ptr<const Quote::Live> AccountHub::today(const Quote::AccountIn &in, const std::shared_ptr<const Quote::PriceView> &view,
                                                     const std::shared_ptr<const Quote::Live> &sina) {
  const std::shared_ptr<const Quote::Tape> t = view ? view->tape[Quote::kAccount] : nullptr;
  const Quote::Series *se = t ? t->line(0) : nullptr;
  const Quote::Equity *eq = t ? view->extra.account.get() : nullptr;
  assert(!se == !eq && "账户全史与回放摘要同有同无");
  const Fed &f = fed_.val;
  held_.update({t, fed_.gen}, [&](std::shared_ptr<const Quote::AccountView> &x) {
    if (!se) {
      x = nullptr;
      return;
    }
    auto v = std::make_shared<Quote::AccountView>();
    std::shared_ptr<const Quote::Holdings> h = holdings_of(*eq, f.snap.get());
    v->hold = h && x && x->hold && *h == *x->hold ? x->hold : std::move(h);
    v->note = note_of(*se, *eq, v->hold.get());
    v->trades = trades_of(&eq->trades, f.snap ? &f.snap->fills : nullptr);
    x = std::move(v);
  });
  const Quote::AccountView *x = held_.val.get();
  day_.update({held_.gen, sina ? sina->days[Quote::kStock] : nullptr, in.fee}, [&](std::shared_ptr<const Quote::Days> &d) {
    if (!(x && x->hold && sina && eq->nav > 0 && view->joins(sina->prev))) {
      d = nullptr;
      return;
    }
    Quote::Day y;
    Quote::account_today(*eq, se->daily.back().close, *x->hold, f.snap ? &f.snap->fills : nullptr, *sina, in.fee, y);
    if (std::shared_ptr<const Quote::Day> k = Quote::keep_day(d ? (*d)[0] : nullptr, y); !d || k != (*d)[0])
      d = std::make_shared<const Quote::Days>(Quote::Days{std::move(k)});
  });
  out_.update({held_.gen, day_.gen}, [&](std::shared_ptr<const Quote::Live> &y) {
    auto j = std::make_shared<Quote::Live>();
    j->days[Quote::kAccount] = day_.val, j->extra.account = held_.val;
    y = std::move(j);
  });
  return out_.val;
}

} // namespace GUI::Account
