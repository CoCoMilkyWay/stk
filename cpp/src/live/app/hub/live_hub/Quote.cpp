// LiveHub — 行情 —— 要的码 / 成交价 / 试算价表 / 换上
#include "live/app/hub/live_hub/Common.hpp"

#include "live/app/service/QuoteFeed.hpp"
#include "live/broker/Base.hpp"

#include <unordered_set>

namespace live::app::detail {

// ---- 行情 ----

// 持仓、今日成交、负债、各因子的成员与理论持股、名单里可买的, 按代码去重 (因子的取本地库的市场)
std::vector<live::Sec> watch_set(const live::Snapshot *snap, const Inputs &in) {
  std::vector<live::Sec> v;
  std::unordered_set<std::string> seen;
  const auto add = [&](const live::Sec &s) {
    if (seen.insert(s.code).second)
      v.push_back(s);
  };
  if (snap) {
    for (const live::Sec *s : live::held(*snap))
      add(*s);
    for (const live::Traded &f : snap->fills.by_code.list)
      add(f);
  }
  const auto add_code = [&](const std::string &c) { add({c, local_name(*in.terms.local, c, c), rule::exch_of(c)}); };
  for (const Fund::Pool &p : in.fund->pools) // 池持有 ⊇ 本池各因子的理论持股
    for (const auto &[c, n] : p.held)
      add_code(c);
  for (const FactorAt &a : flat(*in.fund)) {
    if (const Inputs::Book *b = in.book(a.factor->key))
      for (const std::string &c : b->members)
        add_code(c);
  }
  for (const live::Sec &s : in.list.buy)
    add(s);
  return v;
}

// code 的成交价 (池的账用): 快照 s 里当日 side 方向的成交均价 › s 的持仓现价 › 行情现价; 都没有 → 空
std::optional<double> trade_px(const live::Snapshot &s, const Inputs &in, const std::string &code, int side) {
  if (const live::Traded *f = s.fills.by_code.find(code); f && f->qty[side] > 0)
    return f->amount[side] / static_cast<double>(f->qty[side]);
  if (const live::Position *h = s.positions.find(code); h && h->price > 0)
    return h->price;
  if (in.price.quotes)
    if (const auto i = in.price.quotes->find(code); i != in.price.quotes->end() && i->second.price > 0)
      return i->second.price;
  return std::nullopt;
}

// 账户里各只 (live::held) 在 q 里的现价; 缺一只 → 空
std::shared_ptr<const live::rebal::Prices> prices_of(const live::Snapshot &s, const live::Quotes &q) {
  auto price = std::make_shared<live::rebal::Prices>();
  for (const live::Sec *x : live::held(s)) {
    const auto i = q.find(x->code);
    if (i == q.end())
      return nullptr;
    (*price)[x->code] = i->second.price;
  }
  return price;
}

// 行情 q 整份换上; 快照是新读到的且其各只都有了即记作读时现价
void take(Core &c, const std::shared_ptr<const live::Snapshot> &snap, std::shared_ptr<const live::Quotes> q) {
  int sec = -1;
  for (const auto &[code, x] : *q)
    sec = std::max(sec, x.sec);
  std::shared_ptr<const live::rebal::Prices> price = snap ? prices_of(*snap, *q) : nullptr;
  edit(c, &Core::in, [&](Inputs &x) {
    x.price.quotes = std::move(q);
    x.price.sec = sec;
    if (price && snap != x.price.snap) {
      x.price.snap = snap;
      x.price.px0 = std::move(price);
    }
  });
}

// 现取 secs 的行情 (事务要此刻的价, 不等订阅那一路) 换上; 取不到 → Fail (一试, 不卡在半路)
void fetch(Core &c, data::api::sina::Client &cl, const std::shared_ptr<const live::Snapshot> &snap, const std::vector<live::Sec> &secs) {
  std::optional<live::Quotes> q = quotes_of(cl, secs);
  live::need(q.has_value(), "新浪取不到行情 (%zu 只)", secs.size());
  take(c, snap, std::make_shared<const live::Quotes>(std::move(*q)));
}

} // namespace live::app::detail
