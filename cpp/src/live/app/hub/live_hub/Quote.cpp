// LiveHub — 行情 —— 要的码 / 成交价
#include "live/app/hub/live_hub/Common.hpp"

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
    for (const live::Position &h : snap->positions.list)
      add(h);
    for (const live::Debt &d : snap->debts.list)
      add(d);
    for (const live::Traded &f : snap->fills.by_code.list)
      add(f);
  }
  const auto add_code = [&](const std::string &c) { add({c, {}, rule::exch_of(c)}); };
  for (const Fund::Pool &p : in.fund->pools) // 池持有 ⊇ 本池各因子的理论持股
    for (const auto &[c, n] : p.held)
      add_code(c);
  each(*in.fund, [&](const Fund::Pool &, const Fund::Strat &, const Fund::Factor &a) {
    if (const Inputs::Book *b = in.book(a.key))
      for (const std::string &c : b->members)
        add_code(c);
  });
  if (in.terms.merged)
    for (const auto &code : in.list->codes)
      if (const auto *t = in.terms.merged->find(code); live::rebal::why(t).empty())
        add(*t);
  return v;
}

// code 的成交价 (池的账用): 快照 s 里当日 side 方向的成交均价 › s 的持仓现价 › 行情现价; 都没有 → 空
std::optional<double> trade_px(const live::Snapshot &s, const live::Quotes *quotes, const std::string &code, int side) {
  if (const live::Traded *f = s.fills.by_code.find(code); f && f->qty[side] > 0)
    return f->amount[side] / static_cast<double>(f->qty[side]);
  if (const live::Position *h = s.positions.find(code); h && h->price > 0)
    return h->price;
  if (quotes)
    if (const auto i = quotes->find(code); i != quotes->end() && i->second.price > 0)
      return i->second.price;
  return std::nullopt;
}

} // namespace live::app::detail
