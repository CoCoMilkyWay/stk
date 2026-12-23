// LiveHub — 行情 —— 要的码 / 成交价
#include "live/app/hub/live_hub/Common.hpp"

#include <unordered_set>

namespace live::app::detail {

// ---- 行情 ----

// 试算只取持仓、负债、池持有与范围内成员; 页面另看今日清仓、全部成员与可买名单
std::vector<live::Sec> quote_set(const live::Snapshot *snap, const Inputs &in, QuoteUse use) {
  const bool board = use == QuoteUse::Board;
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
    if (board)
      for (const live::Activity &a : snap->traded())
        add(a);
  }
  const auto add_code = [&](const std::string &c) { add({c, {}, rule::exch_of(c)}); };
  for (const Fund::Pool &p : in.fund->pools) // 池持有 ⊇ 本池各因子的理论持股
    for (const auto &[c, n] : p.held)
      add_code(c);
  each(*in.fund, [&](const Fund::Pool &p, const Fund::Strat &s, const Fund::Factor &a) {
    if (!board && !in_scope(in.focus, Focus::Use::Rebal, p, s, a))
      return;
    if (const Inputs::Book *b = in.book(a.key))
      for (const std::string &c : b->members)
        add_code(c);
  });
  if (board && in.terms.merged)
    for (const auto &code : in.list->codes)
      if (const auto *t = in.terms.merged->find(code); live::rebal::why(t).empty())
        add(*t);
  return v;
}

// code 的成交价 (池的账用): 快照 s 里当日 side 方向的成交均价 › s 的持仓现价 › 行情现价; 都没有 → 空
std::optional<double> trade_px(const live::Snapshot &s, const live::Quotes &quotes, const std::string &code, int side) {
  if (const live::Activity *a = s.activity.find(code); a && a->filled.qty[side] > 0)
    return a->amount[side] / static_cast<double>(a->filled.qty[side]);
  if (const live::Position *h = s.positions.find(code); h && h->price > 0)
    return h->price;
  if (const auto i = quotes.find(code); i != quotes.end() && i->second.price > 0)
    return i->second.price;
  return std::nullopt;
}

} // namespace live::app::detail
