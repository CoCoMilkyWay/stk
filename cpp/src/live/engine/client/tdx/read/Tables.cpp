#include "live/engine/client/tdx/read/Tables.hpp"

#include "lib/base/time/Date.hpp"
#include "live/engine/broker/Base.hpp"
#include "live/engine/broker/Trace.hpp"

#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <iterator>
#include <map>
#include <set>
#include <tuple>

namespace live::tdx::tables {

using cols::need_row;

// ---- 行级校验 ----

void Positions::check(const Row &r) {
  const double mv = r.market_value, price = r.price, bal = static_cast<double>(r.balance);
  if (mv && price && bal && !cols::isclose(price * bal, mv, 0.02, 1.0))
    fail(strf("%s %s 市值 (%.2f) ≠ 现价 × 余额 (%.2f), 数值列疑似错位", kName, r.code.c_str(), mv, price * bal));
}

void Fills::check(const Row &r) {
  need_row(kName, r.qty > 0 && r.price > 0 && !r.fill_id.empty(), r.code, "成交行数值异常");
  need_row(kName, cols::isclose(r.price * static_cast<double>(r.qty), r.amount, 1e-4, 0.02), r.code, "金额 ≠ 价 × 量");
}

void Deals::check(const Row &r) {
  if (!dealt(r))
    return;
  need_row(kName, (r.qty > 0) == (r.side == kBuy) && !r.fill_id.empty(), r.code, "成交行数值异常");
  need_row(kName, r.amount == 0 || cols::isclose(r.price * static_cast<double>(std::abs(r.qty)), r.amount, 1e-4, 0.02), r.code, "金额 ≠ 价 × 量");
}

void Pendings::check(const Row &r) {
  need_row(kName, !r.status.empty() && !r.order_id.empty(), r.code, "挂单状态 / 委托编号为空");
  need_row(kName, r.price > 0 && r.qty > 0 && 0 <= r.filled && r.filled < r.qty, r.code, "挂单量价异常");
}

void Debts::check(const Row &r) { need_row(kName, r.qty >= 0 && r.amount >= 0, r.code, "融资负债数值异常"); }

void Assets::check(const Row &r) { need_row(kName, !r.kv[0].first.empty(), "", "行首组名称为空"); }

void Margins::check(const Row &r) { need_row(kName, r.ratio > 0, r.code, "融资保证金比例不为正"); }

void Collats::check(const Row &r) { need_row(kName, 0 <= r.rate && r.rate <= 1, r.code, "担保折算率不在 [0, 1]"); }

void CashFlows::check(const Row &r) { need(r.qty == 0 || !r.code.empty(), "%s %d %s 带股数却没有代码", kName, r.date, r.kind.c_str()); }

// ---- 组合查询 ----

namespace {

const std::string kNormal = "正常";
constexpr int kFlowSpan = 30, kFlowIdle = 6;
constexpr int kFlowFrom = 0x7e, kFlowTo = 0x7f;

double asset_val(const std::map<std::string, std::string> &c, const char *name) {
  const auto it = c.find(name);
  need(it != c.end(), "信用资产里没有「%s」", name);
  const std::optional<double> v = parse_num(it->second);
  need(v.has_value(), "信用资产「%s」读到「%s」", name, it->second.c_str());
  return *v;
}

Term term_of(const Margin *m, const Collat *c) {
  Term t;
  static_cast<Sec &>(t) = c ? static_cast<const Sec &>(*c) : static_cast<const Sec &>(*m);
  if (m)
    t.ratio = m->ratio;
  t.financeable = m && m->remark.find("融资标的") != std::string::npos && m->status == kNormal;
  t.rate = c ? c->rate : 0;
  t.pledgeable = c && c->status == kNormal;
  return t;
}

// 按日起止的表 S 的一窗 [lo, hi]
template <class S>
std::vector<typename S::Row> window(base::Ymd lo, base::Ymd hi, size_t idx) {
  trace::Span span(strf("第 %zu 窗", idx), {{"lo", lo}, {"hi", hi}});
  std::vector<typename S::Row> rows = read<S>({{kFlowFrom, base::dense(lo)}, {kFlowTo, base::dense(hi)}});
  for (const typename S::Row &r : rows)
    if (r.date < lo || hi < r.date)
      fail(strf("%s %s ~ %s 的应答里有 %d 的行", S::kName, base::dash(lo).c_str(), base::dash(hi).c_str(), r.date));
  std::string text = strf("%s %s ~ %s: %zu 条", S::kName, base::dash(lo).c_str(), base::dash(hi).c_str(), rows.size());
  trace::live(text);
  trace::note("window", std::move(text), {{"tab", S::kName}, {"lo", lo}, {"hi", hi}, {"n", rows.size()}});
  return rows;
}

// 表 S 自 from 日 (> 0) 起至 end 逐窗查, 各窗接起
template <class S>
std::vector<typename S::Row> windows(base::Ymd from, base::Ymd end) {
  std::vector<typename S::Row> out;
  size_t idx = 0;
  for (base::Ymd lo = from; lo <= end;) {
    const base::Ymd hi = std::min(base::add_days(lo, kFlowSpan - 1), end);
    std::vector<typename S::Row> w = window<S>(lo, hi, ++idx);
    out.insert(out.end(), std::make_move_iterator(w.begin()), std::make_move_iterator(w.end()));
    lo = base::add_days(hi, 1);
  }
  return out;
}

// 资金流水 from 日起 (含) 至 end: from = 0 即从 end 往前逐窗查到连续 kFlowIdle 窗无流水
std::vector<CashFlow> flows(base::Ymd from, base::Ymd end) {
  if (from)
    return windows<CashFlows>(from, end);
  std::vector<std::vector<CashFlow>> wins;
  base::Ymd hi = end;
  for (int idle = 0; idle < kFlowIdle;) {
    const base::Ymd lo = base::add_days(hi, 1 - kFlowSpan);
    wins.insert(wins.begin(), window<CashFlows>(lo, hi, wins.size() + 1));
    idle = wins.front().empty() ? idle + 1 : 0;
    hi = base::add_days(lo, -1);
  }
  std::vector<CashFlow> out;
  for (std::vector<CashFlow> &w : wins)
    out.insert(out.end(), std::make_move_iterator(w.begin()), std::make_move_iterator(w.end()));
  return out;
}

// 历史成交 from 日起 (含, > 0) 至 end: 剔掉不是成交的行, 卖出的量取绝对值、金额 0 的补成价 × 量, (日, 时刻) 序
std::vector<Deal> deals(base::Ymd from, base::Ymd end) {
  assert(from > 0);
  std::vector<Deal> out = windows<Deals>(from, end);
  std::erase_if(out, [](const Deal &d) { return !Deals::dealt(d); });
  for (Deal &d : out) {
    d.qty = std::abs(d.qty);
    if (d.amount == 0)
      d.amount = d.price * static_cast<double>(d.qty);
  }
  std::stable_sort(out.begin(), out.end(), [](const Deal &a, const Deal &b) { return std::tie(a.date, a.sec) < std::tie(b.date, b.sec); });
  return out;
}

// 信用资产 c → 信用账户
Account account_of(const std::map<std::string, std::string> &c) {
  Account a;
  a.assets = asset_val(c, "担保资产");
  a.debt = asset_val(c, "负债总额");
  a.net = asset_val(c, "净资产");
  a.avail = asset_val(c, "可用保证金");
  a.cash = asset_val(c, "现金资产");
  a.rate = asset_val(c, "融资年利率");
  trace::ev("account", {{"assets", a.assets}, {"debt", a.debt}, {"net", a.net}, {"avail", a.avail}, {"cash", a.cash}});
  return a;
}

} // namespace

Snapshot reads() {
  auto [fills, positions, pendings, debts, assets] = read(kReads);
  return {std::move(fills), std::move(positions), std::move(pendings.list), std::move(debts), account_of(assets)};
}

Terms terms() {
  trace::live("直发查「标的证券」「担保品」…");
  const auto [mg, co] = read(kTerms);
  for (const auto &[tab, n] : {std::pair{Margins::kName, mg.list.size()}, std::pair{Collats::kName, co.list.size()}})
    trace::note("rows", strf("「%s」%zu 行", tab, n), {{"tab", tab}, {"n", n}});
  std::map<std::string, std::set<rule::Exch>> exchs;
  for (const Margin &r : mg.list)
    exchs[r.code].insert(r.exch);
  for (const Collat &r : co.list)
    exchs[r.code].insert(r.exch);
  Terms out;
  for (const auto &[code, es] : exchs) {
    rule::Exch e = *es.begin();
    if (es.size() > 1) {
      e = rule::exch_of(code);
      need(es.contains(e), "%s 跨市场同号, 按代码定不出市场", code.c_str());
    }
    const std::string k = sina_sym(code, e);
    out.add(code, term_of(mg.find(k), co.find(k)));
  }
  trace::ev("terms", {{"n", out.list.size()}});
  return out;
}

Ledger ledger(base::Ymd from) {
  const base::Ymd end = base::add_days(base::today_ymd(), -1);
  Ledger l{flows(from, end), {}};
  if (const base::Ymd lo = from ? from : l.flows.empty() ? 0
                                                         : l.flows.front().date)
    l.deals = deals(lo, end);
  trace::ev("ledger", {{"flows", l.flows.size()}, {"deals", l.deals.size()}});
  return l;
}

} // namespace live::tdx::tables
