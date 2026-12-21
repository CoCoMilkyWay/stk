#include "live/trade/Rebal.hpp"

#include "lib/disk/Disk.hpp"
#include "live/broker/Base.hpp"
#include "live/trade/Attrib.hpp" // free_of

#include <algorithm>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <numeric>
#include <ranges>
#include <set>
#include <unordered_set>

namespace live::rebal {

namespace {

double ref_of(const Quote &q, const std::string &code) {
  const auto r = ref(q);
  need(r.has_value(), "%s 没有参考价", code.c_str());
  return *r;
}

int64_t at(const Bal &b, const std::string &c) {
  const auto i = b.find(c);
  return i == b.end() ? 0 : i->second;
}

// 一单最少股数: 够 lot 股、按参考价 r 计够 unit 元, 取整步长
int64_t least(double r, double unit, int64_t lot_n, int64_t step) {
  return static_cast<int64_t>(std::ceil(std::max<double>(static_cast<double>(lot_n), unit / r) / static_cast<double>(step))) * step;
}

// 一单 n 股: 参考价计额、5 档吃出滑点 (卖单的融资腿 = 还款, 由持仓行定); 不足 min_n 股 → 原因
std::optional<Order> leg(const Quote &q, int s, int64_t n, int64_t min_n, double price, const Sec &x, const rule::Fee &f, std::string &skip) {
  if (n < min_n) {
    skip = strf("不足最小单元 (%lld 股)", static_cast<long long>(min_n));
    return std::nullopt;
  }
  const double amount = static_cast<double>(n) * *ref(q);
  const auto [slip, full] = cost(q, s, amount);
  Order o;
  static_cast<Sec &>(o) = x;
  o.side = s;
  o.credit = Credit::Plain;
  o.qty = n;
  o.price = price;
  o.amount = amount;
  o.slip = slip.value_or(0);
  o.fee = fee(amount, s, f);
  o.full = full;
  return o;
}

const Quote &quote_at(const Quotes &quotes, const std::string &code) {
  const auto it = quotes.find(code);
  assert(it != quotes.end());
  return it->second;
}

// 各持仓行 (带可融、负债、卖满、卖出股数 want 与卖单, 其融资腿 = 预计还款); 锁仓的不卖、不进卖出总 bar
std::vector<Hold> sells_of(const Keyed<Position> &positions, const Keyed<Debt> &debts, const Quotes &quotes, const Terms &terms, const Cfg &cfg,
                           const std::map<std::string, int64_t> &want) {
  std::vector<Hold> rows;
  rows.reserve(positions.list.size());
  for (const Position &h : positions.list) {
    const Quote &q = quote_at(quotes, h.code);
    const Term *t = terms.find(h.code);
    const double price = ref_of(q, h.code);
    const bool locked = cfg.lock.contains(h.code);
    const int64_t v = locked ? 0 : at(want, h.code);
    const auto [lt, step] = rule::kBoardDefs[rule::board_of(h.code)].lot;
    const Debt *d = debts.find(h.code);
    Hold row{.code = h.code,
             .name = h.name,
             .financeable = t && t->financeable,
             .ratio = t ? t->ratio : std::nullopt,
             .rate = t ? std::optional<double>(t->rate) : std::nullopt,
             .value = static_cast<double>(h.balance) * q.price,
             .sellable = static_cast<double>(h.available) * price,
             .bal = h.balance,
             .avail = h.available,
             .own = h.balance - std::min<int64_t>(d ? d->qty : 0, h.balance),
             .debt = d ? d->amount : 0,
             .price = price,
             .lot = lt,
             .step = step,
             .sell = v};
    // 按比例: 卖的范围内即计入 bar 全长; 所选部分 part 与其今日卖得满的 full (只融资: 盖住融资部分的最少整步长股数, 超过可卖即全部可卖)
    if (cfg.how == How::Bar && !locked && in_scope(cfg.sell.scope, row.financeable)) {
      const Parts p = cfg.sell.parts;
      const int64_t fin = row.bal - row.own;
      row.span = row.bal;
      row.part = p.own && p.fin ? row.bal : p.own ? (row.own > 0 ? row.bal : 0)
                                        : p.fin   ? fin
                                                  : 0;
      row.full = p.fin && !p.own ? std::min(row.avail, (fin + step - 1) / step * step) : row.part > 0 ? row.avail
                                                                                                      : 0;
    }
    if (v > 0) {
      const int64_t n = std::min(v, row.avail);
      // 卖出设置是先前按当时的可卖定的, 可卖其后变了 (又有成交) 即可能不再合步长: 报出来, 不下
      need(n == row.avail || n % step == 0 || n % step == row.avail % step, "%s 卖 %lld 股不是 %lld 股的整数倍 (零股须一次卖完; 可卖已变, 重设卖出)",
           h.code.c_str(), static_cast<long long>(n), static_cast<long long>(step));
      // 全部可卖可含零股 (起卖 1 股); 按比例卖的卖满不管最小单元
      const double unit = cfg.how == How::Bar && n == row.avail ? 0 : cfg.unit;
      const int64_t min_n = n == row.avail ? least(price, unit, 1, 1) : least(price, unit, lt, step);
      row.leg.want = static_cast<double>(n) * price;
      row.leg.order = leg(q, kSell, n, min_n, order_price(q, kSell, cfg.price, static_cast<double>(n) * price).value_or(price), h, cfg.fee, row.leg.skip);
      if (Order *o = row.leg.order ? &*row.leg.order : nullptr)
        o->fin = std::min(o->amount - o->slip - o->fee, row.debt);
    }
    rows.push_back(std::move(row));
  }
  return rows;
}

// 卖出还款后的负债: 各只负债额 − 还款, 负债股数按额同比减 (见文件头「卖出还款」)
Keyed<Debt> repaid(const Keyed<Debt> &debts, const std::vector<Hold> &holds) {
  Keyed<Debt> out = debts;
  for (const Hold &h : holds)
    if (const double r = h.leg.order ? h.leg.order->fin : 0; r > 0) {
      Debt &d = out.list[out.at.at(h.code)];
      d.qty = static_cast<int64_t>(std::llround(static_cast<double>(d.qty) * (d.amount - r) / d.amount));
      d.amount -= r;
    }
  return out;
}

// 买 n 股的委托价: 按 n × 参考价的额定 (与下单同算); 空盘取参考价
double buy_price(const Quote &q, PriceMode mode, int64_t n) {
  const double r = *ref(q);
  return order_price(q, kBuy, mode, static_cast<double>(n) * r).value_or(r);
}

// a 元能买的最多股数 (整步长): n × buy_price(n) ≤ a, 左边随 n 增, 二分 n / step
int64_t qty_of(const Quote &q, PriceMode mode, double a, int64_t step) {
  int64_t lo = 0, hi = static_cast<int64_t>(a / (static_cast<double>(step) * buy_price(q, mode, step))) + 1;
  while (lo < hi) {
    const int64_t k = (lo + hi + 1) / 2;
    if (static_cast<double>(k * step) * buy_price(q, mode, k * step) <= a)
      lo = k;
    else
      hi = k - 1;
  }
  return lo * step;
}

Sheet sheet(double assets, double net, double debt, double cash, double fin, std::optional<double> X) {
  return {assets, net, debt, cash, assets - cash, fin, X, (assets - cash) / net, debt ? std::optional<double>(assets / debt) : std::nullopt};
}

Prices prices(const Bal &bal, const Keyed<Debt> &debts, const Quotes &quotes) {
  Prices price;
  for (const auto &[c, n] : bal)
    price[c] = quote_at(quotes, c).price;
  for (const Debt &d : debts.list)
    price[d.code] = quote_at(quotes, d.code).price;
  return price;
}

Bal balances(const Keyed<Position> &positions) {
  Bal out;
  for (const Position &h : positions.list)
    out[h.code] = h.balance;
  return out;
}

// 总资产 = 现金 + Σ 持仓 × 价 (px 须含各持仓; 试算 = 行情现价 ⇄ 读时 = 券商现价)
double assets_of(const Snapshot &s, const Prices &price) {
  double v = s.account.cash;
  for (const Position &h : s.positions.list)
    v += static_cast<double>(h.balance) * price.at(h.code);
  return v;
}

// 融资持仓市值: Σ 融资部分 min(负债数量, 持仓) × 价 (px 须含持仓里有负债的各只)
double fin_mv(const Bal &bal, const Keyed<Debt> &debts, const Prices &price) {
  double v = 0;
  for (const Debt &d : debts.list)
    if (const auto b = bal.find(d.code); b != bal.end())
      v += static_cast<double>(std::min(d.qty, b->second)) * price.at(d.code);
  return v;
}

nlohmann::json opt(const std::optional<double> &x) { return x ? nlohmann::json(*x) : nlohmann::json(); }

nlohmann::json to_json(const Order &o) {
  nlohmann::json j = live::to_json(static_cast<const OrderReq &>(o));
  j.update({{"amount", o.amount}, {"slip", o.slip}, {"fee", o.fee}, {"fin", o.fin}, {"full", o.full}});
  return j;
}

nlohmann::json to_json(const Sheet &s) {
  return {{"assets", s.assets}, {"net", s.net}, {"debt", s.debt}, {"cash", s.cash}, {"mv", s.mv}, {"fin", s.fin}, {"X", opt(s.X)}, {"lev", s.lev}, {"maint", opt(s.maint)}};
}

// 持仓部分 S (见文件头「可用保证金」) = 担保部分 pledge − Σ 负债金额 × 融资保证金比例; 校准只用差, 两项各自成差:
//   pledge: Σ 折算率 × 非融资部分市值 + Σ g(融资部分市值 − 负债金额); px 须含 bal 与 debts 各只; 不在条款表 (已调出担保品) = 折算率 0
//   margin_delta: 负债金额从 debts0 变到 debts1 的那部分 × 比例 (没变的抵消, 已调出标的表的只要负债没动就不必知比例); 变了却不在标的表 → Fail
double pledge(const Bal &bal, const Keyed<Debt> &debts, const Prices &price, const Terms &terms) {
  std::set<std::string> codes;
  for (const auto &[c, n] : bal)
    codes.insert(c);
  for (const Debt &d : debts.list)
    codes.insert(d.code);
  double s = 0;
  for (const std::string &code : codes) {
    const auto b = bal.find(code);
    const Debt *d = debts.find(code);
    const double n = static_cast<double>(b == bal.end() ? 0 : b->second);
    const double dq = static_cast<double>(d ? d->qty : 0), amount = d ? d->amount : 0;
    const Term *t = terms.find(code);
    const double rate = t ? t->rate : 0, p = price.at(code), fin = std::min(dq, n);
    const double x = fin * p - amount;
    s += rate * (n - fin) * p + (x > 0 ? rate * x : x);
  }
  return s;
}
double margin_delta(const Keyed<Debt> &debts1, const Keyed<Debt> &debts0, const Terms &terms) {
  double s = 0;
  for (const Debt &d : debts1.list) {
    const Debt *d0 = debts0.find(d.code);
    const double da = d.amount - (d0 ? d0->amount : 0);
    if (da == 0)
      continue;
    const Term *t = terms.find(d.code);
    need(t && t->ratio.has_value(), "%s 负债要变却不在标的表 (不知融资保证金比例)", d.code.c_str());
    s += da * *t->ratio;
  }
  return s;
}

// 补得了的一个缺口: targets 的下标 / 缺口额 / 最小单元 [元] / 一单最少股数 / 各池的那份 [池] (和 = 1)
struct Gap {
  size_t row = 0;
  double need = 0, min = 0;
  int64_t least = 0;
  std::vector<double> part;
};

} // namespace

int64_t snap(const Hold &h, double unit, double x, bool down, bool by_bar) {
  const int64_t first = least(h.price, unit, h.lot, h.step), r = h.avail % h.step;
  int64_t best = 0;
  const auto take = [&](int64_t c) {
    if (down ? static_cast<double>(c) <= x && c > best : std::abs(static_cast<double>(c) - x) <= std::abs(static_cast<double>(best) - x))
      best = c;
  };
  if (by_bar || static_cast<double>(h.avail) * h.price >= unit)
    take(h.avail);
  for (const int64_t o : {int64_t{0}, r}) { // 整步长 / 连同零股 (k 的范围: k · step + o ∈ [first, avail])
    const int64_t lo = (first - o + h.step - 1) / h.step, hi = (h.avail - o) / h.step;
    const double k = (x - static_cast<double>(o)) / static_cast<double>(h.step);
    if (lo <= hi)
      take(std::clamp<int64_t>(static_cast<int64_t>(down ? std::floor(k) : std::llround(k)), lo, hi) * h.step + o);
  }
  return best;
}

int64_t selling(const Hold &h, const Cfg &c) {
  if (c.how == How::Target)
    return std::min(h.sell, h.avail);
  const auto i = c.sells.find(h.code);
  return std::min(i == c.sells.end() ? int64_t{0} : i->second, h.avail);
}

Gauge gauge(const Plan &p, const Cfg &c) {
  Gauge g;
  for (const Hold &h : p.holds) {
    g.all += static_cast<double>(h.span) * h.price;
    g.part += static_cast<double>(std::max(h.part, h.full)) * h.price;
    g.cap += static_cast<double>(h.full) * h.price;
    g.got += static_cast<double>(std::min(selling(h, c), h.full)) * h.price;
  }
  return g;
}

std::map<std::string, int64_t> spread(const Plan &p, const Cfg &c, double pct) {
  const auto sold = [&](double r) {
    double s = 0;
    for (const Hold &h : p.holds)
      s += std::min(r * static_cast<double>(h.part), static_cast<double>(h.full)) * h.price;
    return s;
  };
  // 各只先截到 full 再合计: 合计随 r 增, 二分 r 到合计恰为 pct × 全长
  const double want = pct / 100 * gauge(p, c).all;
  double lo = 0, hi = 1;
  for (int i = 0; i < 40; ++i)
    (sold((lo + hi) / 2) < want ? lo : hi) = (lo + hi) / 2;
  std::map<std::string, int64_t> to = c.sells;
  for (const Hold &h : p.holds) {
    const double x = std::min(hi * static_cast<double>(h.part), static_cast<double>(h.full));
    // 快卖完的 (剩下不足一个最小单元, 且已过半) 即卖满, 不留碎股; 过半: 整只不足一个最小单元的小仓不至于一拉就整只卖
    const int64_t m = (static_cast<double>(h.full) - x) * h.price < c.unit && 2 * x >= static_cast<double>(h.full) ? h.full : snap(h, c.unit, x, true, true);
    if (m > 0)
      to[h.code] = m;
    else
      to.erase(h.code);
  }
  return to;
}

std::string why(const Term *t) {
  if (!t)
    return "不在担保品表";
  if (t->exch == rule::kExchBj)
    return "北交所";
  if (!t->pledgeable)
    return "担保状态非正常";
  return "";
}

std::vector<Sec> buyable(const std::vector<std::string> &codes, const Terms &terms) {
  std::vector<Sec> out;
  for (const std::string &c : codes)
    if (const Term *t = terms.find(c); why(t).empty())
      out.push_back(*t);
  return out;
}

std::optional<Plan> plan(const Snapshot &s, const Prices &px0, const Quotes &quotes, const Terms &terms, const std::vector<Pool> &pools,
                         const std::vector<Factor> &factors, const std::optional<std::set<std::string>> &codes, const Cfg &cfg) {
  assert(std::ranges::all_of(factors, [&](const Factor &f) { return f.pool < pools.size(); }));
  const auto has = [&](const std::string &c) { return quotes.contains(c); };
  if (!std::ranges::all_of(held(s), [&](const Sec *x) { return has(x->code); }))
    return std::nullopt;
  std::set<std::string> all; // 涉及的代码: 持仓 ∪ 各因子理论 ∪ 范围内因子的成员, 锁仓的除外
  for (const Position &h : s.positions.list)
    all.insert(h.code);
  for (const Factor &f : factors) {
    for (const auto &[c, n] : f.theo)
      all.insert(c);
    if (f.on && f.members)
      all.insert(f.members->begin(), f.members->end());
  }
  for (const std::string &c : cfg.lock)
    all.erase(c);
  if (!std::ranges::all_of(all, has) || !std::ranges::all_of(pools, [&](const Pool &p) { return std::ranges::all_of(p.held | std::views::keys, has); }))
    return std::nullopt;
  const Account &account = s.account;
  const Keyed<Position> &positions = s.positions;
  const Bal bal0 = balances(positions);
  const Prices px = prices(bal0, s.debts, quotes);
  const double assets = assets_of(s, px);
  const double band = rule::kRebalBand * assets;
  const auto price = [&](const std::string &c) { return quote_at(quotes, c).price; };
  std::vector<double> money; // [池] 池资金
  for (const Pool &p : pools) {
    double v = p.cash;
    for (const auto &[c, n] : p.held)
      v += static_cast<double>(n) * price(c);
    money.push_back(v);
  }

  Plan pl;
  // ---- 因子目标: 范围内且有成员的 = 各成员等权一份, 否则 = 理论 ----
  for (const Factor &f : factors) {
    Bal t = f.theo;
    if (f.on && f.members) {
      assert(f.cap > 0);
      Bal m;
      for (const std::string &c : *f.members) {
        if (cfg.lock.contains(c))
          continue;
        const int64_t step = rule::kBoardDefs[rule::board_of(c)].lot.step;
        const double n = money[f.pool] * f.weight / f.cap / ref_of(quote_at(quotes, c), c) / static_cast<double>(step);
        if (const int64_t q = std::llround(n) * step; q > 0)
          m[c] = q;
      }
      if (!codes)
        t = std::move(m);
      else
        for (const std::string &c : *codes)
          if (const int64_t q = at(m, c))
            t[c] = q;
          else
            t.erase(c);
    }
    pl.tgt.push_back(std::move(t));
  }
  // ---- 未分配 = 实际 − Σ 理论 (调仓不动; live/trade/Attrib.hpp free_of) ----
  std::vector<const Bal *> theo;
  for (const Factor &f : factors)
    theo.push_back(&f.theo);
  pl.free = attrib::free_of(bal0, theo, cfg.lock);
  const auto kept = [&](const std::string &c) { return at(pl.free, c); };
  // ---- 单票上限: 超了按比例削范围内因子的目标 ----
  for (const std::string &c : all) {
    const int64_t step = rule::kBoardDefs[rule::board_of(c)].lot.step;
    const int64_t lim = static_cast<int64_t>(cfg.cap * assets / price(c) / static_cast<double>(step)) * step;
    int64_t tot = kept(c), adj = 0;
    for (size_t k = 0; k < factors.size(); ++k) {
      const int64_t v = at(pl.tgt[k], c);
      tot += v;
      adj += factors[k].on ? v : 0;
    }
    if (tot <= lim)
      continue;
    pl.capped.insert(c);
    if (!adj)
      continue;
    const double r = static_cast<double>(std::max<int64_t>(0, lim - (tot - adj))) / static_cast<double>(adj);
    for (size_t k = 0; k < factors.size(); ++k)
      if (const int64_t v = at(pl.tgt[k], c); factors[k].on && v) {
        if (const int64_t q = static_cast<int64_t>(static_cast<double>(v) * r / static_cast<double>(step)) * step)
          pl.tgt[k][c] = q;
        else
          pl.tgt[k].erase(c);
      }
  }
  // ---- 动哪些 → 账户目标 ----
  const bool every = !codes && std::ranges::all_of(factors, &Factor::on);
  for (const std::string &c : all) {
    bool touch = codes ? codes->contains(c) : every;
    for (size_t k = 0; !codes && !touch && k < factors.size(); ++k)
      touch = factors[k].on && (at(pl.tgt[k], c) > 0 || at(factors[k].theo, c) > 0);
    if (!touch)
      continue;
    int64_t w = kept(c);
    for (const Bal &t : pl.tgt)
      w += at(t, c);
    pl.want[c] = w;
  }

  // ---- 卖: 按目标 = 动的各只卖到目标 (有融资负债的不卖); 手拖 / 按比例 = sells ----
  std::map<std::string, int64_t> sells;
  std::map<std::string, std::string> stay;
  if (cfg.how == How::Target) {
    for (const Position &h : positions.list) {
      const auto w = pl.want.find(h.code);
      if (w == pl.want.end() || w->second >= h.balance)
        continue;
      const Term *t = terms.find(h.code);
      if (!in_scope(cfg.sell.scope, t && t->financeable))
        continue;
      if (const Debt *d = s.debts.find(h.code); d && d->amount > 0) {
        pl.frozen.insert(h.code);
        stay[h.code] = "有融资负债: 自动换手不卖 (卖了回款先还负债, 被迫降杠杆), 手动卖";
        continue;
      }
      const auto [lt, step] = rule::kBoardDefs[rule::board_of(h.code)].lot;
      const Hold x{.avail = h.available, .price = ref_of(quote_at(quotes, h.code), h.code), .lot = lt, .step = step};
      const int64_t over = h.balance - w->second;
      if (w->second > 0 && static_cast<double>(over) * x.price <= band) {
        stay[h.code] = strf("超配在偏离带内 (总资产 %g%%)", rule::kRebalBand * 100);
        continue;
      }
      if (const int64_t n = w->second == 0 ? snap(x, cfg.unit, static_cast<double>(x.avail)) : snap(x, cfg.unit, static_cast<double>(over), true); n > 0)
        sells[h.code] = n;
    }
  } else {
    sells = cfg.sells;
  }
  pl.holds = sells_of(positions, s.debts, quotes, terms, cfg, sells);
  std::vector<Order> sold;
  double proceeds = 0;
  for (Hold &h : pl.holds) {
    if (const auto i = stay.find(h.code); i != stay.end())
      h.stay = i->second;
    if (h.leg.order) {
      sold.push_back(*h.leg.order);
      proceeds += h.leg.order->amount - h.leg.order->slip - h.leg.order->fee;
      pl.R += h.leg.order->fin;
    }
  }
  Bal bal = bal0;
  for (const Order &o : sold)
    bal[o.code] -= o.qty;
  // 卖后: 回款先还本只负债 (R), 余下进现金
  pl.C = account.cash + proceeds - pl.R;
  const Keyed<Debt> debts1 = repaid(s.debts, pl.holds);
  // 可用保证金按读时校准: 读时客户端 X 已含读时的现金与利息, 只把持仓部分 S 从 (读时持仓, 读时负债, 读时现价 px0) 换到 (持仓, 负债, 现价 px);
  //   卖前卖后同一组代码 (卖光的留 0 股, 还清的留 0 负债), 现价同一份
  const double S0 = pledge(bal0, s.debts, px0, terms);
  const double X_now = account.avail + pledge(bal0, s.debts, px, terms) - S0;
  pl.X = account.avail + pledge(bal, debts1, px, terms) - margin_delta(debts1, s.debts, terms) - S0 + proceeds - pl.R;

  // ---- 池的钱: 卖单回款归池 (见文件头) → 各池预算 ----
  const size_t P = pools.size();
  const auto deficit = [&](size_t k, const std::string &c) { return factors[k].on ? std::max<int64_t>(0, at(pl.tgt[k], c) - at(factors[k].theo, c)) : 0; };
  const auto surplus = [&](size_t k, const std::string &c) { return factors[k].on ? std::max<int64_t>(0, at(factors[k].theo, c) - at(pl.tgt[k], c)) : 0; };
  std::vector<double> back(P, 0.0);
  for (const Order &o : sold) {
    std::vector<int64_t> q(P, 0);
    int64_t left = o.qty;
    for (size_t k = 0; k < factors.size() && left > 0; ++k)
      if (const int64_t x = std::min(left, surplus(k, o.code)); x > 0)
        q[factors[k].pool] += x, left -= x;
    for (size_t p = P; p-- > 0 && left > 0;)
      if (const int64_t x = std::min(left, at(pools[p].held, o.code) - q[p]); x > 0)
        q[p] += x, left -= x;
    for (size_t p = 0; p < P; ++p)
      back[p] += (o.amount - o.slip - o.fee) * static_cast<double>(q[p]) / static_cast<double>(o.qty);
  }
  for (size_t p = 0; p < P; ++p)
    pl.budget.push_back(std::max(0.0, pools[p].cash + back[p]) * cfg.pct / 100);

  // ---- 缺口: 动的各只里目标高于卖后持仓的; 按池分 ----
  std::vector<Gap> gaps;
  for (const auto &[c, w] : pl.want) {
    const int64_t h1 = at(bal, c);
    if (w <= h1)
      continue;
    const Term *t = terms.find(c);
    Target row{.code = c, .name = t ? t->name : "", .why = why(t), .financeable = t && t->financeable};
    if (t) {
      row.ratio = t->ratio;
      row.rate = t->rate;
    }
    if (row.why.empty()) {
      const Quote &q = quote_at(quotes, c);
      const double r = ref_of(q, c);
      const auto [lt, step] = rule::kBoardDefs[rule::board_of(c)].lot;
      const int64_t n = least(r, cfg.unit, lt, step);
      const double min = static_cast<double>(n) * buy_price(q, cfg.price, n);
      row.held = static_cast<double>(h1) * q.price;
      row.need = static_cast<double>(w - h1) * r;
      std::vector<double> part(P, 0.0); // 按缺口分, 都没有缺口即按目标分
      for (size_t k = 0; k < factors.size(); ++k)
        part[factors[k].pool] += static_cast<double>(deficit(k, c));
      if (std::ranges::all_of(part, [](double x) { return x == 0; }))
        for (size_t k = 0; k < factors.size(); ++k)
          part[factors[k].pool] += factors[k].on ? static_cast<double>(at(pl.tgt[k], c)) : 0.0;
      const double sum = std::accumulate(part.begin(), part.end(), 0.0);
      if (!in_scope(cfg.buy, row.financeable))
        row.skip = strf("不在买的范围 (%s)", kScopeNames[static_cast<int>(cfg.buy)]);
      else if (h1 > 0 && *row.need <= band)
        row.skip = strf("缺口在偏离带内 (总资产 %g%%)", rule::kRebalBand * 100);
      else if (*row.need < min)
        row.skip = "缺口不足最小单元";
      else if (sum <= 0)
        row.skip = "不归任何池的因子 (没有池的钱可花)";
      else {
        for (double &x : part)
          x /= sum;
        gaps.push_back({pl.targets.size(), *row.need, min, n, std::move(part)});
      }
    }
    pl.targets.push_back(std::move(row));
  }
  // ---- 补齐率: 各池按自己的预算, 合计另不超卖后账户现金 × pct ----
  const double rate = 1 + fee(1, kBuy, cfg.fee);
  std::vector<double> owe(P, 0.0);
  for (const Gap &g : gaps)
    for (size_t p = 0; p < P; ++p)
      owe[p] += g.need * g.part[p] * rate;
  for (size_t p = 0; p < P; ++p)
    pl.fill.push_back(owe[p] > pl.budget[p] ? pl.budget[p] / owe[p] : 1.0);
  const auto wants = [&](const Gap &g) {
    double a = 0;
    for (size_t p = 0; p < P; ++p)
      a += pl.fill[p] * g.part[p];
    return a * g.need;
  };
  double spend = 0, need = 0;
  for (const Gap &g : gaps)
    spend += wants(g) * rate, need += g.need;
  if (const double cash = std::max(0.0, pl.C) * cfg.pct / 100; spend > cash)
    for (double &f : pl.fill)
      f *= cash / spend;
  pl.gaps = static_cast<int>(gaps.size());
  std::vector<Order> bought;
  double got = 0;
  for (const Gap &g : gaps) {
    Target &row = pl.targets[g.row];
    row.leg.want = wants(g);
    if (row.leg.want < g.min) {
      row.leg.skip = strf("池的钱不够: 补到 %.0f%% 不足最小单元", row.leg.want / g.need * 100);
      continue;
    }
    got += row.leg.want;
    const Quote &q = quote_at(quotes, row.code);
    const int64_t n = qty_of(q, cfg.price, row.leg.want, rule::kBoardDefs[rule::board_of(row.code)].lot.step);
    row.leg.order = leg(q, kBuy, n, g.least, buy_price(q, cfg.price, n), *terms.find(row.code), cfg.fee, row.leg.skip);
    if (row.leg.order)
      bought.push_back(*row.leg.order);
  }
  pl.alpha = need > 0 ? got / need : 1;
  pl.picked = static_cast<int>(bought.size());

  double buy_cost = 0;
  for (const Order &o : sold)
    pl.cost += o.slip + o.fee;
  for (const Order &o : bought)
    pl.use += o.amount, buy_cost += o.slip + o.fee;
  pl.cost += buy_cost;
  const double net = assets - account.debt;
  pl.now = sheet(assets, net, account.debt, account.cash, fin_mv(bal0, s.debts, px), X_now);
  pl.exp = sheet(assets - pl.cost - pl.R, net - pl.cost, account.debt - pl.R, pl.C - pl.use - buy_cost, fin_mv(bal, debts1, px),
                 bought.empty() ? std::optional<double>(pl.X) : std::nullopt);
  // ---- 抵消: 各因子各自下单 − 净额下单 ----
  for (const auto &[c, w] : pl.want) {
    int64_t each = 0;
    for (size_t k = 0; k < factors.size(); ++k)
      each += std::abs(at(pl.tgt[k], c) - at(factors[k].theo, c));
    pl.save += static_cast<double>(each - std::abs(w - at(bal0, c))) * price(c);
  }
  pl.save = std::max(0.0, pl.save);
  pl.orders = std::move(sold);
  pl.orders.insert(pl.orders.end(), bought.begin(), bought.end());
  for (const auto &[c, q] : quotes)
    pl.sec = std::max(pl.sec, q.sec);
  return pl;
}

Sheet now_of(const Snapshot &s) {
  const Account &a = s.account;
  Prices price;
  for (const Position &h : s.positions.list)
    price[h.code] = h.price;
  const double assets = assets_of(s, price);
  return sheet(assets, assets - a.debt, a.debt, a.cash, fin_mv(balances(s.positions), s.debts, price), a.avail);
}

nlohmann::json to_json(const Plan &p) {
  nlohmann::json orders = nlohmann::json::array();
  for (const Order &o : p.orders)
    orders.push_back(to_json(o));
  return {{"now", to_json(p.now)},
          {"exp", to_json(p.exp)},
          {"use", p.use},
          {"cost", p.cost},
          {"repay", p.R},
          {"after_sell", {{"C", p.C}, {"X", p.X}}},
          {"alpha", p.alpha},
          {"save", p.save},
          {"picked", p.picked},
          {"gaps", p.gaps},
          {"want", p.want},
          {"capped", p.capped},
          {"frozen", p.frozen},
          {"orders", orders},
          {"time", base::hms(p.sec)}};
}

nlohmann::json to_json(const Cfg &c) {
  const nlohmann::json sell{{"own", c.sell.parts.own}, {"fin", c.sell.parts.fin}, {"scope", kScopeNames[static_cast<int>(c.sell.scope)]}};
  return {{"how", spec(c.how).name}, {"sell", sell}, {"buy", kScopeNames[static_cast<int>(c.buy)]}, {"unit", c.unit}, {"pct", c.pct}, {"cap", c.cap}, {"px", kPriceModeNames[static_cast<int>(c.price)]}, {"sells", c.sells}, {"lock", c.lock}};
}

std::vector<std::string> lists() {
  std::vector<std::pair<std::filesystem::file_time_type, std::string>> v;
  for (const disk::Key &k : disk::list(disk::LiveListFile))
    v.emplace_back(std::filesystem::last_write_time(disk::path(disk::LiveListFile, k)), k.name);
  std::stable_sort(v.begin(), v.end(), [](const auto &a, const auto &b) { return a.first > b.first; });
  std::vector<std::string> out;
  for (auto &[t, n] : v)
    out.push_back(std::move(n));
  return out;
}

std::vector<std::string> read_list(const std::string &name) {
  std::vector<std::string> out;
  const bool ok = disk::load(disk::LiveListFile, {.name = name}, [&](const std::string &file) {
    std::string_view text = file;
    if (text.starts_with("\xEF\xBB\xBF"))
      text.remove_prefix(3);
    const auto trim = [](std::string_view s) {
      const size_t a = s.find_first_not_of(" \t\r");
      return a == std::string_view::npos ? std::string_view{} : s.substr(a, s.find_last_not_of(" \t\r") - a + 1);
    };
    std::vector<std::string> rows;
    size_t at = 0;
    while (at < text.size()) {
      size_t e = text.find('\n', at);
      if (e == std::string_view::npos)
        e = text.size();
      const std::string_view line = text.substr(at, e - at);
      at = e + 1;
      if (trim(line).empty())
        continue;
      rows.emplace_back(trim(line.substr(0, line.find(','))));
    }
    if (!rows.empty()) {
      std::string h = rows[0];
      std::transform(h.begin(), h.end(), h.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
      if (h == "code")
        rows.erase(rows.begin());
    }
    std::vector<std::string> v;
    std::unordered_set<std::string> seen;
    for (const std::string &r : rows) {
      disk::need(r.size() == 6 && std::all_of(r.begin(), r.end(), [](unsigned char c) { return std::isdigit(c) != 0; }), "名单里有非 6 位代码");
      if (seen.insert(r).second)
        v.push_back(r);
    }
    out = std::move(v);
    return true;
  });
  need(ok, "名单 %s 不在或读不回 (人写的件, 未动: 请修正)", name.c_str());
  return out;
}

} // namespace live::rebal
