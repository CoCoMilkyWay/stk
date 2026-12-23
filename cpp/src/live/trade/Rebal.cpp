#include "live/trade/Rebal.hpp"

#include "lib/base/text/Str.hpp"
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
  const auto impact = slip(q, s, amount);
  Order o;
  static_cast<Sec &>(o) = x;
  o.side = s;
  o.credit = Credit::Plain;
  o.qty = n;
  o.price = price;
  o.amount = amount;
  o.slip = impact ? impact->cost : 0;
  o.fee = fee(amount, s, f);
  o.full = impact && impact->full;
  return o;
}

const Quote &quote_at(const Quotes &quotes, const std::string &code) {
  const auto it = quotes.find(code);
  assert(it != quotes.end());
  return it->second;
}

// 卖出数、滑杆与委托共用同一只的价、整手规则与可卖量
void sells_of(Plan &pl, const Snapshot &s, const Quotes &quotes, const Trial &trial, double band) {
  const Cfg &cfg = trial.cfg;
  pl.holds.reserve(s.positions.list.size());
  for (const Position &h : s.positions.list) {
    const Quote &q = quote_at(quotes, h.code);
    const Term *t = trial.terms.find(h.code);
    const double price = ref_of(q, h.code);
    const auto [lt, step] = rule::kBoardDefs[rule::board_of(h.code)].lot;
    const Debt *d = s.debts.find(h.code);
    Hold row{.code = h.code,
             .financeable = t && t->financeable,
             .ratio = t ? t->ratio : std::nullopt,
             .rate = t ? std::optional<double>(t->rate) : std::nullopt,
             .bal = h.balance,
             .avail = h.available,
             .own = h.balance - std::min<int64_t>(d ? d->qty : 0, h.balance),
             .debt = d ? d->amount : 0,
             .price = price,
             .lot = lt,
             .step = step};
    const bool locked = cfg.lock.contains(h.code);
    const bool allowed = !locked && in_scope(cfg.sell.scope, row.financeable);
    if (cfg.how == How::Target) {
      const int64_t want = pl.target(h.code, row.bal), over = row.bal - want;
      if (allowed && over > 0) {
        if (row.debt > 0) {
          pl.frozen.insert(h.code);
          row.stay = "有融资负债: 自动换手不卖 (卖了回款先还负债, 被迫降杠杆), 手动卖";
        } else if (want > 0 && static_cast<double>(over) * price <= band)
          row.stay = strf("超配在偏离带内 (总资产 %g%%)", rule::kRebalBand * 100);
        else
          row.sell = want ? snap(row, cfg.unit, static_cast<double>(over), true) : snap(row, cfg.unit, static_cast<double>(row.avail));
      }
    } else if (!locked)
      row.sell = at(cfg.sells, h.code);
    // 按比例: 卖的范围内即计入 bar 全长; 所选部分 part 与其今日卖得满的 full (只融资: 盖住融资部分的最少整步长股数, 超过可卖即全部可卖)
    if (cfg.how == How::Bar && allowed) {
      const Parts p = cfg.sell.parts;
      const int64_t fin = row.bal - row.own;
      row.span = row.bal;
      row.part = p.own && p.fin ? row.bal : p.own ? (row.own > 0 ? row.bal : 0)
                                        : p.fin   ? fin
                                                  : 0;
      row.full = p.fin && !p.own ? std::min(row.avail, (fin + step - 1) / step * step) : row.part > 0 ? row.avail
                                                                                                      : 0;
    }
    if (row.sell > 0) {
      const int64_t n = std::min(row.sell, row.avail);
      // 卖出设置是先前按当时的可卖定的, 可卖其后变了 (又有成交) 即可能不再合步长: 报出来, 不下
      need(n == row.avail || n % step == 0 || n % step == row.avail % step, "%s 卖 %lld 股不是 %lld 股的整数倍 (零股须一次卖完; 可卖已变, 重设卖出)",
           h.code.c_str(), static_cast<long long>(n), static_cast<long long>(step));
      // 全部可卖可含零股 (起卖 1 股); 按比例卖的卖满不管最小单元
      const double unit = cfg.how == How::Bar && n == row.avail ? 0 : cfg.unit;
      const int64_t min_n = n == row.avail ? least(price, unit, 1, 1) : least(price, unit, lt, step);
      row.leg.want = static_cast<double>(n) * price;
      row.leg.order = leg(q, kSell, n, min_n, order_price(q, kSell, cfg.price, row.leg.want).value_or(price), h, cfg.fee, row.leg.skip);
      if (Order *o = row.leg.order ? &*row.leg.order : nullptr)
        o->fin = std::min(o->amount - o->slip - o->fee, row.debt);
    }
    pl.holds.push_back(std::move(row));
  }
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

// 融资持仓市值: Σ min(负债数量, 持仓) × 价
double fin_mv(const Bal &bal, const Keyed<Debt> &debts, const Quotes &quotes) {
  double v = 0;
  for (const Debt &d : debts.list)
    if (const auto b = bal.find(d.code); b != bal.end())
      v += static_cast<double>(std::min(d.qty, b->second)) * quote_at(quotes, d.code).price;
  return v;
}

// 读时 ⇄ 试算: 券商现价 ⇄ 行情现价
double assets_of(const Snapshot &s, const Quotes *quotes) {
  double v = s.account.cash;
  for (const Position &h : s.positions.list)
    v += static_cast<double>(h.balance) * (quotes ? quote_at(*quotes, h.code).price : h.price);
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
//   margin_delta: 负债金额从 debts0 变到 debts1 的那部分 × 比例 (没变的抵消); 变动的负债缺比例时无法算出卖后保证金
double pledge(const Bal &bal, const Keyed<Debt> &debts, const Quotes &quotes, const Terms &terms) {
  double s = 0;
  for (const auto &[code, qty] : bal) {
    const Debt *d = debts.find(code);
    const double n = static_cast<double>(qty);
    const double dq = static_cast<double>(d ? d->qty : 0), amount = d ? d->amount : 0;
    const Term *t = terms.find(code);
    const double rate = t ? t->rate : 0, p = quote_at(quotes, code).price, fin = std::min(dq, n);
    const double x = fin * p - amount;
    s += rate * (n - fin) * p + (x > 0 ? rate * x : x);
  }
  return s;
}
std::optional<double> margin_delta(const Keyed<Debt> &debts1, const Keyed<Debt> &debts0, const Terms &terms) {
  double s = 0;
  for (const Debt &d : debts1.list) {
    const Debt *d0 = debts0.find(d.code);
    const double da = d.amount - (d0 ? d0->amount : 0);
    if (da == 0)
      continue;
    const Term *t = terms.find(d.code);
    if (!t || !t->ratio)
      return std::nullopt;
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

bool covers(const Snapshot &s, const Quotes &quotes) {
  const auto has = [&](const Sec &x) { return quotes.contains(x.code); };
  return std::ranges::all_of(s.positions.list, has) && std::ranges::all_of(s.debts.list, has);
}

std::optional<Plan> plan(const Snapshot &s, const Quotes &px0, const Quotes &quotes, const Trial &trial) {
  const auto &[terms, cfg, pools, factors, codes] = trial;
  assert(std::ranges::all_of(factors, [&](const Factor &f) { return f.pool < pools.size(); }));
  if (!covers(s, quotes))
    return std::nullopt;
  Plan pl;
  const Account &account = s.account;
  // 保证金按持仓与负债的并集算; 只有负债的记 0 股, 不因此列入调仓范围
  Bal bal0;
  for (const Position &h : s.positions.list) {
    bal0.emplace(h.code, h.balance);
    pl.by_code.try_emplace(h.code);
  }
  for (const Debt &d : s.debts.list)
    bal0.try_emplace(d.code, 0);
  const double assets = assets_of(s, &quotes);
  const double band = rule::kRebalBand * assets;
  std::vector<double> money; // [池] 池资金
  money.reserve(pools.size());
  for (const Pool &p : pools) {
    double v = p.cash;
    for (const auto &[c, n] : p.held) {
      const auto q = quotes.find(c);
      if (q == quotes.end())
        return std::nullopt;
      v += static_cast<double>(n) * q->second.price;
    }
    money.push_back(v);
  }

  // 按资金序逐因子写入各只。本因子已有理论即补在末行, 范围外沿用理论。
  std::vector<const Bal *> theo;
  theo.reserve(factors.size());
  const auto selected = [&](const std::string &c) { return !codes || codes->contains(c); };
  for (size_t k = 0; k < factors.size(); ++k) {
    const Factor &f = factors[k];
    theo.push_back(&f.theo);
    const bool adjust = f.on && f.members;
    for (const auto &[c, n] : f.theo)
      pl.by_code[c].push_back({k, n, adjust && selected(c) ? 0 : n});
    if (!adjust)
      continue;
    assert(f.cap > 0);
    const double per = money[f.pool] * f.weight / f.cap;
    for (const std::string &c : *f.members) {
      if (cfg.lock.contains(c))
        continue;
      auto &xs = pl.by_code[c];
      if (!selected(c))
        continue;
      const auto q = quotes.find(c);
      if (q == quotes.end())
        return std::nullopt;
      const int64_t step = rule::kBoardDefs[rule::board_of(c)].lot.step;
      const int64_t n = std::llround(per / ref_of(q->second, c) / static_cast<double>(step)) * step;
      if (n <= 0)
        continue;
      if (!xs.empty() && xs.back().factor == k)
        xs.back().tgt = n;
      else
        xs.push_back({k, 0, n});
    }
  }
  const Bal free = attrib::free_of(bal0, theo, cfg.lock);
  // 单票封顶、账户目标、抵消都只看这只的因子; 未分配和范围外的份额不削
  const bool every = !codes && std::ranges::all_of(factors, &Factor::on);
  for (auto &[c, xs] : pl.by_code) {
    if (cfg.lock.contains(c))
      continue;
    const auto q = quotes.find(c);
    if (q == quotes.end())
      return std::nullopt;
    const double px = ref_of(q->second, c);
    const int64_t step = rule::kBoardDefs[rule::board_of(c)].lot.step;
    const int64_t lim = static_cast<int64_t>(cfg.cap * assets / px / static_cast<double>(step)) * step;
    const int64_t kept = at(free, c);
    int64_t fixed = kept, adj = 0;
    for (const auto &x : xs)
      (factors[x.factor].on ? adj : fixed) += x.tgt;
    if (fixed + adj > lim) {
      pl.capped.insert(c);
      if (adj) {
        const double r = static_cast<double>(std::max<int64_t>(0, lim - fixed)) / static_cast<double>(adj);
        for (auto &x : xs)
          if (factors[x.factor].on)
            x.tgt = static_cast<int64_t>(static_cast<double>(x.tgt) * r / static_cast<double>(step)) * step;
        std::erase_if(xs, [](const Allocation &x) { return !x.theo && !x.tgt; });
      }
    }
    bool touch = codes ? codes->contains(c) : every;
    int64_t w = kept, gross = 0;
    for (const auto &x : xs) {
      touch |= !codes && factors[x.factor].on;
      w += x.tgt;
      gross += std::abs(x.tgt - x.theo);
    }
    if (touch) {
      pl.want.emplace(c, w);
      pl.save += static_cast<double>(gross - std::abs(w - at(bal0, c))) * px;
    }
  }
  pl.save = std::max(0.0, pl.save);

  sells_of(pl, s, quotes, trial, band);
  Bal bal = bal0;
  double proceeds = 0;
  for (const Hold &h : pl.holds) {
    if (h.leg.order) {
      const Order &o = *h.leg.order;
      pl.orders.push_back(o);
      bal[o.code] -= o.qty;
      proceeds += o.amount - o.slip - o.fee;
      pl.R += o.fin;
      pl.cost += o.slip + o.fee;
    }
  }
  // 卖后: 回款先还本只负债 (R), 余下进现金
  pl.C = account.cash + proceeds - pl.R;
  const Keyed<Debt> debts1 = repaid(s.debts, pl.holds);
  // 可用保证金按读时校准: 读时客户端 X 已含读时的现金与利息, 只把持仓部分 S 从 (读时持仓, 读时负债, 读时现价 px0) 换到 (持仓, 负债, 现价 px);
  //   卖前卖后同一组代码 (卖光的留 0 股, 还清的留 0 负债), 现价同一份
  const double S0 = pledge(bal0, s.debts, px0, terms);
  const double X_now = &quotes == &px0 ? account.avail : account.avail + pledge(bal0, s.debts, quotes, terms) - S0;
  if (const auto delta = margin_delta(debts1, s.debts, terms))
    pl.X = account.avail + pledge(bal, debts1, quotes, terms) - *delta - S0 + proceeds - pl.R;

  // ---- 池的钱: 卖单回款归池 (见文件头) → 各池预算 ----
  const size_t P = pools.size();
  const auto gap = [&](const Allocation &x, int side) {
    return factors[x.factor].on ? std::max<int64_t>(0, side * (x.tgt - x.theo)) : 0;
  };
  std::vector<double> back(P, 0.0);
  std::vector<int64_t> q(P);
  for (const Order &o : pl.orders) {
    std::ranges::fill(q, 0);
    int64_t left = o.qty;
    for (const auto &x : pl.by_code.at(o.code))
      if (const int64_t n = std::min(left, gap(x, kSell)); n > 0)
        q[factors[x.factor].pool] += n, left -= n;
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
    Target row{.code = c, .why = why(t)};
    if (row.why.empty()) {
      assert(t);
      const Quote &q = quote_at(quotes, c);
      const double r = ref_of(q, c);
      const auto [lt, step] = rule::kBoardDefs[rule::board_of(c)].lot;
      const int64_t n = least(r, cfg.unit, lt, step);
      const double min = static_cast<double>(n) * buy_price(q, cfg.price, n);
      const double need = static_cast<double>(w - h1) * r;
      if (!in_scope(cfg.buy, t->financeable))
        row.skip = strf("不在买的范围 (%s)", kScopeNames[static_cast<int>(cfg.buy)]);
      else if (h1 > 0 && need <= band)
        row.skip = strf("缺口在偏离带内 (总资产 %g%%)", rule::kRebalBand * 100);
      else if (need < min)
        row.skip = "缺口不足最小单元";
      else {
        const auto &xs = pl.by_code.at(c);
        std::vector<double> part(P, 0.0); // 按缺口分, 都没有缺口即按目标分
        for (const auto &x : xs)
          part[factors[x.factor].pool] += static_cast<double>(gap(x, kBuy));
        if (std::ranges::all_of(part, [](double x) { return x == 0; }))
          for (const auto &x : xs)
            if (factors[x.factor].on)
              part[factors[x.factor].pool] += static_cast<double>(x.tgt);
        const double sum = std::accumulate(part.begin(), part.end(), 0.0);
        if (sum <= 0)
          row.skip = "不归任何池的因子 (没有池的钱可花)";
        else {
          for (double &x : part)
            x /= sum;
          gaps.push_back({pl.targets.size(), need, min, n, std::move(part)});
        }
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
  double got = 0, buy_cost = 0;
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
    if (row.leg.order) {
      const Order &o = *row.leg.order;
      pl.orders.push_back(o);
      pl.use += o.amount;
      buy_cost += o.slip + o.fee;
      ++pl.picked;
    }
  }
  pl.alpha = need > 0 ? got / need : 1;
  pl.cost += buy_cost;
  const double net = assets - account.debt;
  pl.now = sheet(assets, net, account.debt, account.cash, fin_mv(bal0, s.debts, quotes), X_now);
  pl.exp = sheet(assets - pl.cost - pl.R, net - pl.cost, account.debt - pl.R, pl.C - pl.use - buy_cost, fin_mv(bal, debts1, quotes),
                 pl.picked ? std::nullopt : pl.X);
  for (const auto &[c, q] : quotes)
    pl.sec = std::max(pl.sec, q.sec);
  return pl;
}

Sheet now_of(const Snapshot &s) {
  const Account &a = s.account;
  const double assets = assets_of(s, nullptr);
  double fin = 0;
  for (const Debt &d : s.debts.list)
    if (const Position *h = s.positions.find(d.code))
      fin += static_cast<double>(std::min(d.qty, h->balance)) * h->price;
  return sheet(assets, assets - a.debt, a.debt, a.cash, fin, a.avail);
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
          {"after_sell", {{"C", p.C}, {"X", opt(p.X)}}},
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
    std::vector<std::string> rows;
    for (const std::string_view line : base::str::lines(text))
      if (!base::str::trim(line).empty())
        rows.emplace_back(base::str::trim(line.substr(0, line.find(','))));
    if (!rows.empty() && base::str::lower(rows[0]) == "code")
      rows.erase(rows.begin());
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
