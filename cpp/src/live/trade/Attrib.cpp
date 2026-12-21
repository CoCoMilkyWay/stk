#include "live/trade/Attrib.hpp"

#include "lib/rule/Sec.hpp"     // 手数 (板块的 Lot)
#include "live/broker/Base.hpp" // fee

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdlib>
#include <set>

namespace live::attrib {

namespace {

int64_t at(const Bal &b, const std::string &c) {
  const auto i = b.find(c);
  return i == b.end() ? 0 : i->second;
}
// b[c] += d; 归零即删 (理论持股只存 > 0 的)
void add(Bal &b, const std::string &c, int64_t d) {
  const int64_t v = at(b, c) + d;
  assert(v >= 0);
  if (v)
    b[c] = v;
  else
    b.erase(c);
}
PoolRef ref_of(const PoolMut &p) { return {p.name, p.held, p.cash, {p.theo.begin(), p.theo.end()}, {p.due.begin(), p.due.end()}}; }
// 各池持有 (池序)
template <class P>
std::vector<const Bal *> helds(std::span<const P> pools) {
  std::vector<const Bal *> o;
  for (const P &p : pools)
    o.push_back(p.held);
  return o;
}

} // namespace

std::string whole(const Snapshot &s) {
  double mv = 0;
  for (const Position &h : s.positions.list) {
    if (!synced(h, s.fills.by_code.find(h.code)))
      return strf("%s 的今买 / 今卖与当日成交对不上 (两问之间又有成交)", h.code.c_str());
    mv += h.market_value;
  }
  const double gap = s.account.cash + mv - s.account.assets;
  if (std::abs(gap) > kWhole * std::max(s.account.assets, 1.0))
    return strf("现金 + 持仓市值与担保资产差 %.0f 元 (疑为持仓读漏)", gap);
  return {};
}

Bal free_of(const Bal &bal, std::span<const Bal *const> parts, const std::set<std::string> &lock) {
  Bal out;
  for (const auto &[c, n] : bal) {
    if (lock.contains(c))
      continue;
    int64_t v = n;
    for (const Bal *t : parts)
      v -= at(*t, c);
    if (v > 0)
      out[c] = v;
  }
  return out;
}

double Split::fin_of(const std::string &c) const {
  const auto i = fin.find(c);
  return i == fin.end() ? 0 : i->second;
}

const Bal &Split::free_in(const std::string &pool) const {
  static const Bal kNone;
  const auto i = free.find(pool);
  return i == free.end() ? kNone : i->second;
}

Split split(const Snapshot &s, std::span<const PoolRef> pools, const std::set<std::string> &lock) {
  Split o{.account = rebal::now_of(s), .out_cash = s.account.cash};
  Bal bal;
  for (const Position &h : s.positions.list) {
    if (h.balance <= 0)
      continue;
    bal[h.code] = h.balance;
    o.prices[h.code] = h.price;
    if (lock.contains(h.code))
      o.locks.push_back(h.code);
    if (const Debt *d = s.debts.find(h.code); d && d->qty > 0)
      o.fin[h.code] = static_cast<double>(std::min(d->qty, h.balance)) / static_cast<double>(h.balance);
  }
  std::vector<const Bal *> held;
  for (const PoolRef &p : pools) {
    held.push_back(p.held);
    o.out_cash -= *p.cash;
    if (Bal f = free_of(*p.held, p.theo, {}); !f.empty())
      o.free[*p.name] = std::move(f);
  }
  if (Bal f = free_of(bal, held, lock); !f.empty())
    o.free[""] = std::move(f);
  return o;
}

Bal sold(std::span<const PoolRef> pools, const Bal &bal) {
  Bal sum;
  for (const PoolRef &p : pools)
    for (const auto &[c, n] : *p.held)
      add(sum, c, n);
  Bal out;
  for (const auto &[c, n] : sum)
    if (const int64_t over = n - at(bal, c); over > 0)
      out[c] = over;
  return out;
}

Bal filled(std::span<const PoolRef> pools, const Bal &bal, const std::set<std::string> &lock) {
  Bal due;
  for (const PoolRef &p : pools)
    for (const Bal *d : p.due)
      for (const auto &[c, n] : *d)
        add(due, c, n);
  Bal out;
  for (const auto &[c, n] : free_of(bal, helds(pools), lock))
    if (const int64_t x = std::min(n, at(due, c)); x > 0)
      out[c] = x;
  return out;
}

bool reconcile(std::span<const PoolMut> pools, const Bal &bal, const std::set<std::string> &lock, const Prices &sell, const Prices &buy, const rule::Fee &f,
               const std::function<size_t(const std::string &)> &home, std::vector<std::string> *cleared) {
  std::vector<PoolRef> ref;
  for (const PoolMut &p : pools)
    ref.push_back(ref_of(p));
  bool changed = false;
  // 让: 从末位池起, 让出的按卖出价 (扣税费) 进该池现金
  for (auto [c, over] : sold(ref, bal)) {
    if (at(bal, c) == 0 && cleared)
      cleared->push_back(c);
    const double p = sell.at(c);
    for (auto it = pools.rbegin(); it != pools.rend() && over > 0; ++it)
      if (const int64_t d = std::min(over, at(*it->held, c)); d > 0) {
        const double amount = static_cast<double>(d) * p;
        add(*it->held, c, -d);
        *it->cash += amount - fee(amount, kSell, f);
        over -= d;
        changed = true;
      }
  }
  // 池内理论多于持有: 从末位因子起让
  for (const PoolMut &p : pools)
    for (const auto &[c, n] : theo_of(ref_of(p))) {
      int64_t over = n - at(*p.held, c);
      for (auto it = p.theo.rbegin(); it != p.theo.rend() && over > 0; ++it)
        if (const int64_t d = std::min(over, at(**it, c)); d > 0) {
          add(**it, c, -d);
          over -= d;
          changed = true;
        }
    }
  // 补成: 池外未分配先按序补给等成交的因子 (本池现金付成交额 + 税费)
  for (auto [c, left] : filled(ref, bal, lock))
    for (const PoolMut &p : pools)
      for (size_t j = 0; j < p.theo.size() && left > 0; ++j)
        if (const int64_t x = std::min(left, at(*p.due[j], c)); x > 0) {
          const double amount = static_cast<double>(x) * buy.at(c);
          add(*p.due[j], c, -x), add(*p.theo[j], c, x), add(*p.held, c, x);
          *p.cash -= amount + fee(amount, kBuy, f);
          left -= x;
          changed = true;
        }
  // 进池: 余下的池外未分配在某池的成分里 (黏性, 不动现金)
  for (const auto &[c, n] : free_of(bal, helds(pools), lock))
    if (const size_t k = home(c); k != kNoPool) {
      add(*pools[k].held, c, n);
      changed = true;
    }
  return changed;
}

void write_back(std::span<Bal *const> theo, std::span<const Bal *const> tgt, const std::string &code, int64_t e) {
  assert(theo.size() == tgt.size());
  const size_t n = theo.size();
  const int64_t step = rule::kBoardDefs[rule::board_of(code)].lot.step;
  std::vector<int64_t> d(n);
  int64_t buy = 0, sell = 0;
  for (size_t k = 0; k < n; ++k) {
    d[k] = at(*tgt[k], code) - at(*theo[k], code);
    (d[k] > 0 ? buy : sell) += std::abs(d[k]);
  }
  const int64_t moved = std::min(buy, sell); // 内部划转
  // 一侧 (sign) 实现 real 股: 按各自缺口比例整步长向下, 余数依序补给没满的
  const auto give = [&](int sign, int64_t total, int64_t real) {
    if (!total || !real)
      return;
    std::vector<int64_t> q(n, 0);
    int64_t rest = real;
    for (size_t k = 0; k < n; ++k)
      if (d[k] * sign > 0) {
        q[k] = std::abs(d[k]) * real / total / step * step;
        rest -= q[k];
      }
    for (size_t k = 0; k < n && rest > 0; ++k)
      if (d[k] * sign > 0) {
        const int64_t t = std::min(rest, std::abs(d[k]) - q[k]);
        q[k] += t;
        rest -= t;
      }
    for (size_t k = 0; k < n; ++k)
      if (q[k])
        add(*theo[k], code, sign * q[k]);
  };
  give(1, buy, moved + std::clamp<int64_t>(e, 0, buy - moved));
  give(-1, sell, moved + std::clamp<int64_t>(-e, 0, sell - moved));
}

Bal theo_of(const PoolRef &p) {
  Bal sum;
  for (const Bal *t : p.theo)
    for (const auto &[c, n] : *t)
      add(sum, c, n);
  return sum;
}

void follow(const PoolMut &p, const Bal &was, const Prices &px, const std::map<std::string, int> &traded, const rule::Fee &f) {
  const Bal now = theo_of(ref_of(p));
  std::set<std::string> codes;
  for (const Bal *b : {&was, &now})
    for (const auto &[c, n] : *b)
      codes.insert(c);
  for (const std::string &c : codes) {
    const int64_t d = at(now, c) - at(was, c);
    if (!d)
      continue;
    const int s = d > 0 ? kBuy : kSell;
    const double amount = static_cast<double>(std::abs(d)) * px.at(c);
    const auto t = traded.find(c);
    const double cost = t != traded.end() && t->second == s ? fee(amount, s, f) : 0.0;
    add(*p.held, c, std::max(d, -at(*p.held, c)));
    *p.cash += s > 0 ? -(amount + cost) : amount - cost;
  }
}

std::vector<Claim> claim(std::span<const Want> wants, std::span<const Bal *const> theo, Bal free, const Prices &prices) {
  assert(wants.size() == theo.size());
  std::vector<Claim> out;
  for (size_t k = 0; k < wants.size(); ++k) {
    const Want &w = wants[k];
    int held = static_cast<int>(theo[k]->size());
    for (const std::string &c : w.cands) {
      if (held >= w.cap)
        break;
      const int64_t left = at(free, c);
      const auto p = prices.find(c);
      if (theo[k]->contains(c) || left <= 0 || p == prices.end())
        continue;
      const int64_t step = rule::kBoardDefs[rule::board_of(c)].lot.step;
      const int64_t q = std::min(left, static_cast<int64_t>(w.per / p->second / static_cast<double>(step)) * step);
      if (q <= 0)
        continue;
      out.push_back({k, c, q});
      add(free, c, -q);
      ++held;
    }
  }
  return out;
}

} // namespace live::attrib
