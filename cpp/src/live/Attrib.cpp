#include "live/Attrib.hpp"

#include "rule/Sec.hpp" // 手数 (板块的 Lot)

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

Bal free_of(const Bal &bal, std::span<const Bal *const> theo, const std::set<std::string> &lock) {
  Bal out;
  for (const auto &[c, n] : bal) {
    if (lock.contains(c))
      continue;
    int64_t v = n;
    for (const Bal *t : theo)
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

Split split(const Snapshot &s, std::span<const Bal *const> theo, const std::set<std::string> &lock) {
  Split o{.account = rebal::now_of(s)};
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
  o.free = free_of(bal, theo, lock);
  return o;
}

bool reconcile(std::span<Bal *const> theo, const Bal &bal, std::vector<std::string> *cleared) {
  std::set<std::string> codes;
  for (const Bal *t : theo)
    for (const auto &[c, n] : *t)
      codes.insert(c);
  bool changed = false;
  for (const std::string &c : codes) {
    const int64_t has = at(bal, c);
    int64_t over = -has;
    for (const Bal *t : theo)
      over += at(*t, c);
    if (over > 0 && has == 0 && cleared)
      cleared->push_back(c);
    for (auto it = theo.rbegin(); it != theo.rend() && over > 0; ++it)
      if (const int64_t d = std::min(over, at(**it, c)); d > 0) {
        add(**it, c, -d);
        over -= d;
        changed = true;
      }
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
