#include "beta/risk/Crash.hpp"

#include "lib/base/thread/Exec.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <span>
#include <tuple>
#include <utility>

namespace beta::risk {

namespace {

using features::pool::Aid;
using features::pool::Strip;

float median_of(std::vector<float> &v) {
  if (v.empty())
    return kNaN;
  const auto mid = v.begin() + static_cast<std::ptrdiff_t>(v.size() / 2);
  std::nth_element(v.begin(), mid, v.end());
  return *mid;
}

// 池 p 在行 r 的成员 (pk 空 = 全A在市) 依次 fn(a)
template <class Fn>
void each_member(const Strip &t, const features::pool::Picks *pk, features::PoolId p, size_t r, Fn &&fn) {
  if (pk) {
    for (const Aid a : pk->of(p, t.dates[r]))
      fn(static_cast<size_t>(a));
    return;
  }
  const size_t A = t.A();
  for (size_t a = 0; a < A; ++a)
    if (t.cls[r * A + a] != features::pool::kOut)
      fn(a);
}
bool member(const Strip &t, const features::pool::Picks *pk, features::PoolId p, size_t r, size_t a) {
  if (pk) {
    const std::span<const Aid> m = pk->of(p, t.dates[r]);
    return std::ranges::binary_search(m, static_cast<Aid>(a));
  }
  return t.cls[r * t.A() + a] != features::pool::kOut;
}
bool within(base::Ymd d, base::Ymd lo, base::Ymd hi) { return (!lo || d >= lo) && (!hi || d <= hi); }
// 事件 (基准行 b) 相对起点 s 的召回类 (不在任何类 = kLeads)
int lead_of(int b, int s) { return b >= s - kLead && b <= s - 2 ? kLeadWarn : b == s - 1                ? kLeadSync
                                                                          : b >= s && b < s + kDropDays ? kLeadIn
                                                                                                        : kLeads; }

} // namespace

AssetEvents asset_events(const Windows &w) {
  const Events &ev = *w.events;
  std::vector<std::pair<uint32_t, std::pair<int32_t, CondId>>> at;
  for (size_t e = 0; e < ev.events.size(); ++e)
    if (const uint32_t v = w.win[e]; v != kNoWin)
      at.push_back({w.ws[v], {w.wb[v], ev.events[e].cond}});
  std::ranges::sort(at, [](const auto &x, const auto &y) { return std::tie(x.first, x.second.first) < std::tie(y.first, y.second.first); });
  return base::bucket(w.strip->A(), at, [](const auto &x) { return size_t{x.first}; }, [](const auto &x) { return x.second; });
}

std::shared_ptr<const Crashes> crashes(std::shared_ptr<const Tape> tp) {
  const Strip &t = *tp->strip;
  const int R = static_cast<int>(t.days());
  const size_t A = t.A();
  const auto g = [&](int r, size_t a) { return t.grow[static_cast<size_t>(r) * A + a]; };
  const auto listed = [&](int r, size_t a) { return t.cls[static_cast<size_t>(r) * A + a] != features::pool::kOut; };
  // 各起点 s 的超额跌基准: s − 1 在市成员 s − 1 → s + kDropDays − 1 收益的中位
  std::vector<float> med(static_cast<size_t>(R), kNaN);
  base::exec::ForkJoin ex(base::exec::fit(static_cast<size_t>(R)));
  ex.tasks(R, [&](int s, int) {
    if (s < 1 || s + kDropDays - 1 >= R)
      return;
    std::vector<float> v;
    for (size_t a = 0; a < A; ++a)
      if (listed(s - 1, a) && g(s - 1, a) > 0.0f && g(s + kDropDays - 1, a) > 0.0f)
        v.push_back(g(s + kDropDays - 1, a) / g(s - 1, a) - 1.0f);
    med[static_cast<size_t>(s)] = median_of(v);
  });
  const auto limit_at = [&](int s, size_t a) { return s + 1 < R && (tp->at(static_cast<size_t>(s), a) & kLimitDown) && (tp->at(static_cast<size_t>(s + 1), a) & kLimitDown); };
  const auto drop_at = [&](int s, size_t a) {
    return s >= 1 && s + kDropDays - 1 < R && g(s - 1, a) > 0.0f && g(s + kDropDays - 1, a) > 0.0f &&
           g(s + kDropDays - 1, a) / g(s - 1, a) - 1.0f - med[static_cast<size_t>(s)] <= kDropExcess;
  };
  std::vector<std::vector<Crash>> per(A);
  ex.tasks(static_cast<int>(A), [&](int ai, int) {
    const size_t a = static_cast<size_t>(ai);
    int last = -kDedupDays - 1;
    for (int s = 1; s < R; ++s) {
      if (s - last <= kDedupDays || !listed(s - 1, a) || !(limit_at(s, a) || drop_at(s, a)))
        continue;
      Crash c{static_cast<uint16_t>(a), s, 0, 0.0f};
      for (int k = s; k < s + kDropDays && k < R; ++k)
        c.kind |= (limit_at(k, a) ? kCrashLimit : 0) | (drop_at(k, a) ? kCrashDrop : 0);
      for (int k = s; k <= s - 1 + kAhead && k < R; ++k)
        if (g(s - 1, a) > 0.0f && g(k, a) > 0.0f)
          c.depth = std::min(c.depth, g(k, a) / g(s - 1, a) - 1.0f);
      per[a].push_back(c);
      last = s;
    }
  });
  auto out = std::make_shared<Crashes>();
  out->tape = std::move(tp);
  out->of.off.assign(1, 0);
  for (std::vector<Crash> &p : per) {
    for (const Crash &c : p) {
      out->of.v.push_back(static_cast<uint32_t>(out->list.size()));
      out->list.push_back(c);
    }
    out->of.off.push_back(static_cast<uint32_t>(out->of.v.size()));
  }
  return out;
}

CrashStat crash_stat(const Crashes &cr, const Windows &w, const AssetEvents &evs, const Study &st, const features::pool::Picks *pk, features::PoolId p, base::Ymd lo,
                     base::Ymd hi) {
  const Strip &t = *w.strip;
  assert(cr.tape->strip == w.strip);
  const size_t R = t.days(), A = t.A();
  CrashStat o;
  o.conds.resize(kCondCount);
  // 暴跌: 覆盖 / 召回
  std::vector<uint8_t> seen(kCondCount * kLeads);
  for (uint32_t i = 0; i < cr.list.size(); ++i) {
    const Crash &c = cr.list[i];
    if (!within(t.dates[static_cast<size_t>(c.s)], lo, hi) || !member(t, pk, p, static_cast<size_t>(c.s - 1), c.a))
      continue;
    ++o.n, o.limit += (c.kind & kCrashLimit) != 0, o.drop += (c.kind & kCrashDrop) != 0;
    std::fill(seen.begin(), seen.end(), 0);
    int first = kLeads;
    for (const auto &[b, cond] : evs[c.a]) {
      const int k = lead_of(b, c.s);
      if (k == kLeads)
        continue;
      first = std::min(first, k);
      if (!seen[cond * kLeads + static_cast<size_t>(k)]++)
        ++o.conds[cond].lead[k];
    }
    if (first < kLeads)
      ++o.cover[first];
    else
      o.bare.push_back(i);
  }
  std::ranges::sort(o.bare, {}, [&](uint32_t i) { return cr.list[i].depth; });
  // 精度: 计入的事件其后 kAhead 日内起跌
  for (size_t c = 0; c < kCondCount; ++c)
    for (uint32_t i = st.lo[c]; i < st.lo[c + 1]; ++i) {
      const uint32_t v = w.win[st.rows[i]];
      const size_t a = w.ws[v];
      const int b = w.wb[v];
      ++o.conds[c].events;
      for (const uint32_t k : cr.of[a])
        if (cr.list[k].s > b && cr.list[k].s <= b + kAhead) {
          ++o.conds[c].hit;
          break;
        }
    }
  // 基率: 池内行里其后 kAhead 日内起跌的
  std::vector<uint8_t> pre(R * A, 0);
  for (const Crash &c : cr.list)
    for (int r = std::max(0, c.s - kAhead); r < c.s; ++r)
      pre[static_cast<size_t>(r) * A + c.a] = 1;
  for (size_t r = 0; r + kAhead < R; ++r)
    if (within(t.dates[r], lo, hi))
      each_member(t, pk, p, r, [&](size_t a) { ++o.rows, o.pre += pre[r * A + a]; });
  return o;
}

Guard guard(const Crashes &cr, const Windows &w, const AssetEvents &evs, const std::vector<bool> &in, const features::pool::Picks *pk, features::PoolId p, base::Ymd lo,
            base::Ymd hi) {
  const Strip &t = *w.strip;
  const size_t R = t.days(), A = t.A();
  Guard o;
  std::vector<uint8_t> flag(R * A, 0);
  for (size_t a = 0; a < A; ++a)
    for (const auto &[b, cond] : evs[a])
      if (in[cond])
        for (int r = b + 1; r <= b + kConds[cond].hold && r < static_cast<int>(R); ++r)
          flag[static_cast<size_t>(r) * A + a] = 1;
  for (const Crash &c : cr.list) {
    if (!within(t.dates[static_cast<size_t>(c.s)], lo, hi) || !member(t, pk, p, static_cast<size_t>(c.s - 1), c.a))
      continue;
    bool warn = false, sync = false;
    for (const auto &[b, cond] : evs[c.a])
      if (in[cond])
        warn |= b >= c.s - kConds[cond].hold && b <= c.s - 2, sync |= b == c.s - 1;
    o.avoid += warn, o.sync += !warn && sync;
  }
  const auto fwd = [&](size_t r, size_t a) {
    const float g0 = t.grow[r * A + a], g1 = t.grow[(r + kAhead) * A + a];
    return g0 > 0.0f && g1 > 0.0f ? static_cast<double>(g1) / g0 - 1.0 : static_cast<double>(kNaN);
  };
  std::vector<size_t> mem;
  for (size_t r = 0; r < R; ++r) {
    if (!within(t.dates[r], lo, hi))
      continue;
    mem.clear();
    each_member(t, pk, p, r, [&](size_t a) { mem.push_back(a); });
    o.rows += mem.size();
    double s = 0.0;
    size_t n = 0;
    if (r + kAhead < R)
      for (const size_t a : mem)
        if (const double x = fwd(r, a); std::isfinite(x))
          s += x, ++n;
    for (const size_t a : mem) {
      if (!flag[r * A + a])
        continue;
      ++o.flagged;
      if (const double x = r + kAhead < R ? fwd(r, a) : static_cast<double>(kNaN); n && std::isfinite(x))
        o.fwd += x - s / static_cast<double>(n), ++o.fwd_n;
    }
  }
  return o;
}

} // namespace beta::risk
