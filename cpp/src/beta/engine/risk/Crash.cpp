#include "beta/engine/risk/Crash.hpp"

#include "lib/base/thread/Exec.hpp"
#include "lib/math/stat/Stat.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <span>
#include <tuple>
#include <utility>

namespace beta::risk {

namespace {

using features::pool::Strip;

enum Flag : uint8_t { kBefore = 1,
                      kSync = 2,
                      kWarn = 4 };

// 首日同步, 其后预警; 同股多件重叠时预警优先。只按交易日推进, 不在分界日截断。
void mark(const Windows &w, std::vector<uint8_t> &flags, const std::vector<bool> *pick) {
  const size_t A = w.strip->A(), R = w.strip->days();
  for (size_t e = 0; e < w.win.size(); ++e) {
    const CondId c = w.events->events[e].cond;
    const uint32_t v = w.win[e];
    if (v == kNoWin || (pick && !(*pick)[c]))
      continue;
    const size_t first = static_cast<size_t>(w.wb[v]) + 1;
    const size_t end = std::min(R, first + static_cast<size_t>(kConds[c].hold));
    for (size_t r = first; r < end; ++r)
      flags[r * A + w.ws[v]] |= r == first ? kSync : kWarn;
  }
}

// 事件 (基准行 b) 相对起点 s 的召回类 (不在任何类 = kLeads)
Lead lead_of(int b, int s) { return b >= s - kLead && b <= s - 2 ? kLeadWarn : b == s - 1                ? kLeadSync
                                                                           : b >= s && b < s + kDropDays ? kLeadIn
                                                                                                         : kLeads; }

using AssetEvents = base::Csr<std::pair<int32_t, CondId>>;
AssetEvents asset_events(const Windows &w) {
  const Events &ev = *w.events;
  std::vector<std::pair<uint32_t, std::pair<int32_t, CondId>>> at;
  for (size_t e = 0; e < ev.events.size(); ++e)
    if (const uint32_t v = w.win[e]; v != kNoWin)
      at.push_back({w.ws[v], {w.wb[v], ev.events[e].cond}});
  std::ranges::sort(at, [](const auto &x, const auto &y) { return std::tie(x.first, x.second.first) < std::tie(y.first, y.second.first); });
  return base::bucket(w.strip->A(), at, [](const auto &x) { return size_t{x.first}; }, [](const auto &x) { return x.second; });
}

} // namespace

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
    med[static_cast<size_t>(s)] = static_cast<float>(math::median(v));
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
  for (const auto &v : per)
    out->list.insert(out->list.end(), v.begin(), v.end());
  return out;
}

CrashIndex crash_index(const Crashes &cr, const Windows &w) {
  assert(cr.tape->strip == w.strip);
  const size_t A = w.strip->A();
  const AssetEvents events = asset_events(w);
  CrashIndex index;
  index.flags.resize(w.strip->days() * A);
  mark(w, index.flags, nullptr);
  for (const Crash &c : cr.list) {
    for (int r = std::max(0, c.s - kAhead); r < c.s; ++r)
      index.flags[static_cast<size_t>(r) * A + c.a] |= kBefore;
    const auto rows = events[c.a];
    auto it = std::ranges::lower_bound(rows, c.s - kLead, {}, [](const auto &x) { return x.first; });
    bool seen[kCondCount][kLeads] = {};
    for (; it != rows.end() && it->first < c.s + kDropDays; ++it) {
      const auto [b, cond] = *it;
      const Lead k = lead_of(b, c.s);
      assert(k < kLeads);
      if (!seen[cond][k]) {
        index.leads.v.emplace_back(cond, k);
        seen[cond][k] = true;
      }
    }
    index.leads.off.push_back(static_cast<uint32_t>(index.leads.v.size()));
  }
  return index;
}

CrashReport crash_report(const Crashes &cr, const Windows &w, const CrashIndex &index, const Study &full, const std::vector<bool> &pick,
                         const features::pool::Picks *pk, features::PoolId p) {
  const Strip &t = *w.strip;
  const size_t R = t.days(), A = t.A();
  assert(pick.size() == kCondCount && index.flags.size() == R * A);
  std::vector<uint8_t> selected(R * A);
  mark(w, selected, &pick);
  CrashReport out;
  out.conds.resize(kCondCount);
  for (size_t c = 0; c < kCondCount; ++c)
    for (uint32_t i = full.lo[c]; i < full.lo[c + 1]; ++i) {
      const uint32_t v = w.win[full.rows[i]];
      ++out.conds[c].events;
      out.conds[c].hit += (index.flags[static_cast<size_t>(w.wb[v]) * A + w.ws[v]] & kBefore) != 0;
    }

  // 暴跌按起点分期, 成员看前一行。召回看固定窗, 回避看各条件自己的标记日数。
  const auto avoid = [](Guard &g, uint8_t bits) {
    g.avoid += (bits & kWarn) != 0;
    g.sync += !(bits & kWarn) && (bits & kSync);
  };
  for (uint32_t i = 0; i < cr.list.size(); ++i) {
    const Crash &c = cr.list[i];
    const size_t r = static_cast<size_t>(c.s), at = r * A + c.a;
    if (!member(t, pk, p, r - 1, c.a))
      continue;
    Lead first = kLeads;
    for (const auto &[cond, k] : index.leads[i]) {
      ++out.conds[cond].lead[k];
      first = std::min(first, k);
    }
    if (first == kLeads && p == features::kAllPool)
      out.bare.push_back(i);
    for (PeriodId k : {kAll, period_of(t.dates[r])}) {
      CrashStat &s = out.by_period[k];
      ++s.n, s.limit += (c.kind & kCrashLimit) != 0, s.drop += (c.kind & kCrashDrop) != 0;
      if (first < kLeads)
        ++s.cover[first];
      avoid(s.selected, selected[at]);
      avoid(s.every, index.flags[at]);
    }
  }
  if (p == features::kAllPool) {
    assert(out.bare.size() == out.by_period[kAll].bare());
    std::ranges::sort(out.bare, {}, [&](uint32_t i) { return cr.list[i].depth; });
  }

  // 每行只走一次成员, 只留被标者的有效前瞻收益。末 kAhead 行只进标记率, 不进基率与前瞻均值。
  struct Forward {
    double ret;
    bool picked;
  };
  std::vector<Forward> marked;
  for (size_t r = 0; r < R; ++r) {
    const bool ahead = r + kAhead < R;
    size_t rows = 0, pre = 0, every = 0, chosen = 0, n = 0;
    double sum = 0;
    marked.clear();
    each_member(t, pk, p, r, [&](size_t a) {
      const size_t i = r * A + a;
      const bool flagged = (index.flags[i] & (kSync | kWarn)) != 0;
      ++rows, pre += (index.flags[i] & kBefore) != 0, every += flagged, chosen += selected[i] != 0;
      if (!ahead)
        return;
      const float x = t.grow[i], y = t.grow[i + kAhead * A];
      if (!(x > 0 && y > 0))
        return;
      const double ret = static_cast<double>(y) / x - 1.0;
      if (!std::isfinite(ret))
        return;
      sum += ret, ++n;
      if (flagged)
        marked.push_back({ret, selected[i] != 0});
    });
    const double mean = n ? sum / static_cast<double>(n) : 0.0;
    for (PeriodId k : {kAll, period_of(t.dates[r])}) {
      CrashStat &s = out.by_period[k];
      if (ahead)
        s.rows += rows, s.pre += pre;
      s.selected.rows += rows, s.selected.flagged += chosen;
      s.every.rows += rows, s.every.flagged += every;
      for (const auto &[ret, picked] : marked) {
        s.every.fwd += ret - mean, ++s.every.fwd_n;
        if (picked)
          s.selected.fwd += ret - mean, ++s.selected.fwd_n;
      }
    }
  }
  return out;
}

} // namespace beta::risk
