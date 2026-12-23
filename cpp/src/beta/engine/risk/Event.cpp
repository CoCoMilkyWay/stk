#include "beta/engine/risk/Event.hpp"

#include "beta/engine/risk/Fact.hpp"
#include "data/engine/asset/Notice.hpp"
#include "data/engine/fund/Axis.hpp"
#include "data/engine/fund/Store.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/thread/Exec.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <iterator>
#include <span>
#include <tuple>
#include <utility>

namespace beta::risk {

std::string notices_lack(const data::fund::Catalog &cat) {
  return cat.shards("announcement").empty() || data::asset::notice_months().empty() ? "本地无巨潮公告 (announcement 分片 / 按股月件): 先在 Data → Sync 同步巨潮资讯." : std::string();
}

uint64_t source_fp(uint64_t facts) { return base::hash::fnv_u64(base::hash::fnv_u64(base::hash::kFnv, data::asset::notices_fp()), facts); }

namespace {

bool starts(std::span<const base::Ymd> trade, const Event &first, uint32_t id, CondId c, base::Ymd d) {
  const int gap = kConds[c].gate == Gate::None ? std::min(kDedupDays, kConds[c].hold) : kDedupDays;
  return first.cond != c || first.id != id || base::lower(trade, d) > base::lower(trade, first.d) + static_cast<size_t>(gap);
}

using Reply = std::pair<uint32_t, size_t>; // 全局 id, 反应日下标

bool qualifies(Gate gate, const Doc &doc, const Tape &tp, std::span<const base::Ymd> trade, std::span<const Reply> replies) {
  const size_t cut = data::asset::react_at(trade, doc.d, doc.minute);
  if (!cut || (cut < trade.size() && trade[cut] == doc.d && doc.minute >= 9 * 60 + 15))
    return false;
  const auto &t = *tp.strip;
  const size_t a = t.axis.sub_of(doc.id), A = t.A();
  const size_t b = base::index(t.dates, trade[cut - 1]);
  if (a >= A || !b || b == t.days())
    return false;
  const NoticeDay &prev = tp.notice[(b - 1) * A + a];
  if (!prev.ordinary)
    return false;
  if (gate == Gate::TwoReplies) {
    const auto lo = std::ranges::lower_bound(replies, Reply{doc.id, cut - std::min(cut, kJointHistory)});
    const auto hi = std::ranges::lower_bound(replies, Reply{doc.id, cut});
    return hi - lo >= 2;
  }
  if (b < kJointHistory || !(tp.at(b, a) & kTraded))
    return false;
  const NoticeDay &day = tp.notice[b * A + a];
  const float turn = day.turn;
  const auto mean = [&](size_t n) {
    float sum = 0;
    for (size_t r = b - n; r < b; ++r)
      sum += tp.notice[r * A + a].turn;
    return sum / static_cast<float>(n);
  };
  const auto peak = [&](size_t n) {
    for (size_t r = b - n; r < b; ++r)
      if (!(turn > tp.notice[r * A + a].turn))
        return false;
    return true;
  };
  switch (gate) {
  case Gate::TurnSurge:
    return mean(5) >= .10f && turn >= 4 * mean(20);
  case Gate::RallyWarning:
    return turn >= .20f && t.rel(b - 20, b, a) > 1.60f;
  case Gate::RallyGap:
    return day.open > 0 && day.open < .96f * prev.pre && t.rel(b - 10, b, a) > 1.60f;
  case Gate::MultiLimit: {
    int ups = 0;
    for (size_t r = b - 20; r < b; ++r)
      ups += (tp.at(r, a) & kLimitUp) != 0;
    return turn >= .30f && ups >= 2;
  }
  case Gate::TurnPeak:
    return mean(5) >= .10f && peak(20);
  case Gate::BusyRally:
    return mean(5) >= .10f && t.rel(b - 20, b, a) - 1.0f > .30f;
  case Gate::LimitReply:
    return turn >= .15f && (tp.at(b - 1, a) & kLimitUp);
  case Gate::SellPeak60:
  case Gate::SellPeak20:
    return turn >= .10f && peak(gate == Gate::SellPeak60 ? 60 : 20);
  default:
    assert(false);
    return false;
  }
}

bool notices(std::span<const base::Ymd> trade, const Tape *tp, const CondDates *since, std::vector<Doc> &out, const std::atomic<bool> &cancel, base::Progress &prog) {
  base::Ymd from = 0;
  if (since) {
    for (size_t c = 0; c < kCondCount; ++c) {
      base::Ymd d = (*since)[c];
      if (!d || kConds[c].fact != Fact::Title)
        continue;
      if (kConds[c].gate == Gate::TwoReplies) {
        // 窗口左端反应日的公告可能在前一交易日盘后发布。
        const size_t r = base::lower(trade, d);
        d = trade[r - std::min(r, kJointHistory + 1)];
      }
      if (!from || d < from)
        from = d;
    }
    if (!from)
      return true;
  }
  const auto cancelled = [&] { return cancel.load(std::memory_order_relaxed); };
  std::vector<base::Ymd> months = data::asset::notice_months();
  std::erase_if(months, [&](base::Ymd m) { return m / 100 < from / 100; });
  if (months.empty())
    return true;
  const data::fund::AssetAxis &axis = data::fund::asset_axis();
  const base::keys::Rules &rules = cond_rules();
  struct Part {
    std::vector<Doc> docs;
    std::vector<Reply> replies;
  };
  std::vector<Part> part(months.size());
  prog.begin(base::Phase::Loading, months.size());
  base::exec::ForkJoin ex(base::exec::fit(months.size()));
  ex.tasks(static_cast<int>(months.size()), [&](int i, int) {
    if (cancelled())
      return;
    const data::asset::MonthNotices mn = data::asset::month_notices(months[static_cast<size_t>(i)]);
    Part &p = part[static_cast<size_t>(i)];
    std::vector<uint32_t> hit, blocked;
    for (size_t g = 0; g < mn.codes.size(); ++g) {
      const size_t id = axis.find(mn.codes[g]);
      if (id == axis.size())
        continue;
      for (const data::asset::Notice &n : mn.of[g]) {
        if (n.cat == data::asset::NoticeCat::Rel || n.d < from)
          continue;
        rules.match(n.title, hit, since ? nullptr : &blocked);
        if (!hit.empty() && hit.back() == kCondCount) {
          p.replies.emplace_back(static_cast<uint32_t>(id), data::asset::react_at(trade, n.d, n.minute));
          hit.pop_back();
        }
        if (!blocked.empty() && blocked.back() == kCondCount)
          blocked.pop_back();
        if (since)
          std::erase_if(hit, [&](uint32_t c) { return !(*since)[c] || n.d < (*since)[c]; });
        if (hit.empty() && blocked.empty())
          continue;
        Doc &doc = p.docs.emplace_back();
        doc.id = static_cast<uint32_t>(id);
        doc.d = n.d;
        doc.minute = n.minute;
        doc.conds.assign(hit.begin(), hit.end());
        if (!since) {
          doc.blocked.assign(blocked.begin(), blocked.end());
          doc.title = n.title;
          doc.url = n.url;
        }
      }
    }
    prog.publish(1);
  });
  if (cancelled())
    return false;
  // 按反应日合并同股多份回复, 不按事件冷却合并; 月件并行读取的先后不影响计数。
  std::vector<Reply> replies;
  size_t count = 0;
  for (const Part &p : part) {
    replies.insert(replies.end(), p.replies.begin(), p.replies.end());
    count += p.docs.size();
  }
  std::ranges::sort(replies);
  replies.erase(std::unique(replies.begin(), replies.end()), replies.end());
  out.reserve(count);
  for (Part &p : part) {
    if (cancelled())
      return false;
    for (Doc &doc : p.docs) {
      std::erase_if(doc.conds, [&](CondId c) {
        const Gate gate = kConds[c].gate;
        if (gate == Gate::None)
          return false;
        assert(tp);
        if (qualifies(gate, doc, *tp, trade, replies))
          return false;
        if (!since)
          doc.blocked.insert(std::ranges::lower_bound(doc.blocked, c), c);
        return true;
      });
      if (!doc.conds.empty() || !doc.blocked.empty())
        out.push_back(std::move(doc));
    }
  }
  return true;
}

} // namespace

bool scan_hits(std::span<const base::Ymd> trade, const Tape *tp, const CondDates &since, std::vector<Event> &hits, const std::atomic<bool> &cancel, base::Progress &prog) {
  std::vector<Doc> docs;
  if (!notices(trade, tp, &since, docs, cancel, prog))
    return false;
  for (const Doc &doc : docs)
    for (const CondId c : doc.conds)
      hits.push_back({doc.id, c, doc.d, doc.minute});
  std::ranges::sort(hits, {}, [](const Event &e) { return std::tuple(e.cond, e.id, e.d, e.minute); });
  size_t count = 0;
  for (const Event &e : hits)
    if (!count || starts(trade, hits[count - 1], e.id, e.cond, e.d))
      hits[count++] = e;
  hits.resize(count);
  return true;
}

std::shared_ptr<const Events> scan(std::span<const base::Ymd> trade, const Tape &tp, std::vector<Doc> facts, uint64_t fp, const std::atomic<bool> &cancel, base::Progress &prog) {
  auto out = std::make_shared<Events>();
  out->fp = fp;
  if (!notices(trade, &tp, nullptr, out->docs, cancel, prog))
    return nullptr;
  out->docs.insert(out->docs.end(), std::make_move_iterator(facts.begin()), std::make_move_iterator(facts.end()));
  std::vector<Doc> &docs = out->docs;
  std::ranges::sort(docs, [](const Doc &a, const Doc &b) { return std::tie(a.d, a.minute, a.id, a.title) < std::tie(b.d, b.minute, b.id, b.title); });

  // 审阅清单: 逐篇 (发布时刻升序) 落各条件的桶
  std::vector<std::pair<CondId, uint32_t>> at[kReviews];
  std::vector<CondId> groups;
  for (uint32_t k = 0; k < docs.size(); ++k) {
    const Doc &x = docs[k];
    groups.clear();
    for (const CondId c : x.conds)
      at[kReviewHit].push_back({c, k}), groups.push_back(kGroupOf[c]);
    for (const CondId c : x.blocked)
      at[kReviewBlocked].push_back({c, k});
    groups.erase(std::unique(groups.begin(), groups.end()), groups.end()); // conds 升序 ⇒ 组升序
    for (const CondId g : groups)
      for (size_t c = g; c < kCondCount && kGroupOf[c] == g; ++c)
        if (!std::ranges::binary_search(x.conds, static_cast<CondId>(c)))
          at[kReviewPeer].push_back({static_cast<CondId>(c), k});
  }
  for (int r = 0; r < kReviews; ++r)
    out->review[r] = base::bucket(kCondCount, at[r], [](const auto &p) { return size_t{p.first}; }, [](const auto &p) { return p.second; });

  // 逐条件: 该条件的公告按 (id, 发布时刻) 排 → 首篇起 kDedupDays 个交易日内的并成一件 → 事件按 (事件日, id) 排
  assert(!trade.empty() && "交易日历未入盘");
  struct Ep {
    Event e;
    std::vector<uint32_t> docs;
  };
  for (size_t c = 0; c < kCondCount; ++c) {
    out->lo[c] = static_cast<uint32_t>(out->events.size());
    const std::span<const uint32_t> hs = out->review[kReviewHit][c];
    std::vector<uint32_t> hit(hs.begin(), hs.end());
    std::ranges::stable_sort(hit, {}, [&](uint32_t k) { return docs[k].id; });
    std::vector<Ep> eps;
    for (const uint32_t k : hit) {
      const Doc &x = docs[k];
      if (eps.empty() || starts(trade, eps.back().e, x.id, static_cast<CondId>(c), x.d))
        eps.push_back({{x.id, static_cast<CondId>(c), x.d, x.minute}, {}});
      eps.back().docs.push_back(k);
    }
    std::ranges::sort(eps, [](const Ep &a, const Ep &b) { return std::tie(a.e.d, a.e.id) < std::tie(b.e.d, b.e.id); });
    for (Ep &ep : eps) {
      out->events.push_back(ep.e);
      out->of.v.insert(out->of.v.end(), ep.docs.begin(), ep.docs.end());
      out->of.off.push_back(static_cast<uint32_t>(out->of.v.size()));
    }
  }
  out->lo[kCondCount] = static_cast<uint32_t>(out->events.size());
  assert(out->of.size() == out->events.size());
  return out;
}

} // namespace beta::risk
