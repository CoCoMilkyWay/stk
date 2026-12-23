#include "beta/engine/risk/Event.hpp"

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
  return first.cond != c || first.id != id || base::lower(trade, d) > base::lower(trade, first.d) + static_cast<size_t>(std::min(kDedupDays, kConds[c].hold));
}

template <class T, class Add>
bool notices(base::Ymd since, bool review, std::vector<T> &out, const std::atomic<bool> &cancel, base::Progress &prog, const Add &add) {
  const auto cancelled = [&] { return cancel.load(std::memory_order_relaxed); };
  std::vector<base::Ymd> months = data::asset::notice_months();
  std::erase_if(months, [&](base::Ymd m) { return m / 100 < since / 100; });
  if (months.empty())
    return true;
  const data::fund::AssetAxis &axis = data::fund::asset_axis();
  const base::keys::Rules &rules = cond_rules();
  std::vector<std::vector<T>> part(months.size());
  prog.begin(base::Phase::Loading, months.size());
  base::exec::ForkJoin ex(base::exec::fit(months.size()));
  ex.tasks(static_cast<int>(months.size()), [&](int i, int) {
    if (cancelled())
      return;
    const data::asset::MonthNotices mn = data::asset::month_notices(months[static_cast<size_t>(i)]);
    std::vector<uint32_t> hit, blocked;
    for (size_t g = 0; g < mn.codes.size(); ++g) {
      const size_t id = axis.find(mn.codes[g]);
      if (id == axis.size())
        continue;
      for (const data::asset::Notice &n : mn.of[g]) {
        if (n.cat == data::asset::NoticeCat::Rel || n.d < since)
          continue;
        rules.match(n.title, hit, review ? &blocked : nullptr);
        if (hit.empty() && blocked.empty())
          continue;
        add(part[static_cast<size_t>(i)], static_cast<uint32_t>(id), n, hit, blocked);
      }
    }
    prog.publish(1);
  });
  if (cancelled())
    return false;
  for (auto &p : part)
    out.insert(out.end(), std::make_move_iterator(p.begin()), std::make_move_iterator(p.end()));
  return true;
}

} // namespace

bool scan_hits(std::span<const base::Ymd> trade, const CondDates &since, std::vector<Event> &hits, const std::atomic<bool> &cancel, base::Progress &prog) {
  base::Ymd from = 0;
  for (size_t c = 0; c < kCondCount; ++c)
    if (kConds[c].fact == Fact::Title && since[c] && (!from || since[c] < from))
      from = since[c];
  const auto add = [&](std::vector<Event> &part, uint32_t id, const data::asset::Notice &n, const auto &hit, const auto &) {
    for (const uint32_t c : hit)
      if (since[c] && n.d >= since[c])
        part.push_back({id, static_cast<CondId>(c), n.d});
  };
  if (from && !notices(from, false, hits, cancel, prog, add))
    return false;
  std::ranges::sort(hits, {}, [](const Event &e) { return std::tuple(e.cond, e.id, e.d); });
  size_t count = 0;
  for (const Event &e : hits)
    if (!count || starts(trade, hits[count - 1], e.id, e.cond, e.d))
      hits[count++] = e;
  hits.resize(count);
  return true;
}

std::shared_ptr<const Events> scan(std::span<const base::Ymd> trade, std::vector<Doc> facts, uint64_t fp, const std::atomic<bool> &cancel, base::Progress &prog) {
  auto out = std::make_shared<Events>();
  out->fp = fp;
  const auto add = [](std::vector<Doc> &part, uint32_t id, const data::asset::Notice &n, const auto &hit, const auto &blocked) {
    part.push_back({id, n.d, n.minute, std::vector<CondId>(hit.begin(), hit.end()), std::vector<CondId>(blocked.begin(), blocked.end()), n.title, n.url});
  };
  if (!notices(0, true, out->docs, cancel, prog, add))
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
        eps.push_back({{x.id, static_cast<CondId>(c), x.d}, {}});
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
