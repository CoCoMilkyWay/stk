#include "beta/risk/Event.hpp"

#include "data/api/Cninfo.hpp"
#include "data/fund/Axis.hpp"
#include "data/fund/Store.hpp"
#include "lib/base/file/Parquet.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/rule/Sec.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <iterator>
#include <string_view>
#include <tuple>

namespace beta::risk {

namespace {

namespace pq = base::parquet;

// secCode (可多码, ',' 分隔) 里首个 A 股 6 位码 → 轴码; 无 → 空
std::string code_of(std::string_view sec) {
  for (size_t i = 0; i < sec.size();) {
    const size_t j = std::min(sec.find(',', i), sec.size());
    const std::string_view c = sec.substr(i, j - i);
    if (c.size() == 6 && std::ranges::all_of(c, [](char x) { return x >= '0' && x <= '9'; }) && rule::board_of(c) != rule::kBoardNone)
      return rule::code_ex(c, rule::exch_of(c));
    i = j + 1;
  }
  return {};
}

std::string_view trim(std::string_view s) {
  const size_t a = s.find_first_not_of(" \t\r\n"), b = s.find_last_not_of(" \t\r\n");
  return a == std::string_view::npos ? std::string_view() : s.substr(a, b - a + 1);
}

// 一个分片里命中条件的公告
void docs_of(const data::fund::Shard &sh, const data::fund::AssetAxis &axis, std::vector<Doc> &out) {
  const pq::TableView t(data::fund::read(sh, {"secCode", "announcementTitle", "announcementTime", "adjunctUrl", "announcementType"}));
  if (t.rows() == 0)
    return;
  const pq::Col sec = t.col("secCode"), title = t.col("announcementTitle"), at = t.col("announcementTime"), url = t.col("adjunctUrl"), type = t.col("announcementType");
  for (int64_t i = 0; i < t.rows(); ++i) {
    if (data::api::cninfo::tab_of(type.str(i)) == data::api::cninfo::kRelation)
      continue;
    const std::string_view s = trim(title.str(i));
    const CondMask m = cond_mask(s);
    if (!m)
      continue;
    const std::string code = code_of(sec.str(i));
    const size_t id = code.empty() ? axis.size() : axis.find(code);
    const base::Ymd d = at.yyyymmdd(i);
    if (id == axis.size() || d == 0)
      continue;
    out.push_back({static_cast<uint32_t>(id), d, std::max(at.minute_of_day(i), 0), m, std::string(s), std::string(url.str(i))});
  }
}

} // namespace

uint64_t source_fp(const data::fund::Catalog &cat) {
  uint64_t h = base::hash::kFnv;
  for (const data::fund::Shard &sh : cat.shards("announcement"))
    h = base::hash::sep(base::hash::fnv_u64(base::hash::fnv_u64(base::hash::fnv_u64(h, static_cast<uint64_t>(sh.at)), sh.bytes),
                                            static_cast<uint64_t>(sh.mtime.time_since_epoch().count())));
  return h;
}

std::shared_ptr<const Events> scan(const data::fund::Catalog &cat, const features::pool::Cancel *cancel, const features::pool::Tick &tick) {
  const auto cancelled = [&] { return cancel && cancel->load(std::memory_order_relaxed); };
  const std::vector<data::fund::Shard> &shards = cat.shards("announcement");
  const data::fund::AssetAxis &axis = data::fund::asset_axis();
  std::vector<std::vector<Doc>> part(shards.size());
  if (tick.begin)
    tick.begin(shards.size());
  base::exec::ForkJoin ex(base::exec::fit(shards.size()));
  ex.tasks(static_cast<int>(shards.size()), [&](int i, int) {
    if (cancelled())
      return;
    docs_of(shards[static_cast<size_t>(i)], axis, part[static_cast<size_t>(i)]);
    if (tick.step)
      tick.step();
  });
  if (cancelled())
    return nullptr;

  auto out = std::make_shared<Events>();
  out->fp = source_fp(cat);
  for (std::vector<Doc> &p : part)
    out->docs.insert(out->docs.end(), std::make_move_iterator(p.begin()), std::make_move_iterator(p.end()));
  std::vector<Doc> &docs = out->docs;
  std::ranges::sort(docs, [](const Doc &a, const Doc &b) { return std::tie(a.d, a.minute, a.id, a.title) < std::tie(b.d, b.minute, b.id, b.title); });

  // 逐条件: 该条件的公告按 (id, 发布时刻) 排 → 首篇起 kDedupDays 个交易日内的并成一件 → 事件按 (事件日, id) 排
  const std::vector<base::Ymd> cal = data::fund::calendar(cat, base::today_ymd());
  assert(!cal.empty() && "交易日历未入盘");
  const auto day_of = [&](base::Ymd d) { return static_cast<int64_t>(base::lower(cal, d)); };
  struct Ep {
    Event e;
    std::vector<uint32_t> docs;
  };
  for (size_t c = 0; c < kCondCount; ++c) {
    out->lo[c] = static_cast<uint32_t>(out->events.size());
    std::vector<uint32_t> hit;
    for (uint32_t k = 0; k < docs.size(); ++k)
      if (docs[k].conds >> c & 1)
        hit.push_back(k);
    std::ranges::stable_sort(hit, {}, [&](uint32_t k) { return docs[k].id; });
    std::vector<Ep> eps;
    for (const uint32_t k : hit) {
      const Doc &x = docs[k];
      if (eps.empty() || eps.back().e.id != x.id || day_of(x.d) - day_of(eps.back().e.d) > kDedupDays)
        eps.push_back({{x.id, static_cast<uint8_t>(c), x.d}, {}});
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
