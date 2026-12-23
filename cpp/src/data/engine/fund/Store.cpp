#include "data/engine/fund/Store.hpp"

#include "lib/base/file/Parquet.hpp"
#include "lib/disk/Disk.hpp"

#include <arrow/chunked_array.h>
#include <arrow/type.h>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <ctime>
#include <optional>

namespace data::fund {

namespace fs = std::filesystem;
namespace pq = base::parquet;

namespace {

const std::vector<Shard> kNoShards;

base::Local local_of(fs::file_time_type t) { return base::local_at(std::chrono::system_clock::to_time_t(std::chrono::clock_cast<std::chrono::system_clock>(t))); }

// avail_hour 0 → 恒 today (排程提前); 24 → 恒昨天 (全天涓流, 次日才完整)
Ymd horizon(int avail_hour, const Now &now) {
  return now.hour >= avail_hour ? now.today : base::add_days(now.today, -1);
}

// 不晚于 hz 的最近交易日 (日历未入盘时退回 hz)
Ymd trade_hz(Ymd hz, const std::vector<Ymd> &days) {
  const std::size_t k = base::upper(days, hz);
  return k == 0 ? hz : days[k - 1];
}

Ymd write_date(const Shard &sh) { return local_of(sh.mtime).date; }

// 分片末次写盘时的 horizon = 该次同步已拉到的日
Ymd synced(const Spec &s, const Shard &sh) {
  const base::Local l = local_of(sh.mtime);
  return horizon(s.avail_hour, {sh.mtime, l.date, l.sec / 3600});
}

fs::path shard_path(const Spec &s, Ymd at) {
  switch (s.shape) {
  case Shape::Meta:
    assert(at == 0);
    return disk::path(disk::FundMetaShard, {.name = s.name});
  case Shape::Month:
    assert(at >= 19000100 && at % 100 == 0);
    return disk::path(disk::FundShard, {.date = at, .name = s.name});
  case Shape::Daily:
    assert(at >= 19000101 && at % 100 != 0);
    return disk::path(disk::FundDay, {.date = at, .name = s.name});
  }
  assert(false && "shard_path: 未知形态");
  return {};
}

} // namespace

Now now() {
  const fs::file_time_type at = fs::file_time_type::clock::now();
  const base::Local l = local_of(at);
  return {at, l.date, l.sec / 3600};
}

Catalog::Catalog() {
  assert(disk::exists(disk::Fund) && "output/data/fund 缺失");
  const auto add = [&](disk::Node n, const disk::Key &k, Ymd at) {
    const fs::path p = disk::path(n, k);
    by_name_[k.name].push_back({at, n, k, p, fs::file_size(p), fs::last_write_time(p)});
  };
  for (const disk::Key &k : disk::list(disk::FundMetaShard))
    add(disk::FundMetaShard, k, 0);
  for (const disk::Key &k : disk::list(disk::FundShard))
    add(disk::FundShard, k, k.date);
  for (const disk::Key &k : disk::list(disk::FundDay))
    add(disk::FundDay, k, k.date);
  for (auto &[name, v] : by_name_)
    std::sort(v.begin(), v.end(), [](const Shard &a, const Shard &b) { return a.at < b.at; });
}

const std::vector<Shard> &Catalog::shards(std::string_view name) const {
  const auto it = by_name_.find(name);
  return it == by_name_.end() ? kNoShards : it->second;
}

const Shard *Catalog::find(std::string_view name, Ymd at) const {
  assert((at == 0 || at >= 19000100) && "Catalog::find: at 须为 0 / YYYYMM00 / YYYYMMDD");
  const std::vector<Shard> &v = shards(name);
  const auto it = std::lower_bound(v.begin(), v.end(), at, [](const Shard &s, Ymd x) { return s.at < x; });
  return (it != v.end() && it->at == at) ? &*it : nullptr;
}

Round::Round() : now(data::fund::now()), days(calendar(cat, now.today)) {}

std::vector<Slot> slots(const Spec &s, const Round &r) {
  assert(kSyncStart > 0 && kSyncStart <= r.now.today);
  const Ymd hz = horizon(s.avail_hour, r.now);
  const Ym open = base::ym_of(base::add_days(r.now.today, -kLookbackDays));
  const auto &shards = r.cat.shards(s.name);
  auto it = shards.begin();
  // 槽和分片都按 at 升序, 只走一遍。
  const auto match = [&](Ymd at) -> const Shard * {
    while (it != shards.end() && it->at < at)
      ++it;
    return it != shards.end() && it->at == at ? &*it : nullptr;
  };
  std::vector<Slot> out;
  out.reserve(shards.size());
  switch (s.shape) {
  case Shape::Meta: {
    const Shard *sh = match(0);
    if (s.vd.empty()) {
      const State st = !sh ? State::Missing : synced(s, *sh) >= hz ? State::Frozen
                                                                   : State::Stale;
      out.push_back({0, {}, sh, st});
    } else {
      out.push_back({0, {kSyncStart, trade_hz(hz, r.days)}, sh, !sh ? State::Missing : State::Open});
    }
    return out;
  }
  case Shape::Month:
    for (Ym m = base::ym_of(kSyncStart); m <= base::ym_of(r.now.today); m = base::next_ym(m)) {
      const Ymd at = month_at(m);
      const Ymd end = base::last_day(m);
      const Window w{std::max(kSyncStart, base::first_day(m)), std::min(end, hz)};
      const Shard *sh = match(at);
      const State st = !sh                                                    ? State::Missing
                       : m >= open                                            ? State::Open
                       : write_date(*sh) < base::add_days(end, kLookbackDays) ? State::Stale
                                                                              : State::Frozen;
      out.push_back({at, w, sh, st});
    }
    return out;
  case Shape::Daily:
    for (const Ymd d : r.days) {
      if (d > hz)
        break;
      if (d < kSyncStart)
        continue;
      const Shard *sh = match(d);
      const State st = !sh ? State::Missing : base::ym_of(d) >= open ? State::Open
                                                                     : State::Frozen;
      out.push_back({d, {d, d}, sh, st});
    }
    return out;
  }
  assert(false && "slots: 未知形态");
  return out;
}

Ymd mark(const Spec &s, const Shard &sh) {
  assert(!s.vd.empty() && "mark: vd 空的表无水位");
  const std::optional<Ymd> m = pq::max_yyyymmdd(sh.path, s.vd);
  if (!m)
    disk::bad(sh.node, sh.key, "parquet 读不回");
  return m.value_or(0);
}

Ymd covered(const Spec &s, const Catalog &cat, bool dense) {
  assert(s.shape != Shape::Daily && "covered: Daily 表按日文件判");
  if (s.shape == Shape::Meta) {
    assert(!dense && "covered: Meta 无逐日行");
    const Shard *sh = cat.find(s.name, 0);
    return !sh ? 0 : s.vd.empty() ? synced(s, *sh)
                                  : mark(s, *sh);
  }
  Ymd out = 0;
  Ym m = base::ym_of(kSyncStart);
  for (const Shard &sh : cat.shards(s.name)) {
    if (sh.at < month_at(m))
      continue;
    if (sh.at != month_at(m))
      break;
    const Ymd end = base::last_day(m);
    const Ymd through = synced(s, sh);
    if (through < end) {
      const Ymd last = mark(s, sh);
      if (s.snap != Snap::Day || !last)
        return std::max(out, std::min(end, dense ? last : std::max(last, through)));
    }
    out = end;
    m = base::next_ym(m);
  }
  return out;
}

std::shared_ptr<arrow::Table> read(const Shard &sh, const std::vector<std::string> &cols,
                                   const std::vector<std::string> &dict) {
  if (std::shared_ptr<arrow::Table> t = pq::read_table(sh.path, cols, dict))
    return t;
  disk::bad(sh.node, sh.key, "parquet 读不回");
  arrow::FieldVector fs;
  std::vector<std::shared_ptr<arrow::ChunkedArray>> cs;
  for (const std::string &c : cols) {
    fs.push_back(arrow::field(c, arrow::null()));
    cs.push_back(std::make_shared<arrow::ChunkedArray>(arrow::ArrayVector{}, arrow::null()));
  }
  return arrow::Table::Make(arrow::schema(std::move(fs)), std::move(cs), 0);
}

std::vector<Ymd> calendar(const Catalog &cat, Ymd today) {
  std::vector<Ymd> out, d;
  bool any = false; // 有读得回的分片 (读不回的已删, 全删 = 同未同步: 空)
  for (const Shard &sh : cat.shards("all_trading_days")) {
    pq::TableView v(read(sh, {"date", "market_code"}));
    if (v.rows() == 0)
      continue;
    any = true;
    v.col("date").yyyymmdd_all(d);
    const pq::Col mc = v.col("market_code");
    for (std::int64_t i = 0; i < v.rows(); ++i)
      if (mc.str(i) == "CN" && d[static_cast<std::size_t>(i)] > 0 && d[static_cast<std::size_t>(i)] <= today)
        out.push_back(d[static_cast<std::size_t>(i)]); // 排程提前含未来日, 截到 today
  }
  std::sort(out.begin(), out.end());
  out.erase(std::unique(out.begin(), out.end()), out.end());
  assert((!any || !out.empty()) && "all_trading_days 无 CN 行");
  return out;
}

void put(const Task &t, const std::shared_ptr<arrow::Table> &table) {
  const Spec &s = *t.spec;
  const fs::path p = shard_path(s, t.at);
  if (s.shape == Shape::Daily) {
    const auto vd = table->GetColumnByName(s.vd);
    assert(vd && table->num_rows() > 0 && "put: Daily 该日 0 行 (交易日远端未入库?)");
    std::vector<Ymd> d;
    for (const auto &chunk : vd->chunks()) {
      pq::Col(chunk).yyyymmdd_all(d);
      assert(std::all_of(d.begin(), d.end(), [day = t.at](Ymd x) { return x == day; }) && "put: Daily 行的日与任务日不符");
    }
    pq::write_table_atomic(p, table);
    return;
  }
  if (t.how == Write::Append) {
    assert(s.shape == Shape::Month && "put: 追加只有 Month 表");
    if (!pq::append_table_atomic(p, table))
      disk::bad(disk::FundShard, {.date = t.at, .name = s.name}, "追加: 旧分片读不回 / schema 不一致");
    return;
  }
  if (s.shape == Shape::Meta && s.snap == Snap::Day && table->num_rows() == 0) {
    assert(fs::exists(p) && "put: Meta·Day 首拉 0 行");
    fs::last_write_time(p, fs::file_time_type::clock::now()); // 新交易日远端未出: 保留现存快照, 探测计入 dedup
    return;
  }
  pq::write_table_atomic(p, table);
}

} // namespace data::fund
