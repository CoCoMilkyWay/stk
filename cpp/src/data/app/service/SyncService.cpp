// SyncService — 数据集统一后台流:
//   Sync   : plan 日历 → sync → plan 其余表 → sync → build
//   Audit  : plan 冻结月 → audit
//   Repair : repair 差异分片 → sync → plan 涉及月 → audit → build
#include "data/app/service/SyncService.hpp"

#include "data/engine/api/Bigquant.hpp"
#include "data/engine/fund/Audit.hpp"
#include "data/engine/fund/Remote.hpp"
#include "data/engine/fund/Store.hpp"
#include "data/engine/fund/Sync.hpp"
#include "features/engine/fund/Panel.hpp" // last_day
#include "lib/base/log/Tick.hpp"
#include "lib/base/os/Sys.hpp"
#include "lib/base/time/Date.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <deque>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace data::app {

namespace {

namespace tick = base::tick;
using fund::Client;
using fund::Grain;
using fund::grain_of;
using fund::group_of;
using fund::kEndpoints;
using fund::kLaneDefs;
using fund::kLanes;
using fund::kTrackBq;
using fund::Lane;
using fund::Round;
using fund::Shard;
using fund::Spec;
using fund::Task;
using fund::Ymd;
using fund::audit::Book;
using fund::audit::Frozen;
using fund::audit::Row;
using fund::audit::Sheet;
using fund::audit::Unit;

constexpr const char *kSec = "%Y-%m-%d %H:%M:%S";
constexpr const char *kMin = "%Y-%m-%d %H:%M";

std::string stamp(std::time_t t, const char *fmt) {
  const std::tm tm = base::local_tm(t);
  char buf[32];
  std::strftime(buf, sizeof(buf), fmt, &tm);
  return buf;
}

// "[tag] s" 整行一次写出 (各道各路并发打日志不交错)
void log_line(std::string_view tag, std::string_view s) {
  std::cout << std::string("[").append(tag).append("] ").append(s).append("\n") << std::flush;
}

AuditStat audit_stat_of(const Frozen &f, const Book &book) {
  const Sheet t = book.sheet(f);
  AuditStat st;
  st.frozen_months = f.versions.size();
  st.audited_months = t.months.size();
  for (const auto &[k, m] : t.months) {
    st.local_days += m.days;
    st.local_rows += m.rows;
    st.updated = std::max(st.updated, m.at);
  }

  // 同一组的各列差异相邻, 行数只计一次。
  Ymd prev = 0;
  for (const Row &row : t.rows) {
    if (row.key == prev)
      continue;
    ++st.bad_days;
    st.bad_months += base::ym_of(row.key) != base::ym_of(prev);
    st.remote_only_days += grain_of(row.key) == Grain::Day && row.local_n == 0;
    st.added += std::max<std::int64_t>(0, row.remote_n - row.local_n);
    st.removed += std::max<std::int64_t>(0, row.local_n - row.remote_n);
    prev = row.key;
  }
  if (fund::from<fund::Bq>(f.spec)) {
    st.repair_cells = static_cast<std::int64_t>(fund::audit::repair(f, t).size());
    st.full_cells = f.spec.shape == fund::Shape::Daily ? st.local_days + st.remote_only_days : static_cast<std::int64_t>(st.audited_months);
  }
  return st;
}

// 全表统一快照 (与 kSpecs 等长同序): 本地分片统计 + 核对统计同源产出
std::vector<TableStat> snapshot_tables(const Book &book, const Round &r) {
  std::vector<TableStat> out;
  out.reserve(fund::kSpecs.size());
  for (const Spec &s : fund::kSpecs) {
    TableStat st;
    const std::vector<Shard> &shards = r.cat.shards(s.name);
    if (!shards.empty()) {
      st.present = true;
      st.shards = shards.size();
      st.last_at = shards.back().at;
      auto newest = shards.front().mtime;
      for (const Shard &sh : shards) {
        st.bytes += sh.bytes;
        newest = std::max(newest, sh.mtime);
      }
      st.mtime = short_time(std::chrono::system_clock::to_time_t(std::chrono::clock_cast<std::chrono::system_clock>(newest)));
    }
    if (fund::audited(s))
      st.audit = audit_stat_of(Frozen(s, r), book);
    out.push_back(std::move(st));
  }
  return out;
}

// 表间轮转: 相邻单元来自不同表, 尽早暴露问题表
std::vector<Unit> interleave(std::vector<std::vector<Unit>> &tables) {
  std::size_t depth = 0, size = 0;
  for (const auto &t : tables) {
    depth = std::max(depth, t.size());
    size += t.size();
  }
  std::vector<Unit> out;
  out.reserve(size);
  for (std::size_t k = 0; k < depth; ++k)
    for (auto &t : tables)
      if (k < t.size())
        out.push_back(std::move(t[k]));
  return out;
}

template <class Batch>
std::size_t item_count(const Batch &batch) {
  std::size_t n = 0;
  for (const auto &items : batch)
    n += items.size();
  return n;
}

template <class Batch>
bool metered(const Batch &batch) {
  for (std::size_t l = 0; l < kLanes; ++l)
    if (!batch[l].empty() && kLaneDefs[l].track == kTrackBq)
      return true;
  return false;
}

// 只调度非空道; 第一道 / 第一路用调用线程。
template <class Batch, class Work>
bool lanes(const Batch &batch, int fund::LaneDef::*width, const Work &work) {
  std::array<bool, kLanes> cut{};
  const auto run = [&](std::size_t l) {
    const auto &def = kLaneDefs[l];
    assert(def.*width > 0 && "该道不参与此操作却有件");
    const auto w = std::min(static_cast<std::size_t>(def.*width), batch[l].size());
    log_line(def.tag, std::to_string(batch[l].size()) + " item(s) · " + std::to_string(w) + " 路");
    cut[l] = !work(Lane(l), batch[l], w);
    log_line(def.tag, cut[l] ? "cancelled" : "done");
  };
  {
    std::vector<std::jthread> ts;
    std::size_t first = kLanes;
    for (std::size_t l = 0; l < kLanes; ++l) {
      if (batch[l].empty())
        continue;
      if (first == kLanes)
        first = l;
      else
        ts.emplace_back(run, l);
    }
    if (first != kLanes)
      run(first);
  }
  return std::ranges::none_of(cut, std::identity{});
}

// 道内各路按序领件, 取消只在领件时生效。
template <class T, class Work>
bool ways(const fund::Endpoint &endpoint, std::size_t w, const std::vector<T> &items, const std::atomic<bool> &cancel, const Work &work) {
  std::atomic<std::size_t> next{0};
  std::atomic<bool> cut{false};
  const auto run = [&](std::size_t k) {
    Client c = endpoint.connect();
    for (std::size_t i; (i = next.fetch_add(1, std::memory_order_relaxed)) < items.size();) {
      if (cancel.load(std::memory_order_relaxed)) {
        cut.store(true, std::memory_order_relaxed);
        break;
      }
      work(c, items[i], k);
    }
  };
  {
    std::vector<std::jthread> ts;
    for (std::size_t k = 1; k < w; ++k)
      ts.emplace_back(run, k);
    run(0);
  }
  return !cut.load(std::memory_order_relaxed);
}

} // namespace

std::string short_time(std::time_t t) { return stamp(t, "%m-%d %H:%M"); }

SyncService::SyncService() { start(); }

SyncService::~SyncService() { stop(); }

bool SyncService::run(SyncRequest &req) {
  static constexpr const char *kOpName[] = {"sync", "audit", "repair"};
  const tick::Bar bar(kOpName[static_cast<std::size_t>(req.op)]);
  if (!book_)
    book_ = std::make_unique<Book>();
  edit([&](SyncState &s) {
    s.op = req.op;
    s.table = req.table;
    s.incremental = req.incremental;
    s.quota_start = -1;
  });
  switch (req.op) {
  case SyncOp::Sync:
    return run_sync(req);
  case SyncOp::Audit:
    return run_audit(req);
  case SyncOp::Repair:
    return run_repair(req);
  }
  assert(false && "SyncService: 未知操作");
  return false;
}

void SyncService::quota(api::bigquant::Client &c) {
  const bool first = [&] {
    std::lock_guard lk(mutex);
    return state.quota_start < 0;
  }();
  const api::bigquant::Quota q = tick::timed(first ? "bigquant.preflight" : "bigquant.quota", kEndpoints[kTrackBq].peer,
                                             [&] { return first ? api::bigquant::preflight(c) : c.quota(); });
  edit([&](SyncState &s) {
    if (first)
      s.quota_start = q.used;
    s.quota_weekly = q.weekly;
    s.quota_used = q.used;
    s.quota_time = stamp(std::time(nullptr), kSec);
  });
}

SyncResult SyncService::build(std::uint64_t seq, const Round &r) {
  tick::Step st("asset::Info 构建");
  SyncResult out{.seq = seq, .rebuilt = true};
  out.ok = out.asset_info.build(r, *this, [&](std::string m) {
    st.to("asset::Info 构建: " + m);
    say(std::move(m));
  });
  if (out.ok)
    out.asset_info.pit_end = features::fund::last_day(r.cat, r.days); // 基本面齐备的末个库日 = 日频面板 (features/engine/fund/Panel) 所读各表之齐
  auto tables = snapshot_tables(*book_, r);
  edit([&](SyncState &s) {
    s.tables = std::move(tables);
    if (!out.ok) {
      s.msg = "本地 parquet 缺失 — 点击 Update 联网同步";
      return;
    }
    const asset::Info &a = out.asset_info;
    s.n_stocks = static_cast<std::size_t>(std::ranges::count_if(a.stocks, &asset::StockInfo::known));
    s.n_factor_stocks = 0;
    for (std::size_t id = 0; id < a.factors.size(); ++id)
      s.n_factor_stocks += !a.factors[id].empty();
    s.n_trading_days = static_cast<std::size_t>(std::ranges::count_if(a.days, &asset::CalendarDay::trading));
    s.date_range_start = a.days.front().date;
    s.date_range_end = a.days.back().date;
    s.last_update = stamp(std::time(nullptr), kSec);
    s.msg.clear();
  });
  if (out.ok)
    out.asset_info.events.seq = seq;
  return out;
}

// 同步与修复同一批写法。每路 fetch(i+1) 与 put(i) 重叠, 驻留至多两张表。
bool SyncService::sync(const Batch<Task> &tasks) {
  total.fetch_add(item_count(tasks), std::memory_order_relaxed);
  edit([&](SyncState &s) {
    for (std::size_t l = 0; l < kLanes; ++l)
      s.lanes[l].total += tasks[l].size();
  });
  api::bigquant::Client meter;
  const bool measure = metered(tasks);
  if (measure)
    quota(meter);
  const bool done = lanes(tasks, &fund::LaneDef::sync_ways, [&](Lane l, const auto &items, std::size_t w) {
    const auto &def = kLaneDefs[l];
    const auto &endpoint = kEndpoints[def.track];
    const std::string tag = def.tag;
    edit([&](SyncState &s) {
      s.lanes[l].run = LaneRun::Syncing;
      s.lanes[l].cur.assign(w, {});
    });
    std::vector<std::future<void>> putting(w);
    const bool complete = ways(endpoint, w, items, cancel_, [&](Client &c, const Task &t, std::size_t k) {
      std::string label = fund::sync::label(t);
      edit([&](SyncState &s) {
        s.lanes[l].cur[k] = t.spec->name;
        s.msg = "同步 " + tag + ": " + label;
      });
      auto table = tick::timed(tag + " " + label, endpoint.peer, [&] { return fund::fetch(c, t); });
      if (putting[k].valid())
        putting[k].get();
      putting[k] = std::async(std::launch::async, [&, t, label = std::move(label), table = std::move(table)] {
        const std::int64_t rows = table ? table->num_rows() : 0;
        if (table)
          tick::timed(tag + " 落盘 " + label, std::nullopt, [&] { fund::put(t, table); });
        log_line(tag, label + " ... " + (table ? std::to_string(rows) + " rows" : std::string("远端故障, 跳过")));
        edit([&](SyncState &s) { ++s.lanes[l].done, s.lanes[l].rows += rows; }, 1);
      });
    });
    for (auto &p : putting)
      if (p.valid())
        p.get();
    edit([&](SyncState &s) {
      s.lanes[l].cur.clear();
      s.lanes[l].run = complete ? LaneRun::Done : LaneRun::Cancelled;
      s.lanes[l].time = short_time(std::time(nullptr));
    });
    return complete;
  });
  if (measure)
    quota(meter);
  return done;
}

bool SyncService::run_sync(const SyncRequest &req) {
  edit([&](SyncState &s) {
    s.msg.clear();
    for (std::size_t l = 0; l < kLanes; ++l)
      s.lanes[l] = req.on[l] ? LaneStat{.run = LaneRun::Queued} : LaneStat{};
  });
  const bool online = std::ranges::any_of(req.on, std::identity{});
  if (!online) {
    handoff.post(req.keep ? SyncResult{.seq = req.seq} : build(req.seq, Round{}));
    return true;
  }

  say("plan 判定 (水位 / dedup 窗口)");
  std::optional<Round> round(std::in_place);
  const Spec &cal = fund::spec("all_trading_days");
  bool changed = false;
  for (const bool calendar : {true, false}) {
    Batch<Task> tasks;
    for (const Spec &s : fund::kSpecs)
      if (const Lane l = fund::lane_of(s); req.on[l] && (&s == &cal) == calendar)
        fund::sync::plan(s, *round, tasks[l]);
    if (!item_count(tasks))
      continue;
    const bool complete = sync(tasks);
    changed = true;
    round.emplace();
    if (!complete)
      break;
  }
  const std::string t = short_time(std::time(nullptr));
  edit([&](SyncState &s) {
    s.msg.clear();
    const auto run = cancel_.load(std::memory_order_relaxed) ? LaneRun::Cancelled : LaneRun::Done;
    for (LaneStat &l : s.lanes)
      if (l.run == LaneRun::Queued)
        l.run = run, l.time = t;
  });
  handoff.post(req.keep && !changed ? SyncResult{.seq = req.seq} : build(req.seq, *round));
  return true;
}

bool SyncService::audit(const Batch<Unit> &units) {
  std::mutex book_mu;
  return lanes(units, &fund::LaneDef::audit_ways, [&](Lane l, const auto &items, std::size_t w) {
    const auto &def = kLaneDefs[l];
    const auto &endpoint = kEndpoints[def.track];
    const std::string tag = std::string("audit.") + def.tag;
    return ways(endpoint, w, items, cancel_, [&](Client &c, const Unit &u, std::size_t) {
      const std::string label = fund::audit::label(u);
      say("核对 " + label);
      auto res = tick::timed(tag + " " + label, endpoint.peer, [&] { return fund::audit::run(c, u); });
      if (def.track == kTrackBq)
        quota(std::get<kTrackBq>(c));
      if (!res) {
        log_line(tag, label + " ... 远端故障, 不记账");
        publish(1);
        return;
      }
      log_line(tag, label + " ... " + std::to_string(res->rows.size()) + " 行差异");
      const Frozen &f = *u.table;
      const auto index = static_cast<std::size_t>(&f.spec - fund::kSpecs.data());
      // 同表不同年可同时完成, 记账与发布按同一顺序。
      std::lock_guard lk(book_mu);
      book_->put(u, std::move(*res), stamp(std::time(nullptr), kMin));
      auto stat = audit_stat_of(f, *book_);
      edit([&](SyncState &s) {
        assert(index < s.tables.size());
        s.tables[index].audit = std::move(stat);
      },
           1);
    });
  });
}

bool SyncService::run_audit(const SyncRequest &req) {
  const Round r;
  std::deque<Frozen> frozen;
  Batch<std::vector<Unit>> tables;
  for (const Spec &s : fund::kSpecs) {
    if (!fund::audited(s) || (!req.table.empty() && s.name != req.table))
      continue;
    if (!req.incremental)
      book_->clear(s);
    const Frozen &f = frozen.emplace_back(s, r);
    const Sheet done = book_->sheet(f);
    tables[fund::lane_of(s)].push_back(fund::audit::plan(f, [&](Ymd m) { return !done.months.contains(m); }));
  }
  Batch<Unit> units;
  for (std::size_t l = 0; l < kLanes; ++l)
    units[l] = interleave(tables[l]);
  if (metered(units)) {
    api::bigquant::Client meter;
    quota(meter);
  }
  begin(base::Phase::Running, item_count(units));
  auto snapshot = snapshot_tables(*book_, r);
  edit([&](SyncState &s) { s.tables = std::move(snapshot); });
  const bool complete = audit(units);
  say({});
  handoff.post({.seq = req.seq});
  return complete;
}

bool SyncService::run_repair(const SyncRequest &req) {
  const Spec &s = fund::spec(req.table);
  const Lane l = fund::lane_of(s);
  Batch<Task> tasks;
  {
    const Round r;
    const Frozen f(s, r);
    const Sheet t = book_->sheet(f);
    assert(!t.rows.empty() && "repair: 该表无差异");
    tasks[l] = fund::audit::repair(f, t);
  }
  std::set<Ymd> months;
  std::set<int> years;
  for (const Task &t : tasks[l]) {
    months.insert(group_of(Grain::Month, t.at));
    years.insert(base::year_of(t.at));
  }

  begin(base::Phase::Running, years.size());
  edit([&](SyncState &st) { st.lanes[l] = LaneStat{.run = LaneRun::Queued}; });
  const bool pulled = sync(tasks);

  const Round r;
  if (pulled) {
    const Frozen f(s, r);
    Batch<Unit> units;
    units[l] = fund::audit::plan(f, [&](Ymd m) { return months.contains(m); });
    assert(units[l].size() == years.size() && "repair: 复核单元数不符");
    audit(units);
  }
  handoff.post(build(req.seq, r));
  return true;
}

} // namespace data::app
