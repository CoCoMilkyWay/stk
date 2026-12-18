// SyncService — 数据集统一后台流:
//   Sync  : 两相 (交易日历 → 其余表: 后相的 Round 才有完整日历排 bar1m 与快照表), 相内纯本地 plan 各道 →
//           BigQuant 轨 ∥ Tushare 轨 ∥ 巨潮轨 (轨内各道串行, 道内 fetch/put 双阶段流水) → 构建 AssetInfo
//   Audit : 纯本地规划冻结月单元 (表间乱序轮转) → 逐单元指纹扫描 + 日级定位 (同轮按表缓存远端 schema) → 写核对账本
//   Repair: 差异组键 → 分片槽 Replace 流水重拉 → 复核涉及月份 → 构建 AssetInfo
#include "gui/task_database/services/SyncService.hpp"

#include "api/bigquant/client.hpp"
#include "api/cninfo/client.hpp"
#include "api/tushare/client.hpp"
#include "fundamental/Audit.hpp"
#include "fundamental/Remote.hpp"
#include "fundamental/Store.hpp"
#include "fundamental/Sync.hpp"
#include "misc/date.hpp"
#include "misc/netrx.hpp"
#include "misc/sys.hpp"
#include "misc/tick.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <ctime>
#include <functional>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <ranges>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace GUI::Database {

namespace {

namespace tick = misc::tick;
using fundamental::Clients;
using fundamental::Grain;
using fundamental::kLaneDef;
using fundamental::kLanes;
using fundamental::kTrackBq;
using fundamental::kTracks;
using fundamental::Lane;
using fundamental::Round;
using fundamental::Shard;
using fundamental::Slot;
using fundamental::Spec;
using fundamental::Task;
using fundamental::audit::Book;
using fundamental::audit::Unit;

// [轨] 收数据的对端 (底行附收字节)
constexpr misc::netrx::Peer kPeer[kTracks] = {{bigquant::kHost, bigquant::kPort}, {tushare::kHost, tushare::kPort}, {cninfo::kHost, cninfo::kPort}};

constexpr const char *kSec = "%Y-%m-%d %H:%M:%S";
constexpr const char *kMin = "%Y-%m-%d %H:%M";

std::string stamp(std::time_t t, const char *fmt) {
  const std::tm tm = local_tm(t);
  char buf[32];
  std::strftime(buf, sizeof(buf), fmt, &tm);
  return buf;
}

// "[tag] s" 整行一次写出 (两轨并发打日志不交错)
void log_line(std::string_view tag, std::string_view s) {
  std::cout << std::string("[").append(tag).append("] ").append(s).append("\n") << std::flush;
}

// 单表核对统计: 分片槽与修复流量同源于 frozen(s, r)
AuditStat audit_stat_of(const Spec &s, const Book &book, const Round &r) {
  const std::vector<Slot> fr = fundamental::frozen(s, r);
  std::set<misc::Ym> frozen_m;
  for (const Slot &sl : fr)
    frozen_m.insert(sl.ym());

  const Book::Sheet t = book.sheet(s, r);
  AuditStat st;
  st.frozen_months = frozen_m.size();
  for (const auto &[ym, m] : t.months) {
    st.local_days += m.inv.days;
    st.local_rows += m.inv.rows;
    ++st.audited_months;
    st.updated = std::max(st.updated, m.at);
  }

  std::map<std::string, std::pair<std::int64_t, std::int64_t>> group_n;
  for (const Book::Row &row : t.rows)
    group_n[row.group] = {row.local_n, row.remote_n};

  std::set<std::string> bad_days, bad_months;
  std::map<std::string, std::int64_t> remote_only;
  for (const auto &[g, n] : group_n) {
    const auto [local_n, remote_n] = n;
    const std::string ym = g.substr(0, 7);
    bad_days.insert(g.substr(0, 10));
    bad_months.insert(ym);
    if (fundamental::grain_of(g) == Grain::Day && local_n == 0) {
      ++st.remote_only_days;
      ++remote_only[ym];
    }
    st.added += std::max<std::int64_t>(0, remote_n - local_n);
    st.removed += std::max<std::int64_t>(0, local_n - remote_n);
    assert(t.months.contains(ym) && "audit: 差异月无清点");
  }
  st.bad_days = bad_days.size();
  st.bad_months = bad_months.size();

  if (!group_n.empty()) {
    const Grain sg = fundamental::slot_grain(s);
    for (const Slot &sl : fr) {
      const std::string k = fundamental::group_key(sg, sl.w.lo);
      for (const auto &[g, _] : group_n)
        if (g.starts_with(k) || k.starts_with(g)) {
          ++st.repair_cells;
          break;
        }
    }
  }

  const bool daily = s.shape == fundamental::Shape::Daily;
  for (const auto &[ym, m] : t.months) {
    const auto ro = remote_only.find(ym);
    st.full_cells += !daily ? 1 : m.inv.days + (ro == remote_only.end() ? 0 : ro->second);
  }
  return st;
}

// 全表统一快照 (与 SPECS 等长同序): 本地分片统计 + 核对统计同源产出
std::vector<TableStat> snapshot_tables(const Book &book, const Round &r) {
  std::vector<TableStat> out;
  out.reserve(fundamental::SPECS.size());
  for (const Spec &s : fundamental::SPECS) {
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
    if (fundamental::audited(s))
      st.audit = audit_stat_of(s, book, r);
    out.push_back(std::move(st));
  }
  return out;
}

// 表间乱序轮转: 相邻单元尽量来自不同表, 尽早暴露问题表
std::vector<Unit> interleave(std::vector<std::vector<Unit>> tables, const Round &r) {
  std::mt19937 rng(static_cast<unsigned>(r.now.at.time_since_epoch().count()));
  std::shuffle(tables.begin(), tables.end(), rng);
  std::size_t depth = 0;
  for (std::vector<Unit> &t : tables) {
    std::shuffle(t.begin(), t.end(), rng);
    depth = std::max(depth, t.size());
  }
  std::vector<Unit> out;
  for (std::size_t k = 0; k < depth; ++k)
    for (const std::vector<Unit> &t : tables)
      if (k < t.size())
        out.push_back(t[k]);
  return out;
}

// 双阶段流水: 网络线程逐项 fetch(i+1), 写盘线程并发 put(i); 单槽背压限制驻留内存, 远端严格单并发
// 远端故障 (fetch → nullptr) 不落盘, 下轮 plan 照旧排到; 返回是否跑完 (false = 中途取消)
template <class OnStart, class OnDone>
bool pipe(Clients &clients, const std::atomic<bool> &cancel, std::string_view tag, const std::vector<Task> &tasks,
          OnStart &&on_start, OnDone &&on_done) {
  log_line(tag, std::to_string(tasks.size()) + " item(s)");
  struct Pending {
    Task task;
    std::shared_ptr<arrow::Table> tbl;
    std::string lbl;
  };
  std::mutex mu;
  std::condition_variable cv;
  std::optional<Pending> slot;
  bool eof = false;

  std::thread writer([&] {
    while (true) {
      std::optional<Pending> cur;
      {
        std::unique_lock lk(mu);
        cv.wait(lk, [&] { return slot.has_value() || eof; });
        if (!slot)
          return;
        cur.swap(slot);
      }
      cv.notify_one();
      if (!cur->tbl) {
        log_line(tag, cur->lbl + " ... 远端故障, 跳过");
        on_done(0);
        continue;
      }
      const std::int64_t rows = cur->tbl->num_rows();
      tick::timed(std::string(tag) + " 落盘 " + cur->lbl, std::nullopt, [&] { fundamental::put(cur->task, cur->tbl); });
      log_line(tag, cur->lbl + " ... " + std::to_string(rows) + " rows");
      on_done(rows);
    }
  });

  bool done = true;
  for (const Task &t : tasks) {
    if (cancel.load(std::memory_order_relaxed)) {
      done = false;
      break;
    }
    std::string lbl = fundamental::sync::label(t);
    on_start(t, lbl);
    std::shared_ptr<arrow::Table> tbl =
        tick::timed(std::string(tag) + " " + lbl, kPeer[t.spec->src.index()], [&] { return fundamental::fetch(clients, t); });
    {
      std::unique_lock lk(mu);
      cv.wait(lk, [&] { return !slot.has_value(); });
      slot = Pending{t, std::move(tbl), std::move(lbl)};
    }
    cv.notify_one();
  }
  {
    std::lock_guard lk(mu);
    eof = true;
  }
  cv.notify_one();
  writer.join();

  log_line(tag, done ? "done" : "cancelled");
  return done;
}

} // namespace

std::string short_time(std::time_t t) { return stamp(t, "%m-%d %H:%M"); }

SyncService::SyncService() { Start(); }

SyncService::~SyncService() { Stop(); }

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

void SyncService::quota(bigquant::Client &c) {
  const bool first = [&] {
    std::lock_guard lk(mutex);
    return state.quota_start < 0;
  }();
  const bigquant::Quota q = tick::timed(first ? "bigquant.preflight" : "bigquant.quota", kPeer[kTrackBq],
                                        [&] { return first ? bigquant::preflight(c) : c.quota(); });
  edit([&](SyncState &s) {
    if (first)
      s.quota_start = q.used;
    s.quota_weekly = q.weekly;
    s.quota_used = q.used;
    s.quota_time = stamp(std::time(nullptr), kSec);
  });
}

SyncResult SyncService::build(std::uint64_t seq, const Round &r) {
  tick::Step st("AssetInfo 构建");
  SyncResult out{.seq = seq, .rebuilt = true};
  out.ok = out.asset_info.build(r, *this, [&](std::string m) {
    st.to("AssetInfo 构建: " + m);
    say(std::move(m));
  });
  std::vector<TableStat> tables = snapshot_tables(*book_, r);
  edit([&](SyncState &s) {
    s.tables = std::move(tables);
    if (!out.ok) {
      s.message = "本地 parquet 缺失 — 点击 Update 联网同步";
      return;
    }
    const AssetInfo &a = out.asset_info;
    s.stock_count = static_cast<std::size_t>(std::ranges::count_if(a.stocks, &StockInfo::known));
    s.factor_stock_count = 0;
    for (std::size_t id = 0; id < a.factors.size(); ++id)
      s.factor_stock_count += !a.factors[id].empty();
    s.trading_days_count = static_cast<std::size_t>(std::ranges::count_if(a.days, &CalendarDay::trading));
    s.date_range_start = a.days.front().date;
    s.date_range_end = a.days.back().date;
    s.last_update = stamp(std::time(nullptr), kSec);
    s.message.clear();
  });
  if (out.ok)
    out.asset_info.events.seq = seq;
  return out;
}

void SyncService::lane(Lane l, Clients &c, const std::vector<Task> &tasks) {
  if (tasks.empty())
    return;
  const std::string tag = kLaneDef[l].tag;
  edit([&](SyncState &s) { s.lanes[l].run = LaneRun::Syncing; });
  const bool done = pipe(
      c, cancel_, tag + ".sync", tasks,
      [&](const Task &t, const std::string &lbl) {
        edit([&](SyncState &s) {
          s.lanes[l].current = t.spec->name;
          s.message = "同步 " + tag + ": " + lbl;
        });
      },
      [&](std::int64_t rows) { edit([&](SyncState &s) { ++s.lanes[l].done, s.lanes[l].rows += rows; }, 1); });
  edit([&](SyncState &s) {
    s.lanes[l].current.clear();
    s.lanes[l].run = done ? LaneRun::Done : LaneRun::Cancelled;
    s.lanes[l].time = short_time(std::time(nullptr));
  });
}

std::size_t SyncService::sync_phase(const SyncRequest &req, Clients (&c)[kTracks], bool calendar) {
  say("plan 判定 (水位 / dedup 窗口)");
  const Round r;
  const Spec &cal = fundamental::spec("all_trading_days");
  std::vector<Task> tasks[kLanes];
  for (const Spec &s : fundamental::SPECS)
    if (const Lane l = fundamental::lane_of(s); req.on[l] && (&s == &cal) == calendar)
      std::ranges::copy(fundamental::sync::plan(s, r), std::back_inserter(tasks[l]));

  std::size_t n = 0;
  for (const std::vector<Task> &t : tasks)
    n += t.size();
  total.fetch_add(n, std::memory_order_relaxed);
  edit([&](SyncState &s) {
    for (std::size_t l = 0; l < kLanes; ++l)
      s.lanes[l].total += tasks[l].size();
  });

  std::thread tracks[kTracks];
  for (std::size_t k = 0; k < kTracks; ++k)
    tracks[k] = std::thread([&, k] {
      auto mine = std::views::iota(std::size_t{0}, std::size_t{kLanes}) |
                  std::views::filter([k](std::size_t l) { return kLaneDef[l].track == k; });
      const bool metered = k == kTrackBq && std::ranges::any_of(mine, [&](std::size_t l) { return !tasks[l].empty(); });
      if (metered)
        quota(c[k].bq);
      for (const std::size_t l : mine)
        lane(Lane(l), c[k], tasks[l]);
      if (metered)
        quota(c[k].bq);
    });
  for (std::thread &t : tracks)
    t.join();
  return n;
}

bool SyncService::run_sync(const SyncRequest &req) {
  edit([&](SyncState &s) {
    for (std::size_t l = 0; l < kLanes; ++l)
      s.lanes[l] = req.on[l] ? LaneStat{.run = LaneRun::Queued} : LaneStat{};
  });
  std::size_t n = 0;
  if (std::ranges::any_of(req.on, std::identity{})) {
    log_line("sync", "from " + std::to_string(fundamental::kSyncStart) + " (lookback=" + std::to_string(fundamental::kLookbackDays) +
                         "d, dedup=" + std::to_string(fundamental::kDedupSeconds) + "s)");
    Clients c[kTracks];
    for (const bool calendar : {true, false})
      n += sync_phase(req, c, calendar);
    const std::string t = short_time(std::time(nullptr));
    edit([&](SyncState &s) {
      for (LaneStat &l : s.lanes)
        if (l.run == LaneRun::Queued)
          l.run = LaneRun::Done, l.time = t;
    });
  }
  if (req.keep && n == 0) {
    say({});
    handoff.post({.seq = req.seq});
    return true;
  }
  const Round r;
  handoff.post(build(req.seq, r));
  return true;
}

bool SyncService::audit(Clients &c, const std::vector<Unit> &units, std::string_view tag, const Round &r) {
  const auto snap = [&](std::size_t n) {
    std::vector<TableStat> t = snapshot_tables(*book_, r);
    edit([&](SyncState &s) { s.tables = std::move(t); }, n);
  };
  log_line(tag, std::to_string(units.size()) + " item(s)");
  snap(0);
  bool done = true;
  for (const Unit &u : units) {
    if (cancel_.load(std::memory_order_relaxed)) {
      done = false;
      break;
    }
    const std::string lbl = fundamental::audit::label(u);
    say("核对 " + lbl);
    const fundamental::audit::Result res =
        tick::timed(std::string(tag) + " " + lbl, kPeer[kTrackBq], [&] { return fundamental::audit::run(c, u); });
    book_->put(u, res, stamp(std::time(nullptr), kMin));
    quota(c.bq);
    snap(1);
    log_line(tag, lbl + " ... " + std::to_string(res.diffs.size()) + " 处不一致");
  }
  log_line(tag, done ? "done" : "cancelled");
  return done;
}

bool SyncService::run_audit(const SyncRequest &req) {
  const Round r;
  Clients c;
  quota(c.bq);
  std::vector<std::vector<Unit>> tables;
  for (const Spec &s : fundamental::SPECS) {
    if (!fundamental::audited(s) || (!req.table.empty() && s.name != req.table))
      continue;
    std::set<std::string> done_m;
    if (req.incremental)
      for (const auto &[ym, _] : book_->sheet(s, r).months)
        done_m.insert(ym);
    tables.push_back(
        fundamental::audit::plan(s, r, [&](const Slot &sl) { return !done_m.contains(misc::dash_ym(sl.ym())); }));
  }
  const std::vector<Unit> units = interleave(std::move(tables), r);
  begin(Phase::Running, units.size());
  const bool done = audit(c, units, "bigquant.audit", r);
  say({});
  handoff.post({.seq = req.seq});
  return done;
}

bool SyncService::run_repair(const SyncRequest &req) {
  const Spec &s = fundamental::spec(req.table);
  std::vector<Task> tasks;
  {
    const Round r;
    std::vector<std::string> groups;
    for (const Book::Row &row : book_->sheet(s, r).rows)
      groups.push_back(row.group);
    assert(!groups.empty() && "repair: 该表无差异");
    tasks = fundamental::audit::repair(s, r, groups);
  }
  std::set<misc::Ym> months;
  std::set<int> years;
  for (const Task &t : tasks) {
    months.insert(misc::ym_of(t.at));
    years.insert(misc::ym_of(t.at) / 100);
  }

  Clients c;
  quota(c.bq);
  begin(Phase::Running, tasks.size() + years.size());
  const bool pulled = pipe(
      c, cancel_, "bigquant.repair", tasks, [this](const Task &, const std::string &lbl) { say("重拉 " + lbl); },
      [this](std::int64_t) { publish(1); });
  quota(c.bq);

  const Round r;
  if (pulled) {
    const std::vector<Unit> units =
        fundamental::audit::plan(s, r, [&](const Slot &sl) { return months.contains(sl.ym()); });
    assert(units.size() == years.size() && "repair: 复核单元数不符");
    audit(c, units, "bigquant.repair", r);
  }
  handoff.post(build(req.seq, r));
  return true;
}

} // namespace GUI::Database
