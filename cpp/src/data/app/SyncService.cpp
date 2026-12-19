// SyncService — 数据集统一后台流:
//   Sync  : 两相 (交易日历 → 其余表: 后相的 Round 才有完整日历排 bar1m 与快照表), 相内纯本地 plan 各道 → 各道并行 lane → 构建 asset::Info
//   Audit : 纯本地规划冻结月单元 (道内表间轮转) → 各道并行 audit: 逐单元指纹扫描 + 日级定位 (BigQuant 逐列指纹, 一道共用远端 schema 缓存 / 巨潮每栏篇数) → 写核对账本
//   Repair: 差异组键 → 分片槽 Replace 任务进该表的道 (与 Sync 同一条 lane) → 复核涉及月份 (与 Audit 同一条 audit) → 构建 asset::Info
//   lane ⇄ audit 同一副骨架 ways: 道内 sync_ways ⇄ audit_ways 路 (kLaneDef), 一路一份 Clients, 各路按序领下一件; 取消 = 各路做完手上那件即停
//   Task 两个来源 sync::plan ⇄ audit::repair, 落盘同一条: queue (计数) → lane (BigQuant 道前后各读一次配额)
#include "data/app/SyncService.hpp"

#include "base/Date.hpp"
#include "base/Sys.hpp"
#include "base/Tick.hpp"
#include "data/api/Bigquant.hpp"
#include "data/fundamental/Audit.hpp"
#include "data/fundamental/Remote.hpp"
#include "data/fundamental/Store.hpp"
#include "data/fundamental/Sync.hpp"
#include "features/fund/Panel.hpp" // last_day

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <functional>
#include <future>
#include <iostream>
#include <iterator>
#include <map>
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
using fundamental::Clients;
using fundamental::Grain;
using fundamental::grain_of;
using fundamental::group_of;
using fundamental::kLaneDef;
using fundamental::kLanes;
using fundamental::kPeer;
using fundamental::kTrackBq;
using fundamental::Lane;
using fundamental::Round;
using fundamental::Shard;
using fundamental::Slot;
using fundamental::Spec;
using fundamental::Task;
using fundamental::track_of;
using fundamental::Ymd;
using fundamental::audit::Book;
using fundamental::audit::Row;
using fundamental::audit::Sheet;
using fundamental::audit::Unit;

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

// 单表核对统计: 冻结月与修复流量同源于 frozen(s, r) (修复流量 = audit::repair 的任务数)
AuditStat audit_stat_of(const Spec &s, const Book &book, const Round &r) {
  std::set<Ymd> frozen_m;
  for (const Slot &sl : fundamental::frozen(s, r))
    frozen_m.insert(group_of(Grain::Month, sl.at));

  const Sheet t = book.sheet(s, r);
  AuditStat st;
  st.frozen_months = frozen_m.size();
  st.audited_months = t.months.size();
  for (const auto &[k, m] : t.months) {
    st.local_days += m.days;
    st.local_rows += m.rows;
    st.updated = std::max(st.updated, m.at);
  }

  std::map<Ymd, std::pair<std::int64_t, std::int64_t>> group_n; // 组键 → (本地, 远端) 行数
  for (const Row &row : t.rows)
    group_n[row.key] = {row.local_n, row.remote_n};

  std::set<Ymd> bad_months;
  std::map<Ymd, std::int64_t> remote_only; // 月键 → 远端独有天数
  for (const auto &[g, n] : group_n) {
    const auto [local_n, remote_n] = n;
    const Ymd m = group_of(Grain::Month, g);
    bad_months.insert(m);
    if (grain_of(g) == Grain::Day && local_n == 0) {
      ++st.remote_only_days;
      ++remote_only[m];
    }
    st.added += std::max<std::int64_t>(0, remote_n - local_n);
    st.removed += std::max<std::int64_t>(0, local_n - remote_n);
  }
  st.bad_days = group_n.size();
  st.bad_months = bad_months.size();
  if (track_of(s) != kTrackBq) // 流量 = BigQuant 配额 cells; 巨潮不计配额
    return st;

  st.repair_cells = group_n.empty() ? 0 : static_cast<std::int64_t>(fundamental::audit::repair(s, r, t).size());
  const bool daily = s.shape == fundamental::Shape::Daily;
  for (const auto &[k, m] : t.months)
    st.full_cells += daily ? m.days + remote_only[k] : 1;
  return st;
}

// 全表统一快照 (与 kSpecs 等长同序): 本地分片统计 + 核对统计同源产出
std::vector<TableStat> snapshot_tables(const Book &book, const Round &r) {
  std::vector<TableStat> out;
  out.reserve(fundamental::kSpecs.size());
  for (const Spec &s : fundamental::kSpecs) {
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

// 表间轮转: 相邻单元来自不同表, 尽早暴露问题表
std::vector<Unit> interleave(const std::vector<std::vector<Unit>> &tables) {
  std::size_t depth = 0;
  for (const std::vector<Unit> &t : tables)
    depth = std::max(depth, t.size());
  std::vector<Unit> out;
  for (std::size_t k = 0; k < depth; ++k)
    for (const std::vector<Unit> &t : tables)
      if (k < t.size())
        out.push_back(t[k]);
  return out;
}

// 做 n 件的路数 (ways = kLaneDef 的 sync_ways / audit_ways; 有件则须 > 0)
std::size_t width(int ways, std::size_t n) {
  assert((n == 0 || ways > 0) && "该道不参与此操作却有件");
  return std::min(static_cast<std::size_t>(ways), n);
}

// 一道 w 路 (一路一份 Clients, schema 缓存各路共用): 各路按序领下一件做 work(c, i, k) (i = 件号, k = 路号);
// 取消 = 各路做完手上那件即停; 返回是否做完
template <class Work>
bool ways(std::size_t w, std::size_t n, const std::atomic<bool> &cancel, const Work &work) {
  fundamental::Schemas schemas;
  std::atomic<std::size_t> next{0};
  std::atomic<bool> cut{false};
  {
    std::vector<std::jthread> ts;
    ts.reserve(w);
    for (std::size_t k = 0; k < w; ++k)
      ts.emplace_back([&, k] {
        Clients c{.schemas = schemas};
        for (std::size_t i; (i = next.fetch_add(1, std::memory_order_relaxed)) < n;) {
          if (cancel.load(std::memory_order_relaxed)) {
            cut.store(true, std::memory_order_relaxed);
            return;
          }
          work(c, i, k);
        }
      });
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
  const api::bigquant::Quota q = tick::timed(first ? "bigquant.preflight" : "bigquant.quota", kPeer[kTrackBq],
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
    out.asset_info.pit_end = features::fund::last_day(r.cat, r.days); // 基本面齐备的末个库日 = 日频面板 (features/fund/Panel) 所读各表之齐
  snap(r, 0);
  edit([&](SyncState &s) {
    if (!out.ok) {
      s.message = "本地 parquet 缺失 — 点击 Update 联网同步";
      return;
    }
    const asset::Info &a = out.asset_info;
    s.stock_count = static_cast<std::size_t>(std::ranges::count_if(a.stocks, &asset::StockInfo::known));
    s.factor_stock_count = 0;
    for (std::size_t id = 0; id < a.factors.size(); ++id)
      s.factor_stock_count += !a.factors[id].empty();
    s.trading_days_count = static_cast<std::size_t>(std::ranges::count_if(a.days, &asset::CalendarDay::trading));
    s.date_range_start = a.days.front().date;
    s.date_range_end = a.days.back().date;
    s.last_update = stamp(std::time(nullptr), kSec);
    s.message.clear();
  });
  if (out.ok)
    out.asset_info.events.seq = seq;
  return out;
}

std::size_t SyncService::queue(const std::vector<Task> (&tasks)[kLanes]) {
  std::size_t n = 0;
  for (const std::vector<Task> &t : tasks)
    n += t.size();
  total.fetch_add(n, std::memory_order_relaxed);
  edit([&](SyncState &s) {
    for (std::size_t l = 0; l < kLanes; ++l)
      s.lanes[l].total += tasks[l].size();
  });
  return n;
}

// 道内 w 路, 各路逐件 fetch(i+1) ∥ put(i): 交接前等本路上一件落盘 (驻留 ≤ 2w 张表)
// 远端故障 (fetch → nullptr) 不落盘, 下轮 plan 照旧排到
bool SyncService::lane(Lane l, const std::vector<Task> &tasks) {
  if (tasks.empty())
    return true;
  const std::string tag = kLaneDef[l].tag;
  const bool metered = kLaneDef[l].track == kTrackBq;
  const std::size_t w = width(kLaneDef[l].sync_ways, tasks.size());
  api::bigquant::Client meter; // 道前后各读一次配额
  if (metered)
    quota(meter);
  log_line(tag, std::to_string(tasks.size()) + " item(s) · " + std::to_string(w) + " 路");
  edit([&](SyncState &s) {
    s.lanes[l].run = LaneRun::Syncing;
    s.lanes[l].current.assign(w, {});
  });
  std::vector<std::future<void>> putting(w); // [路] 上一件的落盘
  const bool done = ways(w, tasks.size(), cancel_, [&](Clients &c, std::size_t i, std::size_t k) {
    const Task &t = tasks[i];
    std::string lbl = fundamental::sync::label(t);
    edit([&](SyncState &s) {
      s.lanes[l].current[k] = t.spec->name;
      s.message = "同步 " + tag + ": " + lbl;
    });
    std::shared_ptr<arrow::Table> tbl = tick::timed(tag + " " + lbl, kPeer[track_of(*t.spec)], [&] { return fundamental::fetch(c, t); });
    if (putting[k].valid())
      putting[k].get();
    putting[k] = std::async(std::launch::async, [&, t, lbl = std::move(lbl), tbl = std::move(tbl)] {
      const std::int64_t rows = tbl ? tbl->num_rows() : 0;
      if (tbl)
        tick::timed(tag + " 落盘 " + lbl, std::nullopt, [&] { fundamental::put(t, tbl); });
      log_line(tag, lbl + " ... " + (tbl ? std::to_string(rows) + " rows" : std::string("远端故障, 跳过")));
      edit([&](SyncState &s) { ++s.lanes[l].done, s.lanes[l].rows += rows; }, 1);
    });
  });
  for (std::future<void> &p : putting)
    if (p.valid())
      p.get();
  log_line(tag, done ? "done" : "cancelled");
  edit([&](SyncState &s) {
    s.lanes[l].current.clear();
    s.lanes[l].run = done ? LaneRun::Done : LaneRun::Cancelled;
    s.lanes[l].time = short_time(std::time(nullptr));
  });
  if (metered)
    quota(meter);
  return done;
}

std::size_t SyncService::pass(const Lanes &on, bool calendar) {
  say("plan 判定 (水位 / dedup 窗口)");
  const Round r;
  const Spec &cal = fundamental::spec("all_trading_days");
  std::vector<Task> tasks[kLanes];
  for (const Spec &s : fundamental::kSpecs)
    if (const Lane l = fundamental::lane_of(s); on[l] && (&s == &cal) == calendar)
      std::ranges::copy(fundamental::sync::plan(s, r), std::back_inserter(tasks[l]));
  const std::size_t n = queue(tasks);
  std::jthread lanes[kLanes];
  for (std::size_t l = 0; l < kLanes; ++l)
    lanes[l] = std::jthread([&, l] { lane(Lane(l), tasks[l]); });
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
    for (const bool calendar : {true, false})
      n += pass(req.on, calendar);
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

void SyncService::snap(const Round &r, std::size_t n) {
  std::vector<TableStat> t;
  {
    std::lock_guard lk(book_mu_);
    t = snapshot_tables(*book_, r);
  }
  edit([&](SyncState &s) { s.tables = std::move(t); }, n);
}

bool SyncService::audit(Lane l, const std::vector<Unit> &units, std::string_view tag, const Round &r) {
  if (units.empty())
    return true;
  const std::string lt = std::string(tag) + "." + kLaneDef[l].tag;
  const bool metered = kLaneDef[l].track == kTrackBq;
  const std::size_t w = width(kLaneDef[l].audit_ways, units.size());
  log_line(lt, std::to_string(units.size()) + " item(s) · " + std::to_string(w) + " 路");
  const bool done = ways(w, units.size(), cancel_, [&](Clients &c, std::size_t i, std::size_t) {
    const Unit &u = units[i];
    const std::string lbl = fundamental::audit::label(u);
    say("核对 " + lbl);
    std::optional<Sheet> res = tick::timed(lt + " " + lbl, kPeer[track_of(*u.spec)], [&] { return fundamental::audit::run(c, u); });
    const std::string got = res ? std::to_string(res->rows.size()) + " 行差异" : std::string("远端故障, 不记账");
    if (res) {
      std::lock_guard lk(book_mu_);
      book_->put(u, std::move(*res), stamp(std::time(nullptr), kMin));
    }
    if (metered)
      quota(c.bq);
    snap(r, 1);
    log_line(lt, lbl + " ... " + got);
  });
  log_line(lt, done ? "done" : "cancelled");
  return done;
}

bool SyncService::run_audit(const SyncRequest &req) {
  const Round r;
  std::vector<std::vector<Unit>> tables[kLanes];
  for (const Spec &s : fundamental::kSpecs) {
    if (!fundamental::audited(s) || (!req.table.empty() && s.name != req.table))
      continue;
    const Sheet done = req.incremental ? book_->sheet(s, r) : Sheet{};
    tables[fundamental::lane_of(s)].push_back(
        fundamental::audit::plan(s, r, [&](const Slot &sl) { return !done.months.contains(group_of(Grain::Month, sl.at)); }));
  }
  std::vector<Unit> units[kLanes];
  std::size_t n = 0;
  bool metered = false;
  for (std::size_t l = 0; l < kLanes; ++l) {
    units[l] = interleave(tables[l]);
    n += units[l].size();
    metered |= kLaneDef[l].track == kTrackBq && !units[l].empty();
  }
  if (metered) {
    api::bigquant::Client meter;
    quota(meter);
  }
  begin(base::Phase::Running, n);
  snap(r, 0);
  std::array<bool, kLanes> done{};
  {
    std::jthread lanes[kLanes];
    for (std::size_t l = 0; l < kLanes; ++l)
      lanes[l] = std::jthread([&, l] { done[l] = audit(Lane(l), units[l], "audit", r); });
  }
  say({});
  handoff.post({.seq = req.seq});
  return std::ranges::all_of(done, std::identity{});
}

bool SyncService::run_repair(const SyncRequest &req) {
  const Spec &s = fundamental::spec(req.table);
  const Lane l = fundamental::lane_of(s);
  std::vector<Task> tasks[kLanes];
  {
    const Round r;
    const Sheet t = book_->sheet(s, r);
    assert(!t.rows.empty() && "repair: 该表无差异");
    tasks[l] = fundamental::audit::repair(s, r, t);
  }
  std::set<Ymd> months;
  std::set<int> years;
  for (const Task &t : tasks[l]) {
    months.insert(group_of(Grain::Month, t.at));
    years.insert(base::ym_of(t.at) / 100);
  }

  begin(base::Phase::Running, years.size());
  edit([&](SyncState &st) { st.lanes[l] = LaneStat{.run = LaneRun::Queued}; });
  queue(tasks);
  const bool pulled = lane(l, tasks[l]);

  const Round r;
  if (pulled) {
    const std::vector<Unit> units =
        fundamental::audit::plan(s, r, [&](const Slot &sl) { return months.contains(group_of(Grain::Month, sl.at)); });
    assert(units.size() == years.size() && "repair: 复核单元数不符");
    audit(l, units, "repair", r);
  }
  handoff.post(build(req.seq, r));
  return true;
}

} // namespace data::app
