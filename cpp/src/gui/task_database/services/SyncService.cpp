// SyncService — 数据集统一后台流:
//   Sync  : [按需先齐交易日历] → 纯本地规划三道 → BigQuant 轨 ∥ Tushare 轨并行 (轨内 fetch/put 双阶段流水) → 构建 AssetInfo
//   Audit : 纯本地规划冻结月单元 (表间乱序轮转) → 逐单元指纹扫描 + 日级定位 (同轮按表缓存远端 schema) → 写核对账本
//   Repair: 差异组键 → 分片槽 Replace 流水重拉 → 复核涉及月份 → 构建 AssetInfo
#include "gui/task_database/services/SyncService.hpp"

#include "api/bigquant/client.hpp"
#include "api/tushare/client.hpp"
#include "fundamental/Audit.hpp"
#include "fundamental/Remote.hpp"
#include "fundamental/Store.hpp"
#include "fundamental/Sync.hpp"
#include "misc/cross_platform.hpp"
#include "misc/date.hpp"
#include "misc/netrx.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <deque>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace GUI::Database {

namespace {

using fundamental::Bq;
using fundamental::Clients;
using fundamental::Grain;
using fundamental::Round;
using fundamental::Shard;
using fundamental::Slot;
using fundamental::Spec;
using fundamental::Task;
using fundamental::Tu;
using fundamental::audit::Book;
using fundamental::audit::Unit;

enum class Outcome { Done,
                     Cancelled };

std::string now_str() {
  std::time_t t = std::time(nullptr);
  const std::tm tm_buf = safe_localtime(&t);
  char buf[20];
  std::snprintf(buf, sizeof(buf), "%04d-%02d-%02d %02d:%02d:%02d",
                tm_buf.tm_year + 1900, tm_buf.tm_mon + 1, tm_buf.tm_mday,
                tm_buf.tm_hour, tm_buf.tm_min, tm_buf.tm_sec);
  return buf;
}

std::string stamp_hm(std::time_t t) {
  const std::tm tm_buf = safe_localtime(&t);
  char buf[20];
  std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M", &tm_buf);
  return buf;
}

std::string mtime_str(std::filesystem::file_time_type t) {
  return short_time(std::chrono::system_clock::to_time_t(std::chrono::clock_cast<std::chrono::system_clock>(t)));
}

void log_line(std::string_view s) {
  std::string line(s);
  line.push_back('\n');
  std::cout << line << std::flush;
}

constexpr misc::netrx::Peer kBqPeer{bigquant::kHost, bigquant::kPort};
constexpr misc::netrx::Peer kTuPeer{tushare::kHost, tushare::kPort};

// 终端底行计时: 本轮总时长 + 在飞各步 (各自已等多久; 带对端的步另附已收字节与近 1s 速率), 后台每 100ms 重画.
// 底行由滚动区 (DECSTBM) 让出, 任何来源的输出 (cout / printf / stderr / 三方库) 都在其上滚动, 压不到它
namespace tick {

using Clock = std::chrono::steady_clock;
using Handler = void (*)(int);

// 还原滚动区 + 清底行, 光标原位; 单次 write, 致命信号里照样能用
constexpr std::string_view kRestore = "\0337\033[r\033[999;1H\033[2K\0338";
constexpr int kFatal[] = {SIGABRT, SIGINT, SIGTERM, SIGSEGV};

void put(std::string_view s) { stdout_write(s.data(), s.size()); }

std::string bytes(double b) {
  char buf[24];
  if (b < 1024.0)
    std::snprintf(buf, sizeof(buf), "%.0fB", b);
  else if (b < 1024.0 * 1024.0)
    std::snprintf(buf, sizeof(buf), "%.1fKB", b / 1024.0);
  else if (b < 1024.0 * 1024.0 * 1024.0)
    std::snprintf(buf, sizeof(buf), "%.1fMB", b / (1024.0 * 1024.0));
  else
    std::snprintf(buf, sizeof(buf), "%.2fGB", b / (1024.0 * 1024.0 * 1024.0));
  return buf;
}

// 一步与对端的收字节计 + 速率采样窗 (只底行线程读写)
class Rx {
public:
  explicit Rx(misc::netrx::Peer p) : meter_(p) {}

  // "↓34.2MB 1.1MB/s"; 速率 = 与最近一个 ≥ 1s 前采样的差 (连接关闭致计数回落记 0)
  std::string sample(Clock::time_point now) {
    const std::uint64_t n = meter_.received();
    win_.emplace_back(now, n);
    while (win_.size() > 1 && now - win_[1].first >= std::chrono::seconds(1))
      win_.pop_front();
    const auto &[t, n0] = win_.front();
    const double dt = std::chrono::duration<double>(now - t).count();
    const double rate = dt > 0.0 && n > n0 ? static_cast<double>(n - n0) / dt : 0.0;
    return "↓" + bytes(static_cast<double>(n)) + " " + bytes(rate) + "/s";
  }

private:
  misc::netrx::Meter meter_;
  std::deque<std::pair<Clock::time_point, std::uint64_t>> win_;
};

struct Live {
  std::string what;
  Clock::time_point t0;
  std::shared_ptr<Rx> rx; // 有对端才有
};
std::mutex mu;
std::map<std::uint64_t, Live> live; // 在飞步, 键 = 起步序
std::uint64_t seq = 0;

std::string dur(Clock::duration d) {
  const double s = std::chrono::duration<double>(d).count();
  const int n = static_cast<int>(s);
  char buf[24];
  if (n < 60)
    std::snprintf(buf, sizeof(buf), "%.1fs", s);
  else if (n < 3600)
    std::snprintf(buf, sizeof(buf), "%dm%02ds", n / 60, n % 60);
  else
    std::snprintf(buf, sizeof(buf), "%dh%02dm", n / 3600, n % 3600 / 60);
  return buf;
}

void on_fatal(int sig) {
  put(kRestore);
  std::signal(sig, SIG_DFL);
  std::raise(sig);
}

// 一步在飞 (RAII); peer = 这一步收数据的对端 (底行附收字节); to = 换说明并重新计时
class Step {
public:
  explicit Step(std::string what, std::optional<misc::netrx::Peer> peer = std::nullopt) {
    std::shared_ptr<Rx> rx = peer && misc::netrx::kSupported ? std::make_shared<Rx>(*peer) : nullptr;
    std::lock_guard lk(mu);
    id_ = seq++;
    live.emplace(id_, Live{std::move(what), Clock::now(), std::move(rx)});
  }
  ~Step() {
    std::lock_guard lk(mu);
    live.erase(id_);
  }
  Step(const Step &) = delete;
  Step &operator=(const Step &) = delete;
  void to(std::string what) {
    std::lock_guard lk(mu);
    Live &l = live.at(id_);
    l.what = std::move(what);
    l.t0 = Clock::now();
  }

private:
  std::uint64_t id_;
};

template <class F>
decltype(auto) timed(std::string what, std::optional<misc::netrx::Peer> peer, F &&f) {
  const Step st(std::move(what), peer);
  return f();
}

// 一轮常驻底行 (RAII); stdout 不是终端则不画
class Bar {
public:
  explicit Bar(std::string title) : title_(std::move(title)) {
    if (terminal_rows() < 2)
      return;
    for (std::size_t i = 0; i < std::size(kFatal); ++i)
      prev_[i] = std::signal(kFatal[i], on_fatal);
    thread_ = std::thread([this] {
      std::unique_lock lk(stop_mu_);
      int rows = 0;
      do
        draw(rows);
      while (!stop_cv_.wait_for(lk, std::chrono::milliseconds(100), [this] { return stop_; }));
    });
  }
  ~Bar() {
    if (!thread_.joinable())
      return;
    {
      std::lock_guard lk(stop_mu_);
      stop_ = true;
    }
    stop_cv_.notify_one();
    thread_.join();
    put(kRestore);
    for (std::size_t i = 0; i < std::size(kFatal); ++i)
      std::signal(kFatal[i], prev_[i]);
  }
  Bar(const Bar &) = delete;
  Bar &operator=(const Bar &) = delete;

private:
  void draw(int &rows) const {
    std::string out;
    if (const int r = terminal_rows(); r != rows) { // 首画 / 终端改高: 先换行腾出底行, 滚动区收到其上
      rows = r;
      out = "\n\0337\033[1;" + std::to_string(rows - 1) + "r\0338\033[1A";
    }
    std::vector<Live> snap; // 锁内只拷, 扫 fd / 解析域名在锁外, 不挡起步收步
    {
      std::lock_guard lk(mu);
      for (const auto &[_, l] : live)
        snap.push_back(l);
    }
    // 关自动换行画底行: 超宽截断, 不折行
    const Clock::time_point now = Clock::now();
    out += "\0337\033[" + std::to_string(rows) + ";1H\033[?7l\033[2K\033[7m " + title_ + " " +
           dur(now - t0_) + " \033[0m";
    for (const Live &l : snap) {
      const Clock::duration d = now - l.t0;
      const char *color = d >= std::chrono::seconds(60)   ? "\033[31m"
                          : d >= std::chrono::seconds(10) ? "\033[33m"
                                                          : "\033[2m";
      out += "  " + l.what + " " + color + dur(d) + "\033[0m";
      if (l.rx)
        out += " \033[2m" + l.rx->sample(now) + "\033[0m";
    }
    out += "\033[?7h\0338";
    put(out);
  }

  std::string title_;
  Clock::time_point t0_ = Clock::now();
  Handler prev_[std::size(kFatal)] = {};
  std::mutex stop_mu_;
  std::condition_variable stop_cv_;
  bool stop_ = false;
  std::thread thread_;
};

} // namespace tick

// 取 BigQuant 周配额 (首取 = preflight, 终端打印一行), 计入底行
bigquant::Quota quota_of(bigquant::Client &c, bool first) {
  return tick::timed(first ? "bigquant.preflight" : "bigquant.quota", kBqPeer,
                     [&] { return first ? bigquant::preflight(c) : c.quota(); });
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
      st.mtime = mtime_str(newest);
    }
    if (fundamental::audit::audited(s))
      st.audit = audit_stat_of(s, book, r);
    out.push_back(std::move(st));
  }
  return out;
}

template <class Src>
std::vector<Task> plan_specs(const Round &r, bool daily) {
  std::vector<Task> out;
  for (const Spec &s : fundamental::SPECS)
    if (fundamental::from<Src>(s) && (s.shape == fundamental::Shape::Daily) == daily)
      for (const Task &t : fundamental::sync::plan(s, r))
        out.push_back(t);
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

// 单轨双阶段流水: 网络线程逐项 fetch(i+1), 写盘线程并发 put(i); 单槽背压限制驻留内存, 远端严格单并发
template <class OnStart, class OnDone>
Outcome pipe_tasks(Clients &clients, const std::atomic<bool> &cancel, std::string_view tag,
                   const std::vector<Task> &tasks, OnStart &&on_start, OnDone &&on_done) {
  log_line("[" + std::string(tag) + "] " + std::to_string(tasks.size()) + " item(s)");
  if (tasks.empty()) {
    log_line("[" + std::string(tag) + "] done");
    return Outcome::Done;
  }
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
      if (!cur->tbl) { // 远端故障: 不落盘, 下轮 plan 照旧排到
        log_line("[" + std::string(tag) + "] " + cur->lbl + " ... 远端故障, 跳过");
        on_done(0);
        continue;
      }
      const std::int64_t rows = cur->tbl->num_rows();
      tick::timed(std::string(tag) + " 落盘 " + cur->lbl, std::nullopt, [&] { fundamental::put(cur->task, cur->tbl); });
      cur->tbl.reset();
      log_line("[" + std::string(tag) + "] " + cur->lbl + " ... " + std::to_string(rows) + " rows");
      on_done(rows);
    }
  });

  Outcome out = Outcome::Done;
  for (const Task &t : tasks) {
    if (cancel.load(std::memory_order_relaxed)) {
      out = Outcome::Cancelled;
      break;
    }
    const std::string lbl = fundamental::label(t);
    on_start(t, lbl);
    std::shared_ptr<arrow::Table> tbl =
        tick::timed(std::string(tag) + " " + lbl, fundamental::from<Bq>(*t.spec) ? kBqPeer : kTuPeer,
                    [&] { return fundamental::fetch(clients, t); });
    {
      std::unique_lock lk(mu);
      cv.wait(lk, [&] { return !slot.has_value(); });
      slot = Pending{t, std::move(tbl), lbl};
    }
    cv.notify_one();
  }
  {
    std::lock_guard lk(mu);
    eof = true;
  }
  cv.notify_one();
  writer.join();

  log_line("[" + std::string(tag) + "] " + (out == Outcome::Done ? "done" : "cancelled"));
  return out;
}

} // namespace

std::string short_time(std::time_t t) {
  const std::tm tm_buf = safe_localtime(&t);
  char buf[16];
  std::snprintf(buf, sizeof(buf), "%02d-%02d %02d:%02d", tm_buf.tm_mon + 1,
                tm_buf.tm_mday, tm_buf.tm_hour, tm_buf.tm_min);
  return buf;
}

SyncService::SyncService() { Start(); }

SyncService::~SyncService() { Stop(); }

bool SyncService::run(SyncRequest &req) {
  static constexpr const char *kOpName[] = {"sync", "audit", "repair"};
  const tick::Bar bar(kOpName[static_cast<std::size_t>(req.op)]);
  if (!book_)
    book_ = std::make_unique<Book>();
  {
    std::lock_guard lk(mutex);
    state.op = req.op;
    state.table = req.table;
    state.incremental = req.incremental;
  }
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

SyncResult SyncService::build_and_publish(std::uint64_t seq, const Round &r) {
  tick::Step st("AssetInfo 构建");
  const auto say = [this, &st](std::string m) {
    st.to("AssetInfo 构建: " + m);
    std::lock_guard lk(mutex);
    state.message = std::move(m);
    publish();
  };
  SyncResult out;
  out.seq = seq;
  out.rebuilt = true;
  out.ok = out.asset_info.build(r, *this, say);
  std::vector<TableStat> tables = snapshot_tables(*book_, r);
  {
    std::lock_guard lk(mutex);
    state.tables = std::move(tables);
    if (!out.ok) {
      state.message = "本地 parquet 缺失 — 点击 Update 联网同步";
    } else {
      const AssetInfo &a = out.asset_info;
      state.stock_count = static_cast<std::size_t>(std::ranges::count_if(a.stocks, &StockInfo::known));
      state.factor_stock_count = 0;
      for (std::size_t id = 0; id < a.factors.size(); ++id)
        state.factor_stock_count += !a.factors[id].empty();
      state.trading_days_count = static_cast<std::size_t>(std::ranges::count_if(a.days, &CalendarDay::trading));
      state.date_range_start = a.days.front().date;
      state.date_range_end = a.days.back().date;
      state.last_update = now_str();
      state.message.clear();
    }
    publish();
  }
  if (out.ok)
    out.asset_info.events.seq = seq;
  return out;
}

bool SyncService::run_sync(const SyncRequest &req) {
  const auto edit = [this](auto &&fn) {
    std::lock_guard lk(mutex);
    fn(state);
    publish();
  };
  const auto say = [&](std::string m) { edit([&](SyncState &s) { s.message = std::move(m); }); };
  const auto set_quota = [&](bigquant::Client &c, bool start) {
    const bigquant::Quota q = quota_of(c, start);
    edit([&](SyncState &s) {
      if (start)
        s.quota_start = q.used;
      s.quota_weekly = q.weekly;
      s.quota_used = q.used;
      s.quota_time = now_str();
    });
  };
  const auto run_lane = [&](Lane l, Clients &clients, const std::vector<Task> &tasks) {
    const std::string tag = kLaneDef[l].tag;
    edit([&](SyncState &s) { s.lanes[l].run = LaneRun::Syncing; });
    const Outcome o = pipe_tasks(
        clients, cancel_, tag + ".sync", tasks,
        [&](const Task &t, const std::string &lbl) {
          edit([&](SyncState &s) {
            s.lanes[l].current = t.spec->name;
            s.message = "同步 " + tag + ": " + lbl;
          });
        },
        [&](std::int64_t rows) {
          std::lock_guard lk(mutex);
          ++state.lanes[l].done;
          state.lanes[l].rows += rows;
          publish(1);
        });
    edit([&](SyncState &s) {
      s.lanes[l].current.clear();
      s.lanes[l].run = o == Outcome::Done ? LaneRun::Done : LaneRun::Cancelled;
      s.lanes[l].time = short_time(std::time(nullptr));
    });
  };

  auto r = std::make_unique<Round>();
  bool wrote = false;
  if (req.fundamental || req.bar1m) {
    say("plan 判定 (水位/dedup 窗口)");
    Clients bq_clients;
    bool preflighted = false;

    // 交易日历先齐: 首轮或跨年首日确保 Round::days 完整后再排 bar1m 与快照表
    const std::vector<Task> cal_tasks =
        req.fundamental ? fundamental::sync::plan(fundamental::spec("all_trading_days"), *r) : std::vector<Task>{};
    if (!cal_tasks.empty()) {
      say("preflight: BigQuant 周配额");
      set_quota(bq_clients.bq, true);
      preflighted = true;
      edit([n = cal_tasks.size()](SyncState &s) { s.lanes[kLaneBq] = {LaneRun::Syncing, n}; });
      begin(Phase::Loading, cal_tasks.size());
      run_lane(kLaneBq, bq_clients, cal_tasks);
      wrote = true;
      r = std::make_unique<Round>();
    }

    if (!cancel_.load(std::memory_order_relaxed)) {
      const std::vector<Task> bq_tasks = req.fundamental ? plan_specs<Bq>(*r, false) : std::vector<Task>{};
      const std::vector<Task> tu_tasks = req.fundamental ? plan_specs<Tu>(*r, false) : std::vector<Task>{};
      const std::vector<Task> bar1m_tasks = req.bar1m ? plan_specs<Bq>(*r, true) : std::vector<Task>{};
      const std::size_t cal_done = cal_tasks.size();
      const std::size_t rem = bq_tasks.size() + tu_tasks.size() + bar1m_tasks.size();

      edit([&](SyncState &s) {
        if (req.fundamental) {
          s.lanes[kLaneBq].run = LaneRun::Queued;
          s.lanes[kLaneBq].total = cal_done + bq_tasks.size();
          if (cal_done == 0)
            s.lanes[kLaneBq].done = 0, s.lanes[kLaneBq].rows = 0;
          s.lanes[kLaneTu] = {LaneRun::Queued, tu_tasks.size()};
        }
        if (req.bar1m)
          s.lanes[kLaneBar1m] = {LaneRun::Queued, bar1m_tasks.size()};
      });

      if (rem == 0 && cal_done == 0) {
        const std::string t = short_time(std::time(nullptr));
        edit([&](SyncState &s) {
          for (std::size_t i = 0; i < kLanes; ++i)
            if (const Lane l = Lane(i); req.*kLaneDef[l].on)
              s.lanes[l].run = LaneRun::Done, s.lanes[l].time = t;
        });
      } else {
        if ((!bq_tasks.empty() || !bar1m_tasks.empty()) && !preflighted) {
          say("preflight: BigQuant 周配额");
          set_quota(bq_clients.bq, true);
          preflighted = true;
        }
        total.store(cal_done + rem, std::memory_order_relaxed);
        if (cal_done == 0)
          begin(Phase::Loading, rem);
        else
          publish();

        log_line("[sync] from " + std::to_string(fundamental::kSyncStart) +
                 " (lookback=" + std::to_string(fundamental::kLookbackDays) +
                 "d, dedup=" + std::to_string(fundamental::kDedupSeconds) + "s)");

        std::thread tu_thread;
        if (req.fundamental) {
          tu_thread = std::thread([&] {
            Clients tu_clients;
            run_lane(kLaneTu, tu_clients, tu_tasks);
          });
        }
        if (req.fundamental)
          run_lane(kLaneBq, bq_clients, bq_tasks);
        if (req.bar1m)
          run_lane(kLaneBar1m, bq_clients, bar1m_tasks);
        if (tu_thread.joinable())
          tu_thread.join();

        if (preflighted)
          set_quota(bq_clients.bq, false);
        wrote = true;
      }
    }
    if (wrote)
      r = std::make_unique<Round>();
  }

  if (req.keep && !wrote) {
    say({});
    handoff.post({.seq = req.seq});
    return true;
  }
  handoff.post(build_and_publish(req.seq, *r));
  return true;
}

bool SyncService::run_audit(const SyncRequest &req) {
  const auto publish_snap = [this](const Round &r) {
    std::vector<TableStat> snap = snapshot_tables(*book_, r);
    std::lock_guard lk(mutex);
    state.tables = std::move(snap);
    publish();
  };
  const auto set_quota = [this](bigquant::Client &c, bool start) {
    const bigquant::Quota q = quota_of(c, start);
    std::lock_guard lk(mutex);
    if (start)
      state.quota_start = q.used;
    state.quota_weekly = q.weekly;
    state.quota_used = q.used;
    state.quota_time = now_str();
  };

  const Round r;
  Clients clients;
  set_quota(clients.bq, true);

  std::vector<std::vector<Unit>> tables;
  for (const Spec &s : fundamental::SPECS) {
    if (!fundamental::audit::audited(s) || (!req.table.empty() && s.name != req.table))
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
  publish_snap(r);

  log_line("[bigquant.audit] " + (req.table.empty() ? std::string("全部表") : req.table) +
           (req.incremental ? " (增量) " : " ") + std::to_string(units.size()) + " item(s)");

  Outcome stop = Outcome::Done;
  for (const Unit &u : units) {
    if (cancel_.load(std::memory_order_relaxed)) {
      stop = Outcome::Cancelled;
      break;
    }
    const std::string lbl = fundamental::audit::label(u);
    {
      std::lock_guard lk(mutex);
      state.message = lbl;
      publish();
    }
    const fundamental::audit::Result res =
        tick::timed("bigquant.audit " + lbl, kBqPeer, [&] { return fundamental::audit::run(clients, u); });
    book_->put(u, res, stamp_hm(std::time(nullptr)));
    set_quota(clients.bq, false);
    std::vector<TableStat> snap = snapshot_tables(*book_, r);
    {
      std::lock_guard lk(mutex);
      state.tables = std::move(snap);
    }
    publish(1);
    log_line("[bigquant.audit] " + lbl + " ... " + std::to_string(res.diffs.size()) + " 处不一致");
  }
  log_line(std::string("[bigquant.audit] ") + (stop == Outcome::Done ? "done" : "cancelled"));

  {
    std::lock_guard lk(mutex);
    state.message.clear();
  }
  handoff.post({req.seq, false, false, {}});
  return stop == Outcome::Done;
}

bool SyncService::run_repair(const SyncRequest &req) {
  const Spec &s = fundamental::spec(req.table);
  auto r = std::make_unique<Round>();
  std::vector<std::string> groups;
  for (const Book::Row &row : book_->sheet(s, *r).rows)
    groups.push_back(row.group);
  assert(!groups.empty() && "repair: 该表无差异");

  const std::vector<Task> tasks = fundamental::audit::repair(s, *r, groups);
  std::set<misc::Ym> months;
  std::set<int> years;
  for (const Task &t : tasks) {
    const misc::Ym ym = misc::ym_of(t.at);
    months.insert(ym);
    years.insert(ym / 100);
  }

  const auto set_quota = [this](bigquant::Client &c, bool start) {
    const bigquant::Quota q = quota_of(c, start);
    std::lock_guard lk(mutex);
    if (start)
      state.quota_start = q.used;
    state.quota_weekly = q.weekly;
    state.quota_used = q.used;
    state.quota_time = now_str();
  };

  Clients clients;
  set_quota(clients.bq, true);
  begin(Phase::Running, tasks.size() + years.size());

  const Outcome pulled = pipe_tasks(
      clients, cancel_, "bigquant.repair", tasks,
      [this](const Task &, const std::string &lbl) {
        std::lock_guard lk(mutex);
        state.message = "重拉 " + lbl;
        publish();
      },
      [this](std::int64_t) { publish(1); });
  set_quota(clients.bq, false);

  r = std::make_unique<Round>();
  if (pulled == Outcome::Done) {
    const std::vector<Unit> units =
        fundamental::audit::plan(s, *r, [&](const Slot &sl) { return months.contains(sl.ym()); });
    assert(units.size() == years.size() && "repair: 复核单元数不符");
    for (const Unit &u : units) {
      if (cancel_.load(std::memory_order_relaxed))
        break;
      const std::string lbl = fundamental::audit::label(u);
      {
        std::lock_guard lk(mutex);
        state.message = "复核 " + lbl;
        publish();
      }
      const fundamental::audit::Result res =
          tick::timed("bigquant.repair 复核 " + lbl, kBqPeer, [&] { return fundamental::audit::run(clients, u); });
      book_->put(u, res, stamp_hm(std::time(nullptr)));
      set_quota(clients.bq, false);
      publish(1);
      log_line("[bigquant.repair] " + lbl + " ... " + std::to_string(res.diffs.size()) + " 处不一致");
    }
  }

  handoff.post(build_and_publish(req.seq, *r));
  return true;
}

} // namespace GUI::Database
