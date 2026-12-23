#include "live/engine/broker/Broker.hpp"
#include "lib/base/thread/Detach.hpp"
#include "live/engine/broker/Base.hpp"
#include "live/engine/broker/Trace.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <mutex>
#include <tuple>
#include <utility>

namespace live {

Snapshot::Snapshot(std::vector<Fill> f, Keyed<Position> h, std::vector<Pending> o, Keyed<Debt> d, Account a)
    : fills(std::move(f)), positions(std::move(h)), pendings(std::move(o)), debts(std::move(d)), account(a) {
  std::ranges::stable_sort(fills, {}, [](const Fill &x) { return std::tie(x.sec, x.fill_id); });
  const auto group = [&](const Sec &s) -> Activity & {
    const auto [i, fresh] = activity.at.try_emplace(s.code, activity.list.size());
    if (fresh)
      activity.list.push_back(Activity{s});
    return activity.list[i->second];
  };
  for (size_t i = 0; i < fills.size(); ++i) {
    const Fill &x = fills[i];
    Activity &r = group(x);
    need(r.exch == x.exch, "成交 %s 沪深标志不一致", x.code.c_str());
    r.filled.rows.push_back(i);
    r.filled.qty[x.side] += x.qty;
    r.amount[x.side] += x.amount;
  }
  n_traded_ = activity.list.size();
  for (size_t i = 0; i < pendings.size(); ++i) {
    const Pending &x = pendings[i];
    Activity &r = group(x);
    r.open.rows.push_back(i);
    r.open.qty[x.side] += x.left();
  }
}

bool synced(const Position &h, const Activity *a) { return h.balance <= 0 || h.traded == (a ? a->filled.qty : Sides<int64_t>{}); }

Orphans orphans(const Snapshot &s) {
  Orphans out;
  for (const Debt &d : s.debts.list)
    if (d.amount > 0 && !s.balance(d.code))
      out.list.push_back(&d);
  std::ranges::stable_sort(out.list, {}, &Debt::amount);
  for (const Debt *d : out.list)
    out.amount += d->amount;
  return out;
}

nlohmann::json to_json(const OrderReq &o) {
  return {{"code", o.code}, {"name", o.name}, {"side", side_name(o.side)}, {"credit", credit_name(o.credit)}, {"price", o.price}, {"qty", o.qty}};
}

nlohmann::json to_json(const RepayReq &r) { return {{"codes", r.codes}, {"cap", r.cap}}; }

// ---- Broker ----

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

constexpr double kEvery = 60;     // 定时刷新周期缺省 [s]
constexpr int kKicks[] = {1, 6};  // 写成功后隔几秒各刷新一次 (限价单可能稍后才成交)
constexpr int kSyncTries = 2;     // 一轮里成交与持仓对不上 (读的那一刻之间又成交) 时最多读几遍
constexpr auto kWatchLinger = 1s; // touch 之后算有人在看的时长

} // namespace

// mu: 发布的一份、进度与上轮结局、轮次与起因; 刷新线程此刻在哪另在 track; 刷新线程脱离 (lib/base/thread/Detach.hpp)
struct Broker::Core : base::Detached {
  std::unique_ptr<Driver> d;
  trace::Track track;

  Refresh progress{.every = kEvery};
  bool hushed = false;                   // 批量下单期间, 不自起刷新 (事务一次一件, 不嵌套)
  uint64_t asked = 0, done = 0;          // 要过 / 刷完的轮号
  std::optional<Clock::time_point> last; // 上一轮结束时刻
  std::vector<Clock::time_point> kicks;
  Clock::time_point watching_until{};

  // 要一轮 → 轮号
  uint64_t want() {
    std::lock_guard lk(mu);
    const uint64_t n = ++asked;
    cv.notify_all();
    return n;
  }

  // 刚写过: 隔几秒各刷一次 (批量下单期间不排)
  void kick() {
    std::lock_guard lk(mu);
    if (hushed)
      return;
    const Clock::time_point now = Clock::now();
    for (const int k : kKicks)
      kicks.push_back(now + std::chrono::seconds(k));
    std::sort(kicks.begin(), kicks.end());
    cv.notify_all();
  }

  // 接上客户端, 记下是谁
  void connect() {
    trace::Span span("接入");
    std::string who = d->connect();
    std::lock_guard lk(mu);
    progress.who = std::move(who);
  }

  // 一件事务 (拉 / 写): 段 (name {kw}) + 接上客户端, 当前线程跑 fn
  template <class F>
  auto txn(const char *name, trace::Kw kw, F &&fn) {
    trace::Span span(name, std::move(kw));
    connect();
    return fn();
  }

  // 一件写: 同 txn, 成了即排写后的几轮
  template <class F>
  auto write(const char *name, trace::Kw kw, F &&fn) {
    auto r = txn(name, std::move(kw), std::forward<F>(fn));
    kick();
    return r;
  }

  // ---- 刷新线程 ----

  // 显式请求随时可起。自动刷新只等最近的期限, 已到期的写后刷新合为一轮。
  const char *await(std::unique_lock<std::mutex> &lk) {
    while (!stop) {
      const auto now = Clock::now();
      if (asked > done)
        return "请求";
      if (hushed || now >= watching_until) {
        cv.wait(lk);
        continue;
      }
      if (!kicks.empty() && now >= kicks.front()) {
        kicks.erase(kicks.begin(), std::upper_bound(kicks.begin(), kicks.end(), now));
        return "写后";
      }
      if (!last)
        return "首轮";
      auto next = kicks.empty() ? Clock::time_point::max() : kicks.front();
      if (progress.every > 0) {
        const auto at = *last + std::chrono::ceil<Clock::duration>(std::chrono::duration<double>(progress.every));
        if (now >= at)
          return "定时";
        next = std::min(next, at);
      }
      if (next == Clock::time_point::max())
        cv.wait(lk);
      else
        cv.wait_until(lk, next);
    }
    return nullptr;
  }

  // 一轮读进一份局部的 Snapshot: 成交与持仓读的那一刻之间又有成交即对不上, 重读至多 kSyncTries 遍, 仍不对留给上层标出
  Snapshot round() {
    for (int i = 1;; ++i) {
      Snapshot s = [&] {
        trace::Span sp("读");
        return d->read();
      }();
      const bool ok = std::ranges::all_of(s.positions.list, [&](const Position &h) { return synced(h, s.activity.find(h.code)); });
      if (!ok)
        trace::ev("unsynced", {{"try", i}});
      if (ok || i == kSyncTries) {
        s.at = sec_now();
        return s;
      }
    }
  }

  bool tick() {
    uint64_t n = 0;
    const char *why = nullptr;
    {
      std::unique_lock lk(mu);
      why = await(lk);
      if (!why)
        return false;
      n = asked;
    }
    const trace::Watch watch(track);
    trace::Span span("刷新", {{"why", why}, {"n", n}});
    // 错误边界: 接不上报在 down, 一轮失败报在 err (保留上一份完整快照), 都等下一个起因再刷
    std::string msg;
    std::shared_ptr<const Snapshot> next;
    std::string down = guard([&] { connect(); });
    if (down.empty())
      msg = guard([&] { next = std::make_shared<const Snapshot>(round()); });
    std::lock_guard lk(mu);
    if (next)
      progress.snap = std::move(next);
    last = Clock::now();
    done = n;
    progress.down = std::move(down);
    progress.err = progress.down.empty() ? std::move(msg) : "";
    cv.notify_all();
    return true;
  }
};

Broker::Broker(std::unique_ptr<Driver> d) : c_(std::make_shared<Core>()) {
  c_->d = std::move(d);
  base::detach(c_, [](Core &c) {
    while (c.tick()) {
    }
  });
}

Broker::~Broker() { c_->halt(); }

Refresh Broker::refresh() const {
  Refresh r;
  {
    std::lock_guard lk(c_->mu);
    r = c_->progress;
  }
  r.at = c_->track.now();
  return r;
}

void Broker::touch() {
  std::lock_guard lk(c_->mu);
  const auto now = Clock::now();
  if (now >= c_->watching_until)
    c_->cv.notify_all();
  c_->watching_until = now + kWatchLinger;
}

void Broker::req() { c_->want(); }

std::shared_ptr<const Snapshot> Broker::sync() {
  const uint64_t n = c_->want();
  std::unique_lock lk(c_->mu);
  c_->cv.wait(lk, [&] { return c_->done >= n || c_->stop; });
  need(!c_->stop, "已断开");
  need(c_->progress.down.empty(), "接不上客户端: " + c_->progress.down);
  need(c_->progress.err.empty(), "刷新失败: " + c_->progress.err);
  assert(c_->progress.snap);
  return c_->progress.snap;
}

void Broker::every(double s) {
  assert(s >= 0);
  {
    std::lock_guard lk(c_->mu);
    c_->progress.every = s;
  }
  c_->cv.notify_all();
}

Terms Broker::terms() {
  return c_->txn("两融条款", trace::Kw::object(), [&] { return c_->d->terms(); });
}

Ledger Broker::ledger(base::Ymd from) {
  return c_->txn("资金流水", {{"from", from}}, [&] { return c_->d->ledger(from); });
}

Placed Broker::place(const OrderReq &o) {
  return c_->write("下单", to_json(o), [&] { return c_->d->place(o); });
}

std::vector<Repaid> Broker::repay(const RepayReq &r) {
  return c_->write("现金还款", to_json(r), [&] { return c_->d->repay(r); });
}

void Broker::batch(const std::function<void()> &fn) {
  {
    std::lock_guard lk(c_->mu);
    assert(!c_->hushed && "批量下单不嵌套");
    c_->hushed = true;
    c_->kicks.clear();
  }
  struct Guard {
    Core &c;
    ~Guard() {
      std::lock_guard lk(c.mu);
      c.hushed = false;
      c.cv.notify_all();
    }
  } g{*c_};
  fn();
}

std::vector<std::string> Broker::steps() const { return c_->d->steps(); }

std::unique_ptr<Mirror> Broker::mirror() const { return c_->d->mirror(); }

} // namespace live
