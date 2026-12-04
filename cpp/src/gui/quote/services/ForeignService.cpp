#include "gui/quote/services/ForeignService.hpp"

#include "disk/Disk.hpp"
#include "misc/profiler.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <optional>
#include <string>

namespace GUI::Quote {

namespace {

// 此刻所在根 (快照只写它; 防停盘时的旧快照 / 时钟偏差改写别的根): 快照时刻与本机此刻差不过一根
constexpr long kTickSlack = 1;

bool any_of(const Strip &s) { return (s.has | s.exact).any(); }

RawBar raw_of(const sina::FutBar &b) { return {b.open, b.high, b.low, b.close, static_cast<float>(b.volume), static_cast<float>(b.hold)}; }

} // namespace

ForeignService::ForeignService() {
  lag_.fill(true);
  if (disk::exists(disk::ForeignLive)) {
    const std::vector<RawDay> old = foreign_read(disk::read(disk::ForeignLive));
    if (!old.empty()) {
      first_ = old.front().date;
      win_.resize(old.size());
      for (size_t j = 0; j < old.size(); ++j)
        for (size_t k = 0; k < kForeigns; ++k)
          if (old[j].s[k])
            win_[j][k] = *old[j].s[k];
    }
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    roll(misc::today_ymd());
    publish();
  }
  ticker_ = std::thread(&ForeignService::ticker, this);
  barker_ = std::thread(&ForeignService::barker, this);
  dayer_ = std::thread(&ForeignService::dayer, this);
}

ForeignService::~ForeignService() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    stop_ = true;
  }
  rest_.notify_all();
  ticker_.join();
  barker_.join();
  dayer_.join();
}

std::shared_ptr<const ForeignView> ForeignService::view() const {
  std::lock_guard<std::mutex> lock(mu_);
  return view_;
}

FeedStatus ForeignService::status() const {
  std::lock_guard<std::mutex> lock(mu_);
  const size_t lag = static_cast<size_t>(std::ranges::count(lag_, true));
  return {date_, sec_, pending_, fetched_, lag, lag, true, map_.size(), saved_, net_ms_, lock_ms_, 1, kTick + kStall, seen_};
}

// ---------------------------------------------------------------------------
// 近日窗
// ---------------------------------------------------------------------------
int ForeignService::index(misc::Ymd d) const {
  const long j = (misc::to_days(d) - misc::to_days(first_)).count();
  return j >= 0 && j < kWindow ? static_cast<int>(j) : -1;
}

void ForeignService::roll(misc::Ymd today) {
  const misc::Ymd first = misc::add_days(today, 1 - kWindow);
  if (first == first_ && win_.size() == static_cast<size_t>(kWindow) && map_)
    return;
  std::vector<Window> nw(static_cast<size_t>(kWindow));
  for (size_t j = 0; j < win_.size(); ++j) {
    const misc::Ymd d = misc::add_days(first_, static_cast<int>(j));
    if (d < first) { // 出窗: 原样转作归档 (已有的不覆盖)
      RawDay r{.date = d};
      bool any = false;
      for (size_t k = 0; k < kForeigns; ++k)
        if (any_of(win_[j][k]))
          r.s[k] = std::make_shared<const Strip>(win_[j][k]), any = true;
      if (any && !disk::exists(disk::ForeignDay, {.date = d}))
        disk::write(disk::ForeignDay, {.date = d}, foreign_blob(r));
      continue;
    }
    if (const long n = (misc::to_days(d) - misc::to_days(first)).count(); n < kWindow)
      nw[static_cast<size_t>(n)] = std::move(win_[j]);
  }
  win_ = std::move(nw);
  first_ = first;
  dirty_.assign(static_cast<size_t>(kWindow), {});
  for (auto &d : dirty_)
    d.fill(true);
  relayout();
}

void ForeignService::relayout() {
  map_ = misc::Mapped(disk::path(disk::ForeignLive), foreign_bytes(kWindow));
  foreign_layout(map_.data(), first_, kWindow);
  for (int j = 0; j < kWindow; ++j)
    for (size_t k = 0; k < kForeigns; ++k)
      for (int i = 0; i < kMinutes; ++i)
        foreign_put(map_.data(), kWindow, j, k, i, win_[static_cast<size_t>(j)][k]);
  map_.commit();
}

template <class F>
bool ForeignService::touch(size_t k, Wall w, F &&f) {
  const int j = index(w.date);
  if (j < 0)
    return false;
  Strip &s = win_[static_cast<size_t>(j)][k];
  if (!f(s, static_cast<size_t>(w.i)))
    return false;
  foreign_put(map_.data(), kWindow, j, k, w.i, s);
  dirty_[static_cast<size_t>(j)][k] = true;
  saved_ = std::time(nullptr);
  return true;
}

// ---------------------------------------------------------------------------
// 三档来源 (见文件头)
// ---------------------------------------------------------------------------
void ForeignService::take(const std::vector<sina::Tick> &ts) {
  const Wall now = wall_now();
  for (const sina::Tick &t : ts) {
    if (t.price <= 0)
      continue;
    size_t k = 0;
    while (k < kForeigns && foreign_sym(k) != t.sym)
      ++k;
    assert(k < kForeigns && "外盘快照: 回包里有品种表外的码");
    if (t.last_close > 0 && t.last_close != ref_[k])
      ref_[k] = t.last_close, ref_dirty_ = true;
    const Wall w{t.date, t.sec / 60};
    if (std::abs(wall_minutes(w, now)) > kTickSlack)
      continue;
    touch(k, w, [&](Strip &s, size_t i) {
      if (s.exact[i])
        return false;
      RawBar &b = s.bar[i];
      const RawBar was = b;
      const float p = t.price;
      if (!s.has[i])
        b = {p, p, p, p, 0, static_cast<float>(t.hold)}, s.has.set(i);
      else
        b.high = std::max(b.high, p), b.low = std::min(b.low, p), b.close = p, b.hold = static_cast<float>(t.hold);
      return std::memcmp(&was, &b, sizeof(b)) != 0;
    });
  }
}

void ForeignService::take_1m(size_t k, const std::vector<sina::FutBar> &bars, Wall settled) {
  if (bars.empty())
    return;
  const auto at = [](const sina::FutBar &b) { return wall_label(b.date, b.minute); };
  const Wall last = at(bars.back());
  size_t j = 0;
  for (Wall w = at(bars.front()); w <= last; w = wall_next(w)) {
    while (j < bars.size() && at(bars[j]) < w)
      ++j;
    const sina::FutBar *b = j < bars.size() && at(bars[j]) == w ? &bars[j] : nullptr;
    const bool fin = w < settled;
    touch(k, w, [&](Strip &s, size_t i) {
      if (s.exact[i] || (!fin && !b)) // 定稿的不再改; 未定稿又无根: 快照写着的照留
        return false;
      const RawBar nb = b ? raw_of(*b) : RawBar{};
      const bool same = s.has[i] == (b != nullptr) && (!b || std::memcmp(&s.bar[i], &nb, sizeof(nb)) == 0) && !fin;
      s.has[i] = b != nullptr, s.bar[i] = nb, s.exact[i] = fin;
      return !same;
    });
  }
}

void ForeignService::publish() {
  const ForeignView *o = view_.get();
  auto v = std::make_shared<ForeignView>();
  v->days.resize(static_cast<size_t>(kWindow));
  bool any = !o, past = false;
  for (size_t j = 0; j < static_cast<size_t>(kWindow); ++j) {
    RawDay &r = v->days[j];
    r.date = misc::add_days(first_, static_cast<int>(j));
    const RawDay *od = o ? o->day(r.date) : nullptr;
    for (size_t k = 0; k < kForeigns; ++k) {
      if (od && !dirty_[j][k]) {
        r.s[k] = od->s[k];
        continue;
      }
      const Strip &s = win_[j][k];
      r.s[k] = any_of(s) ? std::make_shared<const Strip>(s) : nullptr;
      any = true, past = past || j + 1 < static_cast<size_t>(kWindow);
      dirty_[j][k] = false;
    }
  }
  if (!any && !ref_dirty_ && !daily_dirty_)
    return;
  past_ += past + daily_dirty_; // 日 K 换了 = 往日变了 (价格库的历史投影随之重算)
  ref_dirty_ = daily_dirty_ = false;
  v->past = past_;
  v->ref = ref_;
  v->daily = daily_;
  view_ = std::move(v);
}

// ---------------------------------------------------------------------------
// 两条线程
// ---------------------------------------------------------------------------
void ForeignService::ticker() {
  TraceThread("ForeignTick");
  sina::Client c(sina::kQuoteHost);
  std::vector<std::string> syms(kForeigns);
  for (size_t k = 0; k < kForeigns; ++k)
    syms[k] = foreign_sym(k);
  while (true) {
    const std::optional<std::vector<sina::Tick>> got = c.ticks(syms);
    std::unique_lock<std::mutex> lock(mu_);
    if (stop_)
      return;
    roll(misc::today_ymd());
    if (got) {
      const misc::Local l = misc::local_now();
      date_ = l.date, sec_ = l.sec, seen_ = std::chrono::steady_clock::now();
      take(*got);
    }
    publish();
    if (rest_.wait_for(lock, std::chrono::seconds(kTick), [&] { return stop_; }))
      return;
  }
}

void ForeignService::barker() {
  TraceThread("ForeignBars");
  sina::Client global(sina::kGlobalHost), inner(sina::kInnerHost), index(sina::kIndexHost);
  const auto fetch = [&](size_t k) -> std::optional<std::vector<sina::FutBar>> {
    const ForeignDef &d = kForeignDefs[k];
    switch (d.api) {
    case Api::Global:
      return global.global_bars(d.code);
    case Api::Inner:
      return inner.inner_bars(d.code);
    case Api::Index:
      return index.index_bars(d.code);
    }
    assert(false && "外盘: 未知的源");
    return std::nullopt;
  };
  // 一轮: 各品种取一次, 回包当场并入; 本轮待取 / 已取 / 用时 / 缺口随之记进状态
  const auto round = [&] {
    {
      std::lock_guard<std::mutex> lock(mu_);
      pending_ += kForeigns;
    }
    for (size_t k = 0; k < kForeigns; ++k) {
      const auto t0 = std::chrono::steady_clock::now();
      const std::optional<std::vector<sina::FutBar>> got = fetch(k);
      const auto t1 = std::chrono::steady_clock::now();
      std::lock_guard<std::mutex> lock(mu_);
      if (stop_)
        return false;
      const auto ms = [](auto d) { return std::chrono::duration<double, std::milli>(d).count(); };
      const auto ema = [](double o, double x) { return o > 0 ? o + kEma * (x - o) : x; };
      net_ms_ = ema(net_ms_, ms(t1 - t0)), lock_ms_ = ema(lock_ms_, ms(std::chrono::steady_clock::now() - t1));
      --pending_, fetched_ += got.has_value(), lag_[k] = !got;
      roll(misc::today_ymd());
      if (got)
        take_1m(k, *got, wall_at(std::time(nullptr) - kSettle));
      publish();
    }
    return true;
  };
  while (round()) {
    std::unique_lock<std::mutex> lock(mu_);
    if (rest_.wait_for(lock, std::chrono::seconds(kBarTick), [&] { return stop_; }))
      return;
  }
}

void ForeignService::dayer() {
  TraceThread("ForeignDaily");
  sina::Client inner(sina::kInnerHost), index(sina::kIndexHost);
  misc::Ymd done = 0; // 末次取齐日 K 的自然日
  while (true) {
    if (const misc::Ymd t = misc::today_ymd(); t != done) {
      bool all = true;
      for (size_t k = 0; k < kForeigns; ++k) {
        const ForeignDef &d = kForeignDefs[k];
        const std::optional<std::vector<sina::FutBar>> got = d.api == Api::Global  ? inner.global_daily(d.code)
                                                             : d.api == Api::Inner ? inner.inner_daily(d.code)
                                                                                   : index.index_daily(d.code);
        std::lock_guard<std::mutex> lock(mu_);
        if (stop_)
          return;
        all = all && got.has_value();
        if (got)
          take_daily(k, *got), publish();
      }
      if (all)
        done = t;
    }
    std::unique_lock<std::mutex> lock(mu_);
    if (rest_.wait_for(lock, std::chrono::seconds(kDailyRetry), [&] { return stop_; }))
      return;
  }
}

void ForeignService::take_daily(size_t k, const std::vector<sina::FutBar> &bars) {
  auto d = std::make_shared<std::vector<DayK>>();
  d->reserve(bars.size());
  for (const sina::FutBar &b : bars)
    if (b.close > 0)
      d->push_back({b.date, b.open, b.high, b.low, b.close});
  assert(std::ranges::is_sorted(*d, {}, &DayK::date) && "外盘日 K: 须日升序");
  daily_[k] = std::move(d), daily_dirty_ = true;
}

} // namespace GUI::Quote
