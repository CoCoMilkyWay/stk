#include "gui/quote/services/ForeignService.hpp"

#include "disk/Disk.hpp"
#include "misc/profiler.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <optional>
#include <string>

namespace GUI::Quote {

namespace {

// 此刻所在根 (快照只写它; 防停盘时的旧快照 / 时钟偏差改写别的根): 快照时刻与本机此刻差不过一根
constexpr long kTickSlack = 1;

disk::Key key_of(size_t k, Lvl l) { return {.level = kLvlName[l], .name = kForeignDefs[k].code}; }

// 新浪的一根 → 一级的根 (分钟 K: t = 标号; 日 K: t = 交易日 + 收盘时刻)
LvlBar bar_of(size_t k, Lvl l, const sina::FutBar &b) {
  const ForeignDef &d = kForeignDefs[k];
  const double t = l == kL1d ? wall_abs(b.date, d.close + tz_shift(d.tz, b.date)) : wall_abs(b.date, b.minute);
  return {static_cast<uint32_t>(t), b.open, b.high, b.low, b.close};
}

// 源 api 有的级 → 新浪的取法 (type = 分钟数; 日 K 另走)
bool has_lvl(Api api, Lvl l) {
  switch (api) {
  case Api::Global:
    return true;
  case Api::Inner:
    return l == kL1m || l == kL5m || l == kL15m || l == kL1d;
  case Api::Index:
    return l == kL1m || l == kL1d;
  }
  assert(false && "外盘: 未知的源");
  return false;
}

} // namespace

ForeignService::ForeignService() {
  lag_.fill(true);
  constexpr const char *kPartName[kLvls] = {"1 分钟 K", "5 分钟 K", "15 分钟 K", "30 分钟 K", "60 分钟 K", "日 K"};
  for (int l = 0; l < kLvls; ++l)
    part_[static_cast<size_t>(l)].name = kPartName[l];
  {
    std::lock_guard<std::mutex> lock(mu_);
    for (size_t k = 0; k < kForeigns; ++k)
      for (int l = 0; l < kLvls; ++l)
        if (const disk::Key key = key_of(k, static_cast<Lvl>(l)); disk::exists(disk::ForeignK, key)) {
          const KLine got = kline_read(disk::read(disk::ForeignK, key));
          merge(k, static_cast<Lvl>(l), got, false);
          bytes_ += sizeof(LvlBar) * got.size();
        }
    publish();
  }
  ticker_ = std::thread(&ForeignService::ticker, this);
  barker_ = std::thread(&ForeignService::barker, this);
  coarse_ = std::thread(&ForeignService::coarse, this);
}

ForeignService::~ForeignService() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    stop_ = true;
  }
  rest_.notify_all();
  ticker_.join();
  barker_.join();
  coarse_.join();
}

std::shared_ptr<const ForeignView> ForeignService::view() const {
  std::lock_guard<std::mutex> lock(mu_);
  return view_;
}

FeedStatus ForeignService::status() const {
  std::lock_guard<std::mutex> lock(mu_);
  const size_t lag = static_cast<size_t>(std::ranges::count(lag_, true));
  return {date_, sec_, pending_, fetched_, lag, lag, true, bytes_, saved_, net_ms_, lock_ms_, 1, kTick + kStall, seen_, {part_.begin(), part_.end()}};
}

// ---------------------------------------------------------------------------
// 并入
// ---------------------------------------------------------------------------
void ForeignService::merge(size_t k, Lvl l, std::span<const LvlBar> got, bool save) {
  KLine &q = k_[k][static_cast<size_t>(l)];
  const size_t n0 = q.size();
  if (!kline_merge(q, got))
    return;
  dirty_[k][static_cast<size_t>(l)] = true;
  for (const LvlBar &b : got)
    low_ = std::min(low_, b.t);
  if (save) {
    disk::write(disk::ForeignK, key_of(k, l), kline_blob(q));
    bytes_ += sizeof(LvlBar) * (q.size() - n0), saved_ = std::time(nullptr);
  }
}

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
    const uint32_t at = static_cast<uint32_t>(wall_abs(w.date, w.i + 1)); // 此刻所在分钟的标号
    const KLine &q = k_[k][kL1m];
    const auto it = std::ranges::lower_bound(q, at, {}, &LvlBar::t);
    const float p = t.price;
    const LvlBar b = it != q.end() && it->t == at ? LvlBar{at, it->open, std::max(it->high, p), std::min(it->low, p), p} : LvlBar{at, p, p, p, p};
    merge(k, kL1m, {&b, 1}, false);
  }
}

void ForeignService::take(size_t k, Lvl l, const std::vector<sina::FutBar> &bars) {
  std::vector<LvlBar> got;
  got.reserve(bars.size());
  for (const sina::FutBar &b : bars)
    if (b.close > 0)
      got.push_back(bar_of(k, l, b));
  std::ranges::sort(got, {}, &LvlBar::t);
  merge(k, l, got, true);
}

void ForeignService::publish() {
  const ForeignView *o = view_.get();
  const misc::Ymd today = misc::today_ymd(), first = misc::add_days(today, 1 - kWindow);
  const bool moved = !o || o->days.front().date != first;
  bool any = moved || ref_dirty_;
  for (const auto &d : dirty_)
    any = any || std::ranges::any_of(d, [](bool x) { return x; });
  if (!any)
    return;
  auto v = std::make_shared<ForeignView>();
  v->days.resize(static_cast<size_t>(kWindow));
  for (size_t k = 0; k < kForeigns; ++k) {
    bool changed = false;
    for (size_t l = 0; l < static_cast<size_t>(kLvls); ++l) {
      v->k[k][l] = o && !dirty_[k][l] ? o->k[k][l] : k_[k][l].empty() ? nullptr
                                                                      : std::make_shared<const KLine>(k_[k][l]);
      changed = changed || dirty_[k][l], dirty_[k][l] = false;
    }
    for (size_t j = 0; j < static_cast<size_t>(kWindow); ++j) {
      RawDay &r = v->days[j];
      r.date = misc::add_days(first, static_cast<int>(j));
      const RawDay *od = o ? o->day(r.date) : nullptr;
      r.s[k] = od && !changed ? od->s[k] : foreign_compose(*v, k, r.date);
    }
  }
  const double start = wall_abs(today, 0), window = wall_abs(first, 0);
  past_ += low_ < start, old_ += low_ < window;
  low_ = UINT32_MAX, ref_dirty_ = false;
  v->past = past_, v->old = old_, v->ref = ref_;
  view_ = std::move(v);
}

// ---------------------------------------------------------------------------
// 三条线程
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
    return d.api == Api::Global ? global.global_bars(d.code, 1) : d.api == Api::Inner ? inner.inner_bars(d.code, 1)
                                                                                      : index.index_bars(d.code);
  };
  // 一轮: 各品种取一次, 回包当场并入; 本轮待取 / 已取 / 用时 / 缺口随之记进状态
  const auto round = [&] {
    {
      std::lock_guard<std::mutex> lock(mu_);
      pending_ += kForeigns, part_[kL1m].pending = kForeigns, part_[kL1m].done = 0;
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
      FeedPart &pt = part_[kL1m];
      --pt.pending, ++pt.done, miss_[kL1m][k] = !got, pt.lack = static_cast<size_t>(std::ranges::count(miss_[kL1m], true));
      if (pt.pending == 0)
        pt.last = std::time(nullptr);
      if (got)
        take(k, kL1m, *got);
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

void ForeignService::coarse() {
  TraceThread("ForeignCoarse");
  sina::Client global(sina::kGlobalHost), inner(sina::kInnerHost), index(sina::kIndexHost);
  const auto fetch = [&](size_t k, Lvl l) -> std::optional<std::vector<sina::FutBar>> {
    const ForeignDef &d = kForeignDefs[k];
    if (l == kL1d)
      return d.api == Api::Global ? inner.global_daily(d.code) : d.api == Api::Inner ? inner.inner_daily(d.code)
                                                                                     : index.index_daily(d.code);
    return d.api == Api::Global ? global.global_bars(d.code, kLvlMin[l]) : inner.inner_bars(d.code, kLvlMin[l]);
  };
  std::array<std::chrono::steady_clock::time_point, kLvls> due{}; // [级] 下一轮的时刻 (日 K 另按换日)
  misc::Ymd day = 0;                                              // 日 K 末次取齐的自然日
  while (true) {
    const auto now = std::chrono::steady_clock::now();
    for (int l = kL5m; l < kLvls; ++l) {
      const Lvl lv = static_cast<Lvl>(l);
      const misc::Ymd today = misc::today_ymd();
      if (lv == kL1d ? day == today : now < due[static_cast<size_t>(l)])
        continue;
      bool all = true;
      {
        std::lock_guard<std::mutex> lock(mu_);
        FeedPart &pt = part_[static_cast<size_t>(l)];
        pt.pending = static_cast<size_t>(std::ranges::count_if(kForeignDefs, [&](const ForeignDef &d) { return has_lvl(d.api, lv); })), pt.done = 0;
      }
      for (size_t k = 0; k < kForeigns; ++k) {
        if (!has_lvl(kForeignDefs[k].api, lv))
          continue;
        const std::optional<std::vector<sina::FutBar>> got = fetch(k, lv);
        std::lock_guard<std::mutex> lock(mu_);
        if (stop_)
          return;
        all = all && got.has_value();
        FeedPart &pt = part_[static_cast<size_t>(l)];
        --pt.pending, ++pt.done, miss_[static_cast<size_t>(l)][k] = !got, pt.lack = static_cast<size_t>(std::ranges::count(miss_[static_cast<size_t>(l)], true));
        if (pt.pending == 0)
          pt.last = std::time(nullptr);
        if (got)
          take(k, lv, *got), publish();
      }
      if (lv == kL1d && all)
        day = today;
      due[static_cast<size_t>(l)] = now + std::chrono::seconds(all ? kCoarseTick : kCoarseCheck);
    }
    std::unique_lock<std::mutex> lock(mu_);
    if (rest_.wait_for(lock, std::chrono::seconds(kCoarseCheck), [&] { return stop_; }))
      return;
  }
}

} // namespace GUI::Quote
