#include "gui/quote/services/ForeignService.hpp"

#include "disk/Disk.hpp"
#include "misc/profiler.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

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

} // namespace

// 各族的 host 各一条连接, 用到才建 (一线程一份)
struct ForeignService::Hosts {
  std::map<std::string_view, sina::Client> by;
  sina::Client &at(const char *host) { return by.try_emplace(host, host).first->second; }
  // 品种 k 级 l (须 foreign_has) 的 K: 分钟 K 走族的 bars host, 日 K 走 daily host; 没取到 → nullopt
  std::optional<std::vector<sina::FutBar>> bars(size_t k, Lvl l) {
    const ForeignDef &d = kForeignDefs[k];
    const sina::FutDef &f = sina::fut_def(d.api);
    return l == kL1d ? at(f.daily).fut_daily(d.api, d.code) : at(f.bars).fut_bars(d.api, d.code, kLvlMin[l]);
  }
};

ForeignService::ForeignService() {
  constexpr const char *kPartName[kLvls] = {"1 分钟 K", "5 分钟 K", "15 分钟 K", "30 分钟 K", "60 分钟 K", "日 K"};
  for (int l = 0; l < kLvls; ++l)
    part_[static_cast<size_t>(l)].name = kPartName[l];
  {
    std::lock_guard<std::mutex> lock(mu_);
    for (size_t k = 0; k < kForeigns; ++k)
      for (int l = 0; l < kLvls; ++l)
        if (const disk::Key key = key_of(k, static_cast<Lvl>(l)); disk::exists(disk::ForeignK, key)) {
          std::string blob = disk::read(disk::ForeignK, key);
          bool appended = false;
          KLine &q = k_[k][static_cast<size_t>(l)];
          q = kline_read(blob, appended);
          if (!q.empty())
            changed_[k][static_cast<size_t>(l)] = dirty_ = true, low_ = std::min(low_, q.first());
          if (appended) {
            blob = kline_blob(q);
            disk::write(disk::ForeignK, key, blob);
          }
          bytes_ += blob.size();
        }
    post();
  }
  publish();
  ticker_ = std::thread(&ForeignService::ticker, this);
  barker_ = std::thread(&ForeignService::barker, this);
  coarse_ = std::thread(&ForeignService::coarse, this);
  pub_ = std::thread(&ForeignService::publisher, this);
}

ForeignService::~ForeignService() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    stop_ = true;
  }
  wake_.notify_all();
  rest_.notify_all();
  ticker_.join();
  barker_.join();
  coarse_.join();
  pub_.join();
}

std::shared_ptr<const ForeignView> ForeignService::view() const {
  std::lock_guard<std::mutex> lock(pub_mu_);
  return view_;
}

FeedStatus ForeignService::status() const {
  std::lock_guard<std::mutex> lock(pub_mu_);
  return status_;
}

void ForeignService::post() {
  std::lock_guard<std::mutex> lock(pub_mu_);
  status_ = {.date = date_, .sec = sec_, .stall = kTick + kStall, .oldest = seen_, .fill = true, .lap = lap_, .bytes = bytes_, .saved = saved_, .parts = {part_.begin(), part_.end()}};
}

// ---------------------------------------------------------------------------
// 并入
// ---------------------------------------------------------------------------
void ForeignService::merge(size_t k, Lvl l, std::span<const LvlBar> got) {
  KLine &q = k_[k][static_cast<size_t>(l)];
  const std::vector<LvlBar> c = kline_merge(q, got);
  if (c.empty())
    return;
  changed_[k][static_cast<size_t>(l)] = dirty_ = true;
  low_ = std::min(low_, c.front().t);
  const disk::Key key = key_of(k, l);
  const bool fresh = !disk::exists(disk::ForeignK, key);
  const std::string blob = fresh ? kline_blob(q) : kline_tail(c);
  fresh ? disk::write(disk::ForeignK, key, blob) : disk::extend(disk::ForeignK, key, blob);
  bytes_ += blob.size(), saved_ = std::time(nullptr);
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
      ref_[k] = t.last_close, ticked_[k] = dirty_ = true;
    const Wall w{t.date, t.sec / 60};
    if (std::abs(wall_minutes(w, now)) > kTickSlack)
      continue;
    const uint32_t at = static_cast<uint32_t>(wall_abs(w.date, w.i + 1)); // 此刻所在分钟的标号
    const float p = t.price;
    LvlBar &x = tick_[k];
    const LvlBar was = x;
    if (x.t != at) { // 新的一分钟: 自同刻的 1 分钟根起 (无 → 现价)
      const LvlBar *b = k_[k][kL1m].find(at);
      x = b ? *b : LvlBar{at, p, p, p, p};
    }
    x.high = std::max(x.high, p), x.low = std::min(x.low, p), x.close = p;
    if (std::memcmp(&was, &x, sizeof(x)) != 0)
      ticked_[k] = dirty_ = true;
  }
}

void ForeignService::take(size_t k, Lvl l, const std::vector<sina::FutBar> &bars) {
  std::vector<LvlBar> got;
  got.reserve(bars.size());
  for (const sina::FutBar &b : bars)
    if (b.close > 0)
      got.push_back(bar_of(k, l, b));
  std::ranges::sort(got, {}, &LvlBar::t);
  if (l == kL1m && std::ranges::binary_search(got, tick_[k].t, {}, &LvlBar::t)) // 1 分钟 K 取到暂根那刻: 撤暂根
    tick_[k] = {}, ticked_[k] = dirty_ = true;
  merge(k, l, got);
}

// ---------------------------------------------------------------------------
// 发布
// ---------------------------------------------------------------------------
void ForeignService::publisher() {
  TraceThread("ForeignPublish");
  while (true) {
    {
      std::unique_lock<std::mutex> lock(mu_);
      wake_.wait(lock, [&] { return stop_ || stale(); });
      if (stop_)
        return;
    }
    const auto t0 = std::chrono::steady_clock::now();
    publish();
    std::unique_lock<std::mutex> lock(mu_);
    if (rest_.wait_until(lock, t0 + std::chrono::seconds(kPubGap), [&] { return stop_; }))
      return;
  }
}

void ForeignService::publish() {
  const misc::Ymd today = misc::today_ymd(), first = misc::add_days(today, 1 - kWindow);
  auto v = std::make_shared<ForeignView>();
  std::shared_ptr<const ForeignView> o;
  std::array<bool, kForeigns> redo{}; // [品种] K / 暂根变了: 近日窗的合成分钟重合
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!stale())
      return;
    dirty_ = false, win_ = today;
    o = view();
    v->tick = tick_, v->ref = ref_;
    for (size_t k = 0; k < kForeigns; ++k) {
      redo[k] = std::exchange(ticked_[k], false);
      for (size_t l = 0; l < static_cast<size_t>(kLvls); ++l) {
        v->k[k][l] = o && !changed_[k][l] ? o->k[k][l] : k_[k][l].empty() ? nullptr
                                                                           : std::make_shared<const KLine>(k_[k][l]);
        redo[k] = std::exchange(changed_[k][l], false) || redo[k];
      }
    }
    past_ += low_ < wall_abs(today, 0), old_ += low_ < wall_abs(first, 0);
    low_ = UINT32_MAX;
    v->past = past_, v->old = old_;
  }
  v->days.resize(static_cast<size_t>(kWindow));
  for (size_t j = 0; j < static_cast<size_t>(kWindow); ++j) {
    RawDay &r = v->days[j];
    r.date = misc::add_days(first, static_cast<int>(j));
    const RawDay *od = o ? o->day(r.date) : nullptr;
    for (size_t k = 0; k < kForeigns; ++k)
      r.s[k] = od && !redo[k] ? od->s[k] : foreign_compose(*v, k, r.date);
  }
  std::lock_guard<std::mutex> lock(pub_mu_);
  view_ = std::move(v);
}

// ---------------------------------------------------------------------------
// 三条取数线程
// ---------------------------------------------------------------------------
void ForeignService::ticker() {
  TraceThread("ForeignTick");
  sina::Client c(sina::kQuoteHost);
  std::vector<std::string> syms(kForeigns);
  for (size_t k = 0; k < kForeigns; ++k)
    syms[k] = foreign_sym(k);
  while (true) {
    const auto t0 = std::chrono::steady_clock::now();
    const std::optional<std::vector<sina::Tick>> got = c.ticks(syms);
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (stop_)
        return;
      if (got) {
        const misc::Local l = misc::local_now();
        date_ = l.date, sec_ = l.sec, seen_ = std::chrono::steady_clock::now();
        take(*got);
        post();
      }
    }
    wake_.notify_one();
    std::unique_lock<std::mutex> lock(mu_);
    if (rest_.wait_until(lock, t0 + std::chrono::seconds(kTick), [&] { return stop_; }))
      return;
  }
}

std::optional<bool> ForeignService::round(Hosts &h, Lvl l) {
  const size_t L = static_cast<size_t>(l);
  {
    std::lock_guard<std::mutex> lock(mu_);
    part_[L].pending = 0, part_[L].done = 0;
    for (size_t k = 0; k < kForeigns; ++k)
      part_[L].pending += foreign_has(k, l);
    post();
  }
  bool all = true;
  for (size_t k = 0; k < kForeigns; ++k) {
    if (!foreign_has(k, l))
      continue;
    const auto t0 = std::chrono::steady_clock::now();
    const std::optional<std::vector<sina::FutBar>> got = h.bars(k, l);
    const auto t1 = std::chrono::steady_clock::now();
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (stop_)
        return std::nullopt;
      lap_.add(t0, t1);
      all = all && got.has_value();
      FeedPart &pt = part_[L];
      --pt.pending, ++pt.done, miss_[L][k] = !got, pt.lack = static_cast<size_t>(std::ranges::count(miss_[L], true));
      if (pt.pending == 0)
        pt.last = std::time(nullptr);
      if (got)
        take(k, l, *got);
      post();
    }
    wake_.notify_one();
  }
  return all;
}

void ForeignService::barker() {
  TraceThread("ForeignBars");
  Hosts h;
  while (round(h, kL1m)) {
    std::unique_lock<std::mutex> lock(mu_);
    if (rest_.wait_for(lock, std::chrono::seconds(kBarTick), [&] { return stop_; }))
      return;
  }
}

void ForeignService::coarse() {
  TraceThread("ForeignCoarse");
  Hosts h;
  std::array<std::chrono::steady_clock::time_point, kLvls> due{}; // [级] 下一轮的时刻 (日 K 另按换日)
  misc::Ymd day = 0;                                              // 日 K 末次取齐的自然日
  while (true) {
    const auto now = std::chrono::steady_clock::now();
    for (int l = kL5m; l < kLvls; ++l) {
      const Lvl lv = static_cast<Lvl>(l);
      const misc::Ymd today = misc::today_ymd();
      if (lv == kL1d ? day == today : now < due[static_cast<size_t>(l)])
        continue;
      const std::optional<bool> all = round(h, lv);
      if (!all)
        return;
      if (lv == kL1d && *all)
        day = today;
      due[static_cast<size_t>(l)] = now + std::chrono::seconds(*all ? kCoarseTick : kCoarseCheck);
    }
    std::unique_lock<std::mutex> lock(mu_);
    if (rest_.wait_for(lock, std::chrono::seconds(kCoarseCheck), [&] { return stop_; }))
      return;
  }
}

} // namespace GUI::Quote
