#include "gui/quote/services/ForeignService.hpp"

#include "disk/Disk.hpp"
#include "misc/mapped.hpp"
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
#include <type_traits>
#include <utility>

namespace GUI::Quote {

namespace {

// 此刻所在根 (快照只写它; 防停盘时的旧快照 / 时钟偏差改写别的根): 快照时刻与本机此刻差不过一根
constexpr long kTickSlack = 1;

// 盘上件 (一品种一级一文件) = 头 (magic + 基段根数) + 基段 (t 升序不重) + 追加段 (各次并入里变了的根, 依次接在末尾; 同 t 后者盖前者; 写到一半的末根不算)
constexpr uint32_t kMagic = 0x4B465651; // "QVFK"
struct FileRec {
  uint32_t magic, n;
};
static_assert(std::is_trivially_copyable_v<LvlBar>);

disk::Key key_of(size_t k, Lvl l) { return {.level = kLvlName[l], .name = kForeignDefs[k].code}; }

// 一截根 → 追加段
std::string bytes_of(std::span<const LvlBar> bs) { return {reinterpret_cast<const char *>(bs.data()), bs.size_bytes()}; }
// 整份 (只基段)
std::string blob_of(const KLine &q) {
  size_t n = 0;
  for (const std::shared_ptr<const KLine::Block> &b : q.blocks)
    n += b->size();
  const FileRec h{kMagic, static_cast<uint32_t>(n)};
  std::string s(reinterpret_cast<const char *>(&h), sizeof(h));
  s.reserve(sizeof(FileRec) + n * sizeof(LvlBar));
  for (const std::shared_ptr<const KLine::Block> &b : q.blocks)
    s += bytes_of(*b);
  return s;
}
// 读回: 基段 + 追加段并好; appended = 有追加段 (须整份重写); 别的格式 → 空
KLine kline_of(const std::string &blob, bool &appended) {
  appended = false;
  if (blob.size() < sizeof(FileRec))
    return {};
  const FileRec h = misc::load<FileRec>(blob, 0);
  if (h.magic != kMagic)
    return {};
  const size_t n = (blob.size() - sizeof(FileRec)) / sizeof(LvlBar);
  assert(n >= h.n && "外盘 K: 文件短于基段");
  std::vector<LvlBar> all(n);
  std::memcpy(all.data(), blob.data() + sizeof(FileRec), n * sizeof(LvlBar));
  std::span<LvlBar> base = std::span(all).first(h.n), tail = std::span(all).subspan(h.n);
  assert(std::ranges::adjacent_find(base, std::greater_equal<>{}, &LvlBar::t) == base.end() && "外盘 K: 基段须 t 升序不重");
  std::ranges::stable_sort(tail, {}, &LvlBar::t);
  KLine o;
  kline_merge(o, base);
  kline_merge(o, tail);
  appended = blob.size() != sizeof(FileRec) + h.n * sizeof(LvlBar);
  return o;
}

// 新浪的一根 → 一级的根 (分钟 K: t = 标号, 换成北京时间的终点 (族的钟 / 端见 FutDef::ny / start); 日 K: t = 交易日 + 收盘时刻)
LvlBar bar_of(size_t k, Lvl l, const sina::FutBar &b) {
  const ForeignDef &d = kForeignDefs[k];
  const sina::FutDef &f = sina::fut_def(d.api);
  const int m = b.minute + (f.ny ? tz_shift(Tz::NewYork, b.date) : 0) + (f.start ? kLvlMin[l] : 0);
  const double t = l == kL1d ? wall_abs(b.date, d.close + tz_shift(d.tz, b.date)) : wall_abs(b.date, m);
  return {static_cast<uint32_t>(t), b.open, b.high, b.low, b.close};
}

// 状态表的行 = 所名 (品种表首见序): 各所名 + 各品种所在的行
struct Houses {
  std::vector<const char *> name;
  std::array<size_t, kForeigns> row{};
};
const Houses &houses() {
  static const Houses h = [] {
    Houses o;
    for (size_t k = 0; k < kForeigns; ++k) {
      const auto it = std::ranges::find(o.name, std::string_view(kForeignDefs[k].house), [](const char *s) { return std::string_view(s); });
      o.row[k] = static_cast<size_t>(it - o.name.begin());
      if (it == o.name.end())
        o.name.push_back(kForeignDefs[k].house);
    }
    return o;
  }();
  return h;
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
  {
    std::lock_guard<std::mutex> lock(mu_);
    load();
    post();
  }
  publish();
  snap_ = std::thread(&ForeignService::snap, this);
  fills_ = {std::thread(&ForeignService::fill, this, kL1m, kCoarse), std::thread(&ForeignService::fill, this, kCoarse, kLvls)};
  start();
}

ForeignService::~ForeignService() {
  halt();
  snap_.join();
  for (std::thread &t : fills_)
    t.join();
}

FeedStatus ForeignService::state() const {
  const Houses &H = houses();
  FeedStatus o{.date = date_, .sec = sec_, .stall = kStall + kTick, .oldest = seen_, .fill = true, .files = files_, .bytes = bytes_, .saved = saved_};
  o.rows.resize(H.name.size());
  for (size_t r = 0; r < H.name.size(); ++r)
    o.rows[r].name = H.name[r];
  for (size_t k = 0; k < kForeigns; ++k)
    for (int l = 0; l < kLvls; ++l)
      if (foreign_has(k, static_cast<Lvl>(l))) {
        FeedCell &c = o.rows[H.row[k]].cells[static_cast<size_t>(l)];
        ++c.n, c.got += got_[static_cast<size_t>(l)][k], c.lack += miss_[static_cast<size_t>(l)][k];
      }
  return o;
}

// ---------------------------------------------------------------------------
// 并入
// ---------------------------------------------------------------------------
void ForeignService::merge(size_t k, Lvl l, std::span<const LvlBar> got) {
  KLine &q = k_[k][static_cast<size_t>(l)];
  const bool fresh = q.empty();
  const std::vector<LvlBar> c = kline_merge(q, got);
  if (c.empty())
    return;
  changed_[k][static_cast<size_t>(l)] = dirty_ = true;
  low_ = std::min(low_, c.front().t);
  store(k, l, c, fresh);
}

void ForeignService::take(const std::vector<sina::Tick> &ts) {
  const Wall now = wall_now();
  for (const sina::Tick &t : ts) {
    if (t.price <= 0)
      continue;
    const size_t k = foreign_of(t.sym);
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
    o = latest();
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
  put(std::move(v));
}

// ---------------------------------------------------------------------------
// 快照 / K
// ---------------------------------------------------------------------------
void ForeignService::snap() {
  TraceThread("ForeignSnap");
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
    if (nap(t0 + std::chrono::seconds(kTick)))
      return;
  }
}

std::optional<bool> ForeignService::round(Hosts &h, Lvl l) {
  const size_t L = static_cast<size_t>(l);
  {
    std::lock_guard<std::mutex> lock(mu_);
    got_[L].fill(false);
    post();
  }
  bool all = true;
  for (size_t k = 0; k < kForeigns; ++k) {
    if (!foreign_has(k, l))
      continue;
    const std::optional<std::vector<sina::FutBar>> got = h.bars(k, l);
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (stop_)
        return std::nullopt;
      all = all && got.has_value();
      got_[L][k] = true, miss_[L][k] = !got;
      if (got)
        take(k, l, *got);
      post();
    }
    wake_.notify_one();
  }
  return all;
}

void ForeignService::fill(Lvl lo, Lvl hi) {
  TraceThread("ForeignFill");
  Hosts h;
  std::array<std::chrono::steady_clock::time_point, kLvls> due{}; // [级] 下一轮的时刻
  while (true) {
    for (int l = lo; l < hi; ++l) {
      if (std::chrono::steady_clock::now() < due[static_cast<size_t>(l)])
        continue;
      const std::optional<bool> all = round(h, static_cast<Lvl>(l));
      if (!all)
        return;
      const int gap = !*all ? kRetry : kLvlTick[l] ? kLvlTick[l] : 24 * 3600 - misc::local_now().sec; // 每自然日 = 到本机次日 0 点
      due[static_cast<size_t>(l)] = std::chrono::steady_clock::now() + std::chrono::seconds(gap);
    }
    if (nap(*std::min_element(due.begin() + lo, due.begin() + hi)))
      return;
  }
}

// ---------------------------------------------------------------------------
// 落盘
// ---------------------------------------------------------------------------
void ForeignService::load() {
  for (size_t k = 0; k < kForeigns; ++k)
    for (int l = 0; l < kLvls; ++l) {
      const disk::Key key = key_of(k, static_cast<Lvl>(l));
      if (!disk::exists(disk::ForeignK, key))
        continue;
      std::string blob = disk::read(disk::ForeignK, key);
      bool appended = false;
      KLine &q = k_[k][static_cast<size_t>(l)];
      q = kline_of(blob, appended);
      if (q.empty()) // 别的格式: 当作没有 (首次并入整份覆盖)
        continue;
      changed_[k][static_cast<size_t>(l)] = dirty_ = true, low_ = std::min(low_, q.first());
      if (appended) {
        blob = blob_of(q);
        disk::write(disk::ForeignK, key, blob);
      }
      ++files_, bytes_ += blob.size();
    }
}

void ForeignService::store(size_t k, Lvl l, std::span<const LvlBar> changed, bool fresh) {
  const disk::Key key = key_of(k, l);
  const std::string s = fresh ? blob_of(k_[k][static_cast<size_t>(l)]) : bytes_of(changed);
  fresh ? disk::write(disk::ForeignK, key, s) : disk::extend(disk::ForeignK, key, s);
  files_ += fresh, bytes_ += s.size(), saved_ = std::time(nullptr);
}

} // namespace GUI::Quote
