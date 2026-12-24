#include "market/engine/quote/route/ForeignRoute.hpp"

#include "lib/base/file/Mapped.hpp"
#include "lib/base/file/TmpFile.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/disk/Disk.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <iterator>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>

namespace market::quote {

namespace {

// 此刻所在根 (快照只写它; 防停盘时的旧快照 / 时钟偏差改写别的根): 快照时刻与本机此刻差不过一根
constexpr long kTickSlack = 1;

// 本机时刻 t 的墙钟绝对分 (北京)
double wall_of(std::time_t t) {
  const base::Local l = base::local_at(t);
  return wall_abs(l.date, l.sec / 60.0);
}
// 品种 k 在墙钟 (w0, w1) 碰到开市段 (竞价 / 连续; 段尾延 kSlack)
bool open_in(size_t k, double w0, double w1) {
  bool on = false;
  session_each(kForeignDefs[k].venue.session, w0 - ForeignRoute::kSlack, w1, true, [&](const SessionSeg &g, double, double, int) {
    on = on || g.kind == SessionKind::Call || g.kind == SessionKind::Trade;
  });
  return on;
}
// 断链以 1 分钟 K 为准
static_assert([] {
  for (size_t k = 0; k < kForeigns; ++k)
    if (!foreign_has(k, kL1m))
      return false;
  return true;
}(),
              "外盘: 各品种须有 1 分钟 K");

// (k, l) 末次取到 seen (0 = 从未) / 断链待补 gap (0 = 无) 之后, 此刻 now 该再取: 1 分钟 K = 满 kMinTick ∧ (seen − 定稿延迟, now) 开过市;
//   粗分钟 K = 有断链待补; 日 K = (seen, now] 里过了一个有交易 (其前一日内开过市) 的收盘 + kSlack
bool due(size_t k, Lvl l, std::time_t seen, uint32_t gap, std::time_t now) {
  if (!seen || gap)
    return true;
  const double w0 = wall_of(seen), w1 = wall_of(now);
  if (l == kL1m)
    return now - seen >= ForeignRoute::kMinTick && open_in(k, w0 - kSettle / 60.0, w1);
  if (l != kL1d)
    return false;
  if (w1 - w0 > 7 * kMinutes)
    return true;
  const ForeignDef &d = kForeignDefs[k];
  const long n0 = static_cast<long>(std::floor(w0 / kMinutes)), n1 = static_cast<long>(std::floor(w1 / kMinutes));
  for (long n = n0 - 3; n <= n1; ++n) { // 交易日 n 的收盘落在其后至多 3 日内 (收盘时刻可过 24 时 + 钟差)
    const base::Ymd D = base::from_days(std::chrono::sys_days(std::chrono::days(n)));
    const double c = wall_abs(D, d.venue.close + tz_shift(d.venue.tz, D)) + ForeignRoute::kSlack;
    if (c > w0 && c <= w1 && open_in(k, c - ForeignRoute::kSlack - kMinutes, c - ForeignRoute::kSlack))
      return true;
  }
  return false;
}

// (k, l) 这次要取的根数 (只按条数取的族用; 见 Client::fut_bars): 自末根 (1 分钟 K) / 断链待补起点 (粗分钟 K) 盖到此刻 now + 2 (取的途中跨分钟);
//   该级尚无根 / 无起点 → 取满
int want(const KLine &q, Lvl l, uint32_t gap, std::time_t now) {
  const uint32_t from = q.empty() ? 0 : l == kL1m ? q.last()
                                                  : gap;
  if (!from)
    return data::api::sina::kFutBars;
  return static_cast<int>(std::clamp<double>(std::ceil((wall_of(now) - from) / kLevelMin[l]) + 2, 2, data::api::sina::kFutBars));
}

// 根 / 暂根自 t 起变了: 近日窗合成分钟受波及的首日 = t 前一个日 K 跨度之前末个 1 分钟根 (q) 所在日 (见头文件); 无此根 → 0 (全窗)
base::Ymd touched_from(const KLine &q, uint32_t t) {
  const uint32_t x = t - kMinutes;
  const auto b = std::ranges::upper_bound(q.blocks, x, {}, [](const std::shared_ptr<const KLine::Block> &k) { return k->front().t; });
  if (b == q.blocks.begin())
    return 0;
  const KLine::Block &k = **std::prev(b);
  const uint32_t at = std::prev(std::ranges::upper_bound(k, x, {}, &LevelBar::t))->t; // 块首不晚于 x ⇒ 有
  return base::from_days(std::chrono::sys_days(std::chrono::days(static_cast<int>((at - 1) / kMinutes))));
}

// 同分钟只换末锚的值, 且前槽也是锚点: 没有插值区间、粗根取舍或收盘钉价要重算。
std::shared_ptr<const Strip> retick(const ForeignView &v, const ForeignView &old, size_t k, uint32_t cap) {
  const auto &s = old.days.back()->s[k];
  const auto &d = v.k[k][kL1d];
  if (v.asof != old.asof || v.tick[k].t != cap || old.tick[k].t != cap || v.k[k] != old.k[k] ||
      !s || s->end < 2 || !s->exact[static_cast<size_t>(s->end - 2)] || (foreign_fin(k) && d && d->find(cap)))
    return {};
  const size_t i = static_cast<size_t>(s->end - 1);
  assert(s->end == v.asof.i + 1 && s->exact[i]);
  const LevelBar b = foreign_conv(k, v.tick[k]);
  const RawBar bar{b.open, std::max(b.high, b.close), std::min(b.low, b.close), b.close};
  if (bar == s->bar[i])
    return s;
  auto next = std::make_shared<Strip>(*s);
  next->bar[i] = bar;
  return next;
}

// seen.bin = base::Grid<SeenHead, SeenRec, 无格>: 一行一品种 (码 + 各级末次取到 [time_t; 0 = 从未] + 各级断链待补起点 [墙钟绝对分; 0 = 无]);
//   一格 8 字节对齐, 原位原子写
constexpr uint32_t kSeenMagic = 0x47465651; // "QVFG"
struct SeenHead {
  uint32_t magic, n;
};
struct SeenRec {
  char code[16]; // 品种码 (ForeignDef::code, 0 结尾)
  int64_t at[kLvls];
  int64_t gap[kLvls];
};
static_assert(sizeof(SeenHead) % alignof(int64_t) == 0 && sizeof(SeenRec) % alignof(int64_t) == 0, "seen.bin: 格须 8 字节对齐");
using SeenGrid = base::Grid<SeenHead, SeenRec, char>;
constexpr SeenGrid kSeen{kForeigns, 0};

// 盘上件 (一品种一级一文件) = 头 (magic + 基段根数) + 基段 (t 升序不重) + 追加段 (各次并入里变了的根, 依次接在末尾; 同 t 后者盖前者; 写到一半的末根不算)
constexpr uint32_t kMagic = 0x4B465651; // "QVFK"
struct FileRec {
  uint32_t magic, n;
};
static_assert(std::is_trivially_copyable_v<LevelBar>);
static_assert(sizeof(LevelBar) == 20, "外盘 K 盘上一根定宽: 改根布局须换 kMagic (旧件读不回即删, disk::ForeignK = Cache)");

disk::Key key_of(size_t k, Lvl l) { return {.level = kLevelName[l], .name = kForeignDefs[k].code}; }

// 一截根 → 追加段
std::string_view bytes_of(std::span<const LevelBar> bs) { return {reinterpret_cast<const char *>(bs.data()), bs.size_bytes()}; }
// 整份按块顺写, 与读回同一布局。
size_t write_base(const disk::Key &key, const KLine &q) {
  size_t n = 0;
  for (const auto &b : q.blocks)
    n += b->size();
  assert(n <= UINT32_MAX);
  base::TmpFile out(disk::path(disk::ForeignK, key));
  out.put(FileRec{kMagic, static_cast<uint32_t>(n)});
  for (const auto &b : q.blocks)
    out.put(b->data(), b->size() * sizeof(LevelBar));
  out.done();
  return sizeof(FileRec) + n * sizeof(LevelBar);
}
// 读回: 基段 + 追加段并好 (只在内存); compact = 须整份重写: 追加段长过 max(基段 / 8, 一块) / 末根写到一半 (再追加会错位); 别的格式 / 短于基段 → 抛 (读不回)
KLine kline_of(const std::string &blob, bool &compact) {
  compact = false;
  disk::need(blob.size() >= sizeof(FileRec), "外盘 K: 短于头");
  const FileRec h = base::load<FileRec>(blob, 0);
  const size_t body = blob.size() - sizeof(FileRec), n = body / sizeof(LevelBar);
  disk::need(h.magic == kMagic, "外盘 K: 别的格式 (magic 不符)");
  disk::need(n >= h.n, "外盘 K: 短于基段");
  const char *data = blob.data() + sizeof(FileRec);
  KLine o;
  o.blocks.reserve((h.n + KLine::kBlock - 1) / KLine::kBlock);
  for (size_t i = 0; i < h.n; i += KLine::kBlock) {
    auto b = std::make_shared<KLine::Block>(std::min(KLine::kBlock, h.n - i));
    std::memcpy(b->data(), data + i * sizeof(LevelBar), b->size() * sizeof(LevelBar));
    assert((o.empty() || o.last() < b->front().t) && std::ranges::adjacent_find(*b, std::greater_equal<>{}, &LevelBar::t) == b->end());
    o.blocks.push_back(std::move(b));
  }
  std::vector<LevelBar> tail(n - h.n);
  if (!tail.empty())
    std::memcpy(tail.data(), data + h.n * sizeof(LevelBar), tail.size() * sizeof(LevelBar));
  std::ranges::stable_sort(tail, {}, &LevelBar::t);
  kline_merge(o, tail);
  compact = body % sizeof(LevelBar) != 0 || tail.size() > std::max<size_t>(h.n / 8, KLine::kBlock);
  return o;
}

// 新浪的一根 → 一级的根 (分钟 K: t = 标号, 换成北京时间的终点 (族的钟 / 端见 FutDef::ny / start); 日 K: t = 交易日 + 收盘时刻)
LevelBar bar_of(size_t k, Lvl l, const data::api::sina::FutBar &b) {
  const ForeignDef &d = kForeignDefs[k];
  const data::api::sina::FutDef &f = data::api::sina::fut_def(d.venue.api);
  const int m = b.minute + (f.ny ? tz_shift(Tz::NewYork, b.date) : 0) + (f.start ? kLevelMin[l] : 0);
  const double t = l == kL1d ? wall_abs(b.date, d.venue.close + tz_shift(d.venue.tz, b.date)) : wall_abs(b.date, m);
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
      const auto it = std::ranges::find(o.name, std::string_view(kForeignDefs[k].venue.house), [](const char *s) { return std::string_view(s); });
      o.row[k] = static_cast<size_t>(it - o.name.begin());
      if (it == o.name.end())
        o.name.push_back(kForeignDefs[k].venue.house);
    }
    return o;
  }();
  return h;
}

} // namespace

// 各族的 host 各一条连接, 用到才建 (一线程一份)
struct ForeignRoute::Hosts {
  std::map<std::string_view, data::api::sina::Client> by;
  data::api::sina::Client &at(const char *host) { return by.try_emplace(host, host).first->second; }
  // 品种 k 级 l (须 foreign_has) 的 K: 分钟 K 走族的 bars host (最近 n 根, 见 Client::fut_bars), 日 K 走 daily host; 没取到 → nullopt
  std::optional<std::vector<data::api::sina::FutBar>> bars(size_t k, Lvl l, int n) {
    const ForeignDef &d = kForeignDefs[k];
    const data::api::sina::FutDef &f = data::api::sina::fut_def(d.venue.api);
    return l == kL1d ? at(f.daily).fut_daily(d.venue.api, d.code) : at(f.bars).fut_bars(d.venue.api, d.code, kLevelMin[l], n);
  }
};

ForeignRoute::ForeignRoute() : own_(disk::path(disk::ForeignSeen).parent_path()) {
  {
    std::lock_guard<std::mutex> lock(mu_);
    load();
  }
  publish();
  start(1);
  snap_ = std::thread(&ForeignRoute::snap, this);
  fillers_.reserve(kFillers);
  for (int k = 0; k < kFillers; ++k)
    fillers_.emplace_back(&ForeignRoute::fill, this);
}

ForeignRoute::~ForeignRoute() {
  halt();
  snap_.join();
  for (std::thread &t : fillers_)
    t.join();
}

void ForeignRoute::state(RouteStatus &s) const {
  const Houses &H = houses();
  s.date = date_, s.sec = sec_;
  s.rows.resize(H.name.size());
  for (size_t r = 0; r < H.name.size(); ++r)
    s.rows[r].name = H.name[r];
  for (size_t k = 0; k < kForeigns; ++k)
    for (int l = 0; l < kLvls; ++l)
      if (foreign_has(k, static_cast<Lvl>(l))) {
        RouteCell &c = s.rows[H.row[k]].cells[static_cast<size_t>(l)];
        c.has = true;
        ++c.n, c.got += !due_[static_cast<size_t>(l)][k], c.lack += gap_[k][static_cast<size_t>(l)] != 0, c.fail += miss_[static_cast<size_t>(l)][k];
      }
}

// ============================================================================
// 并入
// ============================================================================
void ForeignRoute::touch(size_t k, Lvl l, std::span<const LevelBar> got) {
  KLine &q = k_[k][static_cast<size_t>(l)];
  const bool fresh = q.empty();
  const std::vector<LevelBar> c = kline_merge(q, got);
  if (c.empty())
    return;
  changed_[k][static_cast<size_t>(l)] = true;
  low_ = std::min(low_, c.front().t);
  mark(k, c.front().t);
  store(k, l, c, fresh);
}

void ForeignRoute::take(const std::vector<data::api::sina::Tick> &ts) {
  const base::Local l = base::local_now();
  date_ = l.date, sec_ = l.sec;
  const Wall now{l.date, l.sec / 60};
  for (const data::api::sina::Tick &t : ts) {
    if (t.price <= 0)
      continue;
    const size_t k = foreign_of(t.sym);
    assert(k < kForeigns && "外盘快照: 回包里有品种表外的码");
    if (t.last_close > 0 && t.last_close != ref_[k])
      ref_[k] = t.last_close, dirty_ = true;
    const double wa = wall_abs(t.date, t.sec / 60.0 + (data::api::sina::fut_def(kForeignDefs[k].venue.api).tick_ny ? tz_shift(Tz::NewYork, t.date) : 0)); // 快照时刻 → 北京墙钟
    const long wd = static_cast<long>(std::floor(wa / kMinutes));
    const Wall w{base::from_days(std::chrono::sys_days(std::chrono::days(wd))), static_cast<int>(wa - static_cast<double>(wd) * kMinutes)};
    if (std::abs(wall_minutes(w, now)) > kTickSlack)
      continue;
    const uint32_t at = static_cast<uint32_t>(wall_abs(w.date, w.i + 1)); // 此刻所在分钟的标号
    const float p = t.price;
    LevelBar &x = tick_[k];
    const LevelBar was = x;
    if (x.t != at) { // 新的一分钟: 自同刻的 1 分钟根起 (无 → 现价)
      const LevelBar *b = k_[k][kL1m].find(at);
      x = b ? *b : LevelBar{at, p, p, p, p};
    }
    x.high = std::max(x.high, p), x.low = std::min(x.low, p), x.close = p;
    if (!bit_eq(was, x))
      mark(k, was.t ? std::min(was.t, x.t) : x.t);
  }
}

void ForeignRoute::take(size_t k, Lvl l, const std::vector<data::api::sina::FutBar> &bars) {
  std::vector<LevelBar> got;
  got.reserve(bars.size());
  for (const data::api::sina::FutBar &b : bars)
    if (b.close > 0)
      got.push_back(bar_of(k, l, b));
  if (!std::ranges::is_sorted(got, {}, &LevelBar::t))
    std::ranges::stable_sort(got, {}, &LevelBar::t);
  if (l == kL1m && std::ranges::binary_search(got, tick_[k].t, {}, &LevelBar::t)) // 1 分钟 K 取到暂根那刻: 撤暂根
    mark(k, std::exchange(tick_[k], {}).t);
  // 断链待补起点: 1 分钟 K = 回包首根晚于原末根时的原末根; 粗级 = 带着的. 首根晚于它 = 没补上, 交给粗一级 (先于落根: 崩在其间照样交出)
  const KLine &q = k_[k][static_cast<size_t>(l)];
  const uint32_t g = l != kL1m ? gap_[k][static_cast<size_t>(l)] : !q.empty() && !got.empty() && got.front().t > q.last() ? q.last()
                                                                                                                          : 0;
  if (g && (got.empty() || got.front().t > g))
    relay(k, l, g);
  touch(k, l, got);
}

void ForeignRoute::relay(size_t k, Lvl l, uint32_t g) {
  for (int c = l + 1; c < kL1d; ++c)
    if (foreign_has(k, static_cast<Lvl>(c))) {
      uint32_t &x = gap_[k][static_cast<size_t>(c)];
      x = x ? std::min(x, g) : g;
      std::atomic_ref<int64_t>(kSeen.row(map_.data(), k).gap[c]).store(x, std::memory_order_release);
      return;
    }
}

// ============================================================================
// 交接 / 发布
// ============================================================================
void ForeignRoute::bind(const ForeignHandoff &h) {
  edit([&] {
    if (hand_ && *hand_ == h)
      return;
    hand_ = std::make_shared<const ForeignHandoff>(h);
    dirty_ = rush_ = true;
  });
}

void ForeignRoute::publish() {
  auto v = std::make_shared<ForeignView>();
  const auto &was = previous();
  const ForeignView *o = was ? was->raw.get() : nullptr;
  const Wall now = wall_now();
  v->asof = now;
  const base::Ymd today = now.date, first = base::add_days(today, 1 - kWindow);
  const double to = wall_abs(today, now.i + 1);
  std::shared_ptr<const ForeignHandoff> h;
  std::array<uint32_t, kForeigns> since;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!stale(now))
      return;
    dirty_ = false;
    asof_ = now;
    h = hand_;
    v->tick = tick_, v->ref = ref_;
    since = std::exchange(since_, {});
    for (size_t k = 0; k < kForeigns; ++k)
      for (size_t l = 0; l < static_cast<size_t>(kLvls); ++l) {
        const bool c = std::exchange(changed_[k][l], false);
        v->k[k][l] = o && !c ? o->k[k][l] : k_[k][l].empty() ? nullptr
                                                             : std::make_shared<const KLine>(k_[k][l]);
      }
    v->old = (o ? o->old : 0) + (low_ <= wall_abs(first, 0));
    if (o)
      v->past = o->past;
    low_ = UINT32_MAX;
  }
  // 只查发布副本。在途根随墙钟移动, 撤掉暂根也要从上次实际落下的位置算起。
  const uint32_t cap = static_cast<uint32_t>(to);
  const uint32_t prev = o ? static_cast<uint32_t>(wall_abs(o->asof.date, o->asof.i + 1)) : cap;
  const uint32_t edge = std::min(prev, cap);
  std::array<base::Ymd, kForeigns> from; // INT32_MAX = 不重合, 0 = 全窗
  std::array<std::shared_ptr<const Strip>, kForeigns> last;
  from.fill(INT32_MAX);
  for (size_t k = 0; k < kForeigns; ++k) {
    if (!o)
      break;
    const auto &levels = v->k[k];
    if (!since[k]) {
      if (prev == cap)
        continue;
      const bool pending = v->tick[k].t > edge || std::ranges::any_of(levels, [edge](const auto &q) { return q && q->last() > edge; });
      if (!pending)
        continue;
    } else if (prev == cap && (last[k] = retick(*v, *o, k, cap))) {
      from[k] = today;
      continue;
    }
    const uint32_t start = since[k] ? std::min(since[k], edge) : edge;
    from[k] = levels[kL1m] ? touched_from(*levels[kL1m], start) : 0;
  }
  std::array<bool, kForeigns> changed{}, past{};
  v->days.resize(static_cast<size_t>(kWindow));
  for (size_t j = 0; j < static_cast<size_t>(kWindow); ++j) {
    const base::Ymd date = base::add_days(first, static_cast<int>(j));
    const auto od = o ? o->day(date) : nullptr;
    std::shared_ptr<RawDay> next;
    for (size_t k = 0; k < kForeigns; ++k) {
      if (od && date < from[k])
        continue;
      auto s = last[k] ? last[k] : foreign_compose(*v, k, date);
      if (od && (od->s[k] == s || (!last[k] && od->s[k] && s && *od->s[k] == *s)))
        continue;
      if (!next) {
        next = od ? std::make_shared<RawDay>(*od) : std::make_shared<RawDay>();
        next->date = date;
      }
      next->s[k] = std::move(s);
      changed[k] = true;
      past[k] |= date < today;
    }
    v->days[j] = next ? std::move(next) : od;
  }
  // 当日 [品种]: 交接的末日之后已开窗的那日 (未交接 = 此刻已过完的末日之后) 合到此刻所在分钟的标号; 同值沿用上一份
  v->done = o && o->asof == now ? o->done : foreign_done(now);
  const auto &done = h ? h->done : v->done;
  const bool same = o && o->asof.date == today && published_ == h;
  auto days = std::make_shared<Days>(kForeigns);
  Day y;
  for (size_t k = 0; k < kForeigns; ++k) {
    const auto &old = row_at(was ? was->days : nullptr, k);
    // 日 K 终值可能晚于收盘到达. 只比较已经归入历史的分钟, 不让夜盘暂根触发全史合成.
    if (!past[k] && changed[k] && !last[k] && o && o->asof.date == today) {
      const int end = static_cast<int>(axis_close(kForeignDefs[k].venue.axis, v->done[k]) - wall_abs(today, 0));
      const auto &a = o->days.back()->s[k], &b = v->days.back()->s[k];
      assert(end <= kMinutes);
      for (int i = 0; i < end && !past[k]; ++i) {
        const size_t j = static_cast<size_t>(i);
        const bool x = a && a->has(i), z = b && b->has(i);
        past[k] = x != z || (x && (a->bar[j] != b->bar[j] || a->exact[j] != b->exact[j]));
      }
    }
    v->past[k] += past[k];
    if (same && !changed[k] && o->ref[k] == v->ref[k] && (o->asof == now || (h && old && o->asof < now))) {
      (*days)[k] = old;
      continue;
    }
    foreign_today(k, done[k], h ? h->close[k] : 0.f, *v, to, y);
    if (y.candle.date)
      (*days)[k] = keep_day(old, y);
  }
  published_ = std::move(h);
  auto out = std::make_shared<ForeignLive>();
  out->days = retain(was ? was->days : nullptr, std::move(days));
  out->raw = std::move(v);
  put(std::move(out));
}

// ============================================================================
// 快照 / K
// ============================================================================
void ForeignRoute::snap() {
  TRACE_THREAD("ForeignSnap");
  data::api::sina::Client c(data::api::sina::kQuoteHost, ip_pool().relay());
  snapping(
      0,
      [&]() -> std::optional<std::vector<data::api::sina::Tick>> {
        const double now = wall_live();
        std::vector<std::string> syms; // 此刻在市的 + 尚无昨收的
        {
          std::lock_guard<std::mutex> lock(mu_);
          for (size_t k = 0; k < kForeigns; ++k)
            if (ref_[k] == 0 || open_in(k, now, now))
              syms.push_back(foreign_sym(k));
        }
        if (syms.empty())
          return std::vector<data::api::sina::Tick>{};
        return c.ticks(syms);
      },
      [&](const std::vector<data::api::sina::Tick> &ts) { take(ts); });
}

void ForeignRoute::scan(std::time_t now) {
  for (int l = 0; l < kLvls; ++l)
    for (size_t k = 0; k < kForeigns; ++k) {
      const Lvl L = static_cast<Lvl>(l);
      const size_t j = static_cast<size_t>(l);
      if (due_[j][k] || !foreign_has(k, L) || now < retry_[k][j] || !due(k, L, fetched_[k][j], gap_[k][j], now))
        continue;
      due_[j][k] = true;
      todo_.insert(std::ranges::upper_bound(todo_, L, {}, &std::pair<size_t, Lvl>::second), {k, L});
    }
  if (!todo_.empty())
    cv_.notify_all();
}

void ForeignRoute::fill() {
  TRACE_THREAD("ForeignFill");
  Hosts h;
  while (true) {
    size_t k = 0;
    Lvl l = kL1m;
    int n = 0;
    {
      std::unique_lock<std::mutex> lock(mu_);
      // 可取 = 队首是细级, 或粗级在取未满一半 (队按级排: 队首是粗级 ⇒ 全是粗级)
      const auto ready = [&] { return !todo_.empty() && (todo_.front().second < kCoarse || coarse_ < kFillers / 2); };
      if (!wait_fill(lock, timing::kForeignPoll, [&] { scan(std::time(nullptr)); }, ready))
        return;
      std::tie(k, l) = todo_.front();
      todo_.pop_front();
      coarse_ += l >= kCoarse;
      n = want(k_[k][static_cast<size_t>(l)], l, gap_[k][static_cast<size_t>(l)], std::time(nullptr));
    }
    const size_t j = static_cast<size_t>(l);
    const std::time_t t = std::time(nullptr);
    const std::optional<std::vector<data::api::sina::FutBar>> got = h.bars(k, l, n);
    if (!edit([&] {
          due_[j][k] = false, miss_[j][k] = !got;
          if (l >= kCoarse)
            --coarse_, cv_.notify_all();
          if (!got) {
            retry_[k][j] = t + timing::kForeignRetry;
            return;
          }
          take(k, l, *got);
          stamp(k, l, t);
        }))
      return;
  }
}

void ForeignRoute::stamp(size_t k, Lvl l, std::time_t t) {
  const size_t j = static_cast<size_t>(l);
  fetched_[k][j] = t, gap_[k][j] = 0;
  SeenRec &r = kSeen.row(map_.data(), k);
  std::atomic_ref<int64_t>(r.at[j]).store(t, std::memory_order_release);
  std::atomic_ref<int64_t>(r.gap[j]).store(0, std::memory_order_release);
}

// ============================================================================
// 落盘
// ============================================================================
void ForeignRoute::load() {
  for (size_t k = 0; k < kForeigns; ++k)
    for (int l = 0; l < kLvls; ++l) {
      const disk::Key key = key_of(k, static_cast<Lvl>(l));
      size_t bytes = 0;
      bool compact = false;
      KLine &q = k_[k][static_cast<size_t>(l)];
      if (!disk::load(disk::ForeignK, key, [&](const std::string &text) { // 坏 → 已删 (接口还给得出的近段下轮重拉)
            q = kline_of(text, compact);
            bytes = text.size();
            return true;
          }) ||
          q.empty())
        continue;
      changed_[k][static_cast<size_t>(l)] = dirty_ = true, low_ = std::min(low_, q.first());
      if (compact)
        bytes = write_base(key, q);
      ++disk_.files, disk_.bytes += bytes;
    }
  // 末次取到 / 断链待补: seen.bin 按码认 (盘上无根的级当作从未); 逐行同本次品种表 = 同布局: 就地续用
  const std::filesystem::path p = disk::path(disk::ForeignSeen);
  if (disk::exists(disk::ForeignSeen)) {
    base::Mapped m(p);
    const std::string_view blob(reinterpret_cast<const char *>(m.data()), m.size());
    if (!(blob.size() >= sizeof(SeenHead) && base::load<SeenHead>(blob, 0).magic == kSeenMagic &&
          blob.size() == SeenGrid{base::load<SeenHead>(blob, 0).n, 0}.bytes())) { // 别的格式 / 长度与品种数不符: 坏件 (删, 下面按本次品种表重写)
      disk::bad(disk::ForeignSeen, {}, "格式不认识 / 长度与品种数不符");
    } else {
      const SeenGrid g{base::load<SeenHead>(blob, 0).n, 0};
      bool same = g.n == kForeigns;
      for (size_t i = 0; i < g.n; ++i) {
        const SeenRec r = base::load<SeenRec>(blob, g.row_at(i));
        const std::string_view code(r.code, strnlen(r.code, sizeof(r.code)));
        same = same && code == kForeignDefs[i].code;
        for (size_t k = 0; k < kForeigns; ++k)
          if (code == kForeignDefs[k].code)
            for (size_t j = 0; j < static_cast<size_t>(kLvls); ++j)
              if (!k_[k][j].empty())
                fetched_[k][j] = r.at[j], gap_[k][j] = static_cast<uint32_t>(r.gap[j]);
      }
      if (same)
        map_ = std::move(m);
    }
  }
  if (!map_) { // 按本次品种表重写并映射 (base::Mapped: 写满再换上正式名)
    map_ = base::Mapped(p, kSeen.bytes());
    SeenGrid::head(map_.data()) = {kSeenMagic, static_cast<uint32_t>(kForeigns)};
    for (size_t k = 0; k < kForeigns; ++k) {
      SeenRec &r = kSeen.row(map_.data(), k);
      const std::string_view code = kForeignDefs[k].code;
      assert(code.size() < sizeof(r.code) && "外盘 seen: 品种码过长");
      std::ranges::copy(code, r.code);
      std::ranges::copy(fetched_[k], r.at);
      std::ranges::copy(gap_[k], r.gap);
    }
    map_.commit();
  }
  ++disk_.files, disk_.bytes += map_.size();
}

void ForeignRoute::store(size_t k, Lvl l, std::span<const LevelBar> changed, bool fresh) {
  const disk::Key key = key_of(k, l);
  if (fresh) {
    disk_.bytes += write_base(key, k_[k][static_cast<size_t>(l)]);
    ++disk_.files;
  } else {
    disk::extend(disk::ForeignK, key, bytes_of(changed));
    disk_.bytes += changed.size_bytes();
  }
  disk_.saved = std::time(nullptr);
}

} // namespace market::quote
