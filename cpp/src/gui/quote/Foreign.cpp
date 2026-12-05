#include "gui/quote/Foreign.hpp"

#include "disk/Disk.hpp"
#include "misc/mapped.hpp"

#include <algorithm>
#include <cassert>
#include <cfloat>
#include <climits>
#include <cmath>
#include <cstring>
#include <ctime>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <map>
#include <set>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace GUI::Quote {

namespace {

// 盘上件 (一品种一级一文件) = 头 + LvlBar × n
constexpr uint32_t kMagic = 0x4B465651; // "QVFK"
struct FileRec {
  uint32_t magic, n;
};
static_assert(std::is_trivially_copyable_v<LvlBar>);

// 品种 k 在墙钟 w 之前 (不含) 的末根收: 窗内往前找 (至多 kStaleDays 日); 无 → 0
float back_price(const ForeignView &v, size_t k, Wall w) {
  for (auto it = v.days.rbegin(); it != v.days.rend(); ++it) {
    if (it->date > w.date)
      continue;
    if (wall_minutes({it->date, 0}, w) > static_cast<long>(kStaleDays) * kMinutes)
      break;
    if (const Strip *s = it->s[k].get())
      for (int i = (it->date == w.date ? w.i : kMinutes) - 1; i >= 0; --i)
        if (s->has[static_cast<size_t>(i)])
          return s->bar[static_cast<size_t>(i)].close;
  }
  return 0.f;
}

// 墙钟绝对分 (非负) → 所在槽
Wall wall_of(double w) {
  const long m = static_cast<long>(w);
  return {misc::from_days(std::chrono::sys_days(std::chrono::days(m / kMinutes))), static_cast<int>(m % kMinutes)};
}

} // namespace

std::string foreign_sym(size_t k) {
  assert(k < kForeigns);
  return std::string(sina::fut_def(kForeignDefs[k].api).prefix) + kForeignDefs[k].code;
}

size_t foreign_of(std::string_view sym) {
  static const std::vector<std::pair<std::string, size_t>> by = [] { // 新浪码升序
    std::vector<std::pair<std::string, size_t>> v;
    for (size_t k = 0; k < kForeigns; ++k)
      v.emplace_back(foreign_sym(k), k);
    std::ranges::sort(v);
    assert(std::ranges::adjacent_find(v, {}, &std::pair<std::string, size_t>::first) == v.end() && "外盘品种表: 新浪码重复");
    return v;
  }();
  const size_t i = find_key(by, sym, [](const std::pair<std::string, size_t> &x) { return std::string_view(x.first); });
  return i < by.size() ? by[i].second : kForeigns;
}

// ---------------------------------------------------------------------------
// 墙钟
// ---------------------------------------------------------------------------
Wall wall_at(std::time_t t) {
  const misc::Local l = misc::local_at(t);
  return {l.date, l.sec / 60};
}

Wall wall_now() { return wall_at(std::time(nullptr)); }

double wall_live() {
  const misc::Local l = misc::local_now();
  return wall_abs(l.date, l.sec / 60.0);
}

Wall wall_next(Wall w) { return w.i + 1 < kMinutes ? Wall{w.date, w.i + 1} : Wall{misc::add_days(w.date, 1), 0}; }

long wall_minutes(Wall a, Wall b) { return (misc::to_days(b.date) - misc::to_days(a.date)).count() * kMinutes + (b.i - a.i); }

const RawDay *ForeignView::day(misc::Ymd d) const {
  const size_t i = find_key(days, d, &RawDay::date);
  return i < days.size() ? &days[i] : nullptr;
}

const Strip *ForeignView::strip(size_t k, misc::Ymd d) const {
  const RawDay *r = day(d);
  return r ? r->s[k].get() : nullptr;
}

// ---------------------------------------------------------------------------
// 各级 K
// ---------------------------------------------------------------------------
namespace {

// 块 k 里与 b 同 t 的根同值
bool same(const KLine::Block &k, const LvlBar &b) {
  const auto it = std::ranges::lower_bound(k, b.t, {}, &LvlBar::t);
  return it != k.end() && std::memcmp(&*it, &b, sizeof(b)) == 0;
}
// b 并入块 k (同 t 盖旧的)
void put(KLine::Block &k, const LvlBar &b) {
  const auto it = std::ranges::lower_bound(k, b.t, {}, &LvlBar::t);
  if (it != k.end() && it->t == b.t)
    *it = b;
  else
    k.insert(it, b);
}
// t 升序的一段根 → 块 (每块至多 kBlock 根), 依次插在 at 处
void chunk(std::span<const LvlBar> k, std::vector<std::shared_ptr<const KLine::Block>> &bs, size_t at) {
  std::vector<std::shared_ptr<const KLine::Block>> nb;
  for (size_t i = 0; i < k.size(); i += KLine::kBlock)
    nb.push_back(std::make_shared<const KLine::Block>(k.begin() + static_cast<ptrdiff_t>(i), k.begin() + static_cast<ptrdiff_t>(std::min(i + KLine::kBlock, k.size()))));
  bs.insert(bs.begin() + static_cast<ptrdiff_t>(at), nb.begin(), nb.end());
}

} // namespace

const LvlBar *KLine::find(uint32_t t) const {
  const LvlBar *o = nullptr;
  each(t, t, [&](const LvlBar &b) { o = &b; });
  return o;
}

std::vector<LvlBar> kline_merge(KLine &into, std::span<const LvlBar> got) {
  assert(std::ranges::is_sorted(got, std::less<>{}, &LvlBar::t) && "外盘 K: 并入的根须 t 升序");
  std::vector<LvlBar> changed;
  std::vector<std::shared_ptr<const KLine::Block>> &bs = into.blocks;
  for (size_t i = 0; i < got.size();) {
    // 落进的块 j = 首个末根不早于 got[i] 的块 (都早于 = 末块, 追加); 本段 [i, e) = got 里同落块 j 的根
    size_t j = static_cast<size_t>(std::ranges::lower_bound(bs, got[i].t, {}, [](const std::shared_ptr<const KLine::Block> &x) { return x->back().t; }) - bs.begin());
    if (j == bs.size() && j > 0)
      --j;
    const bool tail = j + 1 >= bs.size();
    size_t e = i;
    while (e < got.size() && (tail || got[e].t <= bs[j]->back().t))
      ++e;
    const std::span<const LvlBar> seg = got.subspan(i, e - i);
    i = e;
    if (j < bs.size() && std::ranges::all_of(seg, [&](const LvlBar &b) { return same(*bs[j], b); }))
      continue;
    KLine::Block k = j < bs.size() ? *bs[j] : KLine::Block{};
    for (const LvlBar &b : seg)
      if (!same(k, b))
        put(k, b), changed.push_back(b);
    if (j < bs.size())
      bs.erase(bs.begin() + static_cast<ptrdiff_t>(j));
    chunk(k, bs, j);
  }
  return changed;
}

std::string kline_blob(const KLine &k) {
  size_t n = 0;
  for (const std::shared_ptr<const KLine::Block> &b : k.blocks)
    n += b->size();
  const FileRec h{kMagic, static_cast<uint32_t>(n)};
  std::string s(reinterpret_cast<const char *>(&h), sizeof(h));
  s.reserve(sizeof(h) + n * sizeof(LvlBar));
  for (const std::shared_ptr<const KLine::Block> &b : k.blocks)
    s += kline_tail(*b);
  return s;
}

std::string kline_tail(std::span<const LvlBar> changed) { return {reinterpret_cast<const char *>(changed.data()), changed.size_bytes()}; }

KLine kline_read(const std::string &blob, bool &appended) {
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
  KLine::Block k(all.begin(), all.begin() + h.n);
  assert(std::ranges::adjacent_find(k, std::greater_equal<>{}, &LvlBar::t) == k.end() && "外盘 K: 基段须 t 升序不重");
  for (size_t i = h.n; i < n; ++i)
    put(k, all[i]);
  appended = blob.size() != sizeof(FileRec) + h.n * sizeof(LvlBar);
  KLine o;
  chunk(k, o.blocks, 0);
  return o;
}

// ---------------------------------------------------------------------------
// 合成分钟
// ---------------------------------------------------------------------------
std::shared_ptr<const Strip> foreign_compose(const ForeignView &v, size_t k, misc::Ymd d) {
  const Wall now = wall_now();
  const uint32_t base = static_cast<uint32_t>(wall_abs(d, 0));
  const uint32_t cap = static_cast<uint32_t>(wall_abs(now.date, now.i + 1)); // 此刻所在分钟的标号: 之后无值, 在途的粗根 (标号在后) 钉在此刻
  if (base >= cap)
    return nullptr;
  // 锚点: 各级由细到粗, 粗根只在较细的级于其前后一个跨度内都无点时才用 (前后两日 + 日 K 跨度的余量)
  struct Pt {
    uint32_t t, len; // 时刻 / 所在级的跨度 [分]
    float c;
    const LvlBar *x; // 1 分钟原根 (nullptr = 粗根)
  };
  const uint32_t lo = base - 5 * kMinutes, hi = base + 6 * kMinutes;
  std::vector<Pt> pts, add, out;
  for (int l = 0; l < kLvls; ++l) {
    const KLine *q = v.k[k][static_cast<size_t>(l)].get();
    const LvlBar *tk = l == kL1m && v.tick[k].t >= lo && v.tick[k].t <= hi ? &v.tick[k] : nullptr; // 快照的暂根: 按 t 序插进 1 分钟根, 盖同刻的
    if (!q && !tk)
      continue;
    const uint32_t len = static_cast<uint32_t>(kLvlMin[l]);
    add.clear();
    const auto take = [&](const LvlBar &b) {
      const uint32_t t = std::min(b.t, cap);
      if (const auto f = std::ranges::upper_bound(pts, t - len, {}, &Pt::t); f != pts.end() && f->t < t + len)
        return;
      if (add.empty() || add.back().t < t)
        add.push_back({t, len, b.close, l == kL1m && b.t <= cap ? &b : nullptr});
    };
    if (q)
      q->each(lo, hi, [&](const LvlBar &b) {
        if (tk && tk->t <= b.t) {
          const bool at = tk->t == b.t;
          take(*std::exchange(tk, nullptr));
          if (at)
            return;
        }
        take(b);
      });
    if (tk)
      take(*tk);
    out.clear();
    std::ranges::merge(pts, add, std::back_inserter(out), {}, &Pt::t, &Pt::t);
    pts.swap(out);
  }
  if (pts.empty())
    return nullptr;
  auto s = std::make_shared<Strip>();
  float prev = 0; // 上一槽的值 (本槽的开)
  for (int i = 0; i < kMinutes; ++i) {
    const uint32_t t = base + static_cast<uint32_t>(i) + 1;
    if (t > cap)
      break;
    const auto j = std::ranges::lower_bound(pts, t, {}, &Pt::t);
    const size_t q = static_cast<size_t>(i);
    if (j != pts.end() && j->t == t && j->x) {
      const LvlBar &x = *j->x;
      s->bar[q] = {x.open, x.high, x.low, x.close}, s->has.set(q), s->exact.set(q), prev = x.close;
      continue;
    }
    if (j == pts.end() || (j == pts.begin() && j->t != t)) { // 首个锚点之前 / 末个之后: 无值
      prev = 0;
      continue;
    }
    const Pt &a = j->t == t ? *j : *std::prev(j), &b = *j;
    const float c = j->t == t ? j->c : a.c + (b.c - a.c) * static_cast<float>(t - a.t) / static_cast<float>(b.t - a.t);
    const float o = prev > 0 ? prev : c;
    s->bar[q] = {o, std::max(o, c), std::min(o, c), c}, s->has.set(q), prev = c;
    // 跨休市: 前后两锚点都是分钟级 (日 K 插值 = 低频, 本就不知日内何时休市, 不算) 且隔得超过其跨度的两倍
    s->idle[q] = j->t != t && std::max(a.len, b.len) < static_cast<uint32_t>(kMinutes) && b.t - a.t > 2 * std::max(a.len, b.len);
  }
  return s->has.any() ? std::shared_ptr<const Strip>(std::move(s)) : nullptr;
}

// ---------------------------------------------------------------------------
// 本轴的日
// ---------------------------------------------------------------------------
misc::Ymd foreign_done(size_t k, double now) {
  const AxisId x = kForeignDefs[k].axis;
  misc::Ymd d = misc::add_days(misc::from_days(std::chrono::sys_days(std::chrono::days(static_cast<long>(std::floor(now / kMinutes))))), 2);
  while (axis_close(x, d) > now)
    d = misc::add_days(d, -1);
  return d;
}

void foreign_day(size_t k, misc::Ymd D, const RawOf &raw, double to, float ref, Day &out) {
  const AxisId x = kForeignDefs[k].axis;
  out = Day{};
  Bars &b = out.bars;
  b.on(x);
  const long n0 = static_cast<long>(axis_open(x, D)) / kMinutes, n1 = static_cast<long>(axis_close(x, D) - 1) / kMinutes; // 窗所跨的北京自然日 (日序)
  const auto strip = [&](long n) {
    const RawDay *r = raw(misc::from_days(std::chrono::sys_days(std::chrono::days(n))));
    return r ? r->s[k].get() : nullptr;
  };
  bool any = false;
  for (long n = n0; n <= n1 && !any; ++n)
    any = strip(n) != nullptr;
  if (!any)
    return;
  const double base = axis_wall(x, D, 0) - axis_label(x, 0); // 交易日 D 0 点 (本地钟) 的墙钟
  float open = 0, hi = -FLT_MAX, lo = FLT_MAX, c = 0;
  long cur = LONG_MIN; // 在读的北京自然日 (日序)
  const Strip *st = nullptr;
  for (int s = 0; s < b.slots(); ++s) {
    const double t = base + axis_label(x, s);
    if (t > to)
      break;
    const long m = static_cast<long>(t) - 1, n = m >= 0 ? m / kMinutes : (m - kMinutes + 1) / kMinutes; // 该分的起点 → 自然日 / 日内槽
    if (n != cur)
      cur = n, st = strip(n);
    const size_t i = static_cast<size_t>(m - n * kMinutes);
    if (!st || !st->has[i])
      continue;
    const RawBar &x0 = st->bar[i];
    b.cell[static_cast<size_t>(s)] = cell(x0.open, x0.high, x0.low, x0.close, 0), b.has.set(static_cast<size_t>(s));
    if (!(open > 0))
      open = x0.open;
    hi = std::max(hi, x0.high), lo = std::min(lo, x0.low), c = x0.close;
  }
  if (c > 0)
    out.candle = {cell(open, hi, lo, c, 0), D, ref, {}};
}

// ---------------------------------------------------------------------------
// 全史
// ---------------------------------------------------------------------------
namespace {

// 交易日 [head, 各品种 done] 逐日合本轴的日, 无根的日不收; 窗全早于 fixed 的日一次即入 cache
std::shared_ptr<const Tape> tape_of(misc::Ymd head, const std::array<misc::Ymd, kForeigns> &done, const RawOf &raw, misc::Ymd fixed,
                                    std::map<misc::Ymd, std::shared_ptr<const ForeignCache::Done>> &cache, Progress &pg) {
  std::array<std::shared_ptr<Series>, kForeigns> se;
  for (std::shared_ptr<Series> &s : se)
    s = std::make_shared<Series>(), s->minute = true;
  std::array<float, kForeigns> c{};
  const misc::Ymd end = head ? *std::ranges::max_element(done) : 0;
  for (misc::Ymd D = head ? misc::add_days(head, -1) : 1; head && D <= end; D = misc::add_days(D, 1), pg.publish(1)) {
    std::shared_ptr<const ForeignCache::Done> got;
    const bool old = misc::add_days(D, 2) < fixed; // 各轴的窗至迟止于次日: 窗全早于近日窗
    if (const auto it = cache.find(D); old && it != cache.end()) {
      got = it->second;
    } else {
      auto a = std::make_shared<ForeignCache::Done>();
      std::array<Day, kForeigns> ys;
      size_t n = 0;
      for (size_t k = 0; k < kForeigns; ++k) {
        foreign_day(k, D, raw, HUGE_VAL, c[k], ys[k]);
        ForeignCache::One &o = a->one[k];
        o.candle = ys[k].candle, o.close = o.candle.date ? o.candle.close : c[k];
        if (o.candle.date)
          o.m = n, n += static_cast<size_t>(ys[k].bars.slots());
      }
      a->slots.resize(n);
      for (size_t k = 0; k < kForeigns; ++k)
        if (ForeignCache::One &o = a->one[k]; o.candle.date)
          o.k = pack(ys[k].bars, ys[k].bars.net, false, std::span<Slot>(a->slots).subspan(o.m, static_cast<size_t>(ys[k].bars.slots())));
      if (old)
        cache[D] = a;
      got = std::move(a);
    }
    for (size_t k = 0; k < kForeigns; ++k) {
      if (D > done[k])
        continue;
      const ForeignCache::One &o = got->one[k];
      c[k] = o.close;
      if (!o.candle.date)
        continue;
      Series &s = *se[k];
      s.daily.push_back(o.candle);
      s.adj.push_back(1.0);
      s.mins.push_back({&got->slots[o.m], o.k, 1.0, kForeignDefs[k].axis});
      if (s.hold.empty() || s.hold.back() != got)
        s.hold.push_back(got);
    }
  }
  auto t = std::make_shared<Tape>();
  for (size_t k = 0; k < kForeigns; ++k) {
    t->keys.push_back(static_cast<uint32_t>(k));
    t->list.push_back(se[k]->daily.empty() ? nullptr : std::move(se[k]));
  }
  return t;
}

// 自然日 [head, end) 的 24h 收盘序列 (head 0 = 空): 原根全收, 插值的每 kLerpStep 分一点; 早于 fixed 的日一次即入 cache
std::shared_ptr<const ForeignClock> clock_of(misc::Ymd head, misc::Ymd end, const RawOf &raw, misc::Ymd fixed, std::map<misc::Ymd, std::shared_ptr<const ForeignClock>> &cache,
                                             Progress &pg) {
  auto out = std::make_shared<ForeignClock>();
  for (misc::Ymd d = head; head && d < end; d = misc::add_days(d, 1), pg.publish(1)) {
    std::shared_ptr<const ForeignClock> day;
    if (const auto it = cache.find(d); it != cache.end()) {
      day = it->second;
    } else {
      auto x = std::make_shared<ForeignClock>();
      const uint32_t base = static_cast<uint32_t>(wall_abs(d, 0));
      if (const RawDay *r = raw(d))
        for (size_t k = 0; k < kForeigns; ++k)
          if (const Strip *s = r->s[k].get())
            for (int i = 0; i < kMinutes; ++i) {
              const size_t q = static_cast<size_t>(i);
              const bool edge = (q > 0 && s->idle[q] != s->idle[q - 1]) || (q + 1 < kMinutes && s->idle[q] != s->idle[q + 1]); // 休市段的两端
              if (s->has[q] && (s->exact[q] || (i + 1) % kLerpStep == 0 || edge))
                x->t[k].push_back(base + static_cast<uint32_t>(i) + 1), x->c[k].push_back(s->bar[q].close), x->idle[k].push_back(s->idle[q]);
            }
      if (d < fixed)
        cache[d] = x;
      day = std::move(x);
    }
    for (size_t k = 0; k < kForeigns; ++k) {
      out->t[k].insert(out->t[k].end(), day->t[k].begin(), day->t[k].end());
      out->c[k].insert(out->c[k].end(), day->c[k].begin(), day->c[k].end());
      out->idle[k].insert(out->idle[k].end(), day->idle[k].begin(), day->idle[k].end());
    }
  }
  return out;
}

} // namespace

Derived<ForeignIn, ForeignClock> foreign_history(const ForeignIn &in, ForeignCache &cache, Progress &pg) {
  const ForeignView &fv = *in.raw;
  const misc::Ymd fixed = fv.days.front().date; // 近日窗之前的值只随 ForeignView::old 变
  if (cache.old != fv.old)
    cache.days.clear(), cache.nights.clear(), cache.old = fv.old;
  uint32_t t0 = UINT32_MAX; // 首根 K
  for (const auto &ls : fv.k)
    for (const auto &q : ls)
      if (q && !q->empty())
        t0 = std::min(t0, q->first());
  const misc::Ymd head = t0 == UINT32_MAX ? 0 : misc::from_days(std::chrono::sys_days(std::chrono::days(t0 / kMinutes)));
  std::map<misc::Ymd, RawDay> made; // 本趟现合的日 (只留近用的 kMade 份; 刚合的那份恒留: 调用方正拿着它)
  constexpr size_t kMade = 2 * kStaleDays;
  const RawOf raw = [&](misc::Ymd d) -> const RawDay * {
    if (d >= fixed)
      return fv.day(d);
    auto it = made.find(d);
    if (it == made.end()) {
      if (made.size() >= kMade) // 腾位: 离 d 最远的那份
        made.erase(std::abs((misc::to_days(made.begin()->first) - misc::to_days(d)).count()) >= std::abs((misc::to_days(made.rbegin()->first) - misc::to_days(d)).count())
                       ? made.begin()
                       : std::prev(made.end()));
      RawDay r{.date = d};
      for (size_t k = 0; k < kForeigns; ++k)
        r.s[k] = foreign_compose(fv, k, d);
      it = made.emplace(d, std::move(r)).first;
    }
    return &it->second;
  };
  // 自首根 K 的日起 (之前的日无根); 进度 = 合本轴的日 (交易日) + 24h 收盘序列 (自然日) 两段之和
  const auto span = [](misc::Ymd a, misc::Ymd b) { return a && b >= a ? static_cast<size_t>((misc::to_days(b) - misc::to_days(a)).count()) : size_t{0}; };
  pg.begin(Phase::Loading, head ? span(head, *std::ranges::max_element(in.done)) + 2 + span(head, fv.days.back().date) : 0);
  return {in, tape_of(head, in.done, raw, fixed, cache.days, pg), clock_of(head, fv.days.back().date, raw, fixed, cache.nights, pg)};
}

int tz_shift(Tz z, misc::Ymd d) {
  using namespace std::chrono;
  const year y{d / 10000};
  const sys_days t = misc::to_days(d);
  const bool us = t >= sys_days{y / March / Sunday[2]} && t < sys_days{y / November / Sunday[1]};      // 美夏令
  const bool eu = t >= sys_days{y / March / Sunday[last]} && t < sys_days{y / October / Sunday[last]}; // 欧夏令
  const bool au = !(t >= sys_days{y / April / Sunday[1]} && t < sys_days{y / October / Sunday[1]});    // 南半球夏令
  switch (z) {
  case Tz::Beijing:
    return 0;
  case Tz::Tokyo:
    return -60;
  case Tz::Jakarta:
    return 60;
  case Tz::Mumbai:
    return 150;
  case Tz::Sydney:
    return au ? -180 : -120;
  case Tz::London:
    return eu ? 420 : 480;
  case Tz::Frankfurt:
    return eu ? 360 : 420;
  case Tz::NewYork:
    return us ? 720 : 780;
  case Tz::Chicago:
    return us ? 780 : 840;
  case Tz::SaoPaulo:
    return 660;
  }
  assert(false && "外盘: 未知的钟");
  return 0;
}

Clock24::Clock24(std::span<const misc::Ymd> days, Fold fold) {
  assert(!days.empty());
  const auto node = [&](double a, double b) {
    assert((x.empty() || (a > x.back() && b > w.back())) && "24h 轴: 结点须两向严格升序");
    x.push_back(a), w.push_back(b);
  };
  const misc::Ymd next = misc::add_days(days.back(), 1); // 24h 轴: 一周 7 天都当交易日 (首日之前 / 末日之后 = 自然日的前后一日)
  misc::Ymd p = misc::add_days(days.front(), -1);
  for (size_t k = 0; k <= days.size(); ++k) {
    const misc::Ymd D = k < days.size() ? days[k] : next;
    const double b = static_cast<double>(k) * kSlots;
    node(b - 0.5, wall_abs(p, kCloseMin) + 0.5);
    u.push_back(b - 0.5), e.push_back(wall_abs(p, kCloseMin) + 0.5);
    node(b, wall_abs(D, 9 * 60 + 31));
    if (k == days.size())
      break;
    node(b + 119, wall_abs(D, 11 * 60 + 30));
    node(b + 120, wall_abs(D, 13 * 60 + 1));
    node(b + kSlots - 1, wall_abs(D, kCloseMin));
    // 显示轴: 本日 (p 15:00, D 15:00] 只铺所折叠市场的交易时段 (各段按时长分宽), 其余压成 0 宽
    constexpr double kEps = 1e-3;
    const auto span = [&](std::initializer_list<std::pair<double, double>> segs) { // 墙钟段 (升序, 落在本日之内)
      double len = 0;
      for (const auto &[a, z] : segs)
        len += z - a;
      double at = b - 0.5;
      for (const auto &[a, z] : segs) {
        u.push_back(at + kEps), e.push_back(std::max(e.back() + kEps, a));
        at += (z - a) / len * kSlots;
        u.push_back(at - kEps), e.push_back(std::min(wall_abs(D, kCloseMin) + 0.5 - kEps, z));
      }
    };
    if (fold == Fold::A)
      span({{wall_abs(D, 9 * 60 + 15), wall_abs(D, 11 * 60 + 30)}, {wall_abs(D, 13 * 60), wall_abs(D, kCloseMin)}});
    else if (fold == Fold::Inner) // 夜盘属次一交易日: p 21:00 起
      span({{wall_abs(p, 21 * 60), wall_abs(D, 2 * 60 + 30)}, {wall_abs(D, 9 * 60), wall_abs(D, 11 * 60 + 30)}, {wall_abs(D, 13 * 60 + 30), wall_abs(D, kCloseMin)}});
    else if (fold == Fold::Asia) // p 日的亚太尾段 (港 16:10 / 印 18:00) + 本日 07:00 (澳开) 起
      span({{wall_abs(p, kCloseMin), wall_abs(p, 18 * 60)}, {wall_abs(D, 7 * 60), wall_abs(D, kCloseMin)}});
    else if (fold == Fold::Eu) // 法兰克福日 = 前一日 p
      span({{wall_abs(p, 9 * 60 + tz_shift(Tz::Frankfurt, p)), wall_abs(p, 17 * 60 + 30 + tz_shift(Tz::Frankfurt, p))}});
    else if (fold == Fold::US) // 美东日 = 前一日 p: 落在 (p 15:00, D 15:00] 内
      span({{wall_abs(p, kUsOpen + tz_shift(Tz::NewYork, p)), wall_abs(p, kUsClose + tz_shift(Tz::NewYork, p))}});
    p = D;
  }
}

namespace {
// 分段线性 a → b (两端外推斜率 1)
double piecewise(const std::vector<double> &a, const std::vector<double> &b, double v) {
  if (v <= a.front())
    return b.front() + (v - a.front());
  if (v >= a.back())
    return b.back() + (v - a.back());
  const size_t j = static_cast<size_t>(std::ranges::upper_bound(a, v) - a.begin());
  return b[j - 1] + (b[j] - b[j - 1]) * (v - a[j - 1]) / (a[j] - a[j - 1]);
}
} // namespace

double Clock24::wall(double v) const { return piecewise(x, w, v); }
double Clock24::axis(double v) const { return piecewise(w, x, v); }
double Clock24::disp(double v) const { return piecewise(e, u, v); }
double Clock24::undisp(double v) const { return piecewise(u, e, v); }

Line24 hold24(const Clock24 &ck, std::span<const double> x, std::span<const double> y, std::span<const uint8_t> g, std::span<const size_t> at, double now) {
  assert(x.size() == y.size() && (g.empty() || g.size() == x.size()) && (at.empty() || at.size() == x.size()));
  Line24 o;
  const auto put = [&](double px, size_t j, uint8_t gray) { o.x.push_back(px), o.y.push_back(y[j]), o.gray.push_back(gray), o.src.push_back(j); };
  double was = 0; // 上一点的墙钟
  for (size_t j = 0; j < x.size(); ++j) {
    const double w = ck.wall(x[j]);
    if (j > 0 && (at.empty() || at[j] == at[j - 1] + 1) && std::isfinite(y[j - 1]) && std::isfinite(y[j]) && w - was > kHoldGap)
      put(ck.axis(w - 1), j - 1, kGrayHold);
    put(x[j], j, g.empty() ? 0 : g[j]);
    was = w;
  }
  if (std::isfinite(now) && !o.x.empty() && std::isfinite(o.y.back()) && now > was) // 此刻未交易: 末点持平到此刻
    put(ck.axis(now), o.src.back(), kGrayHold);
  return o;
}

Line24 raw24(const Clock24 &ck, const Source &src, double w0, double now) {
  assert(src.ref.is(kForeign));
  const size_t k = src.ref.key;
  const ForeignClock *h = src.clock.get();
  const ForeignView *v = src.raw.get();
  std::vector<double> w, c; // 墙钟 w0 往前 kStaleDays 日起的收盘点: 历史 (今天之前) + 近日窗的今天
  std::vector<uint8_t> g;
  const double from = w0 - static_cast<double>(kStaleDays) * kMinutes;
  const misc::Ymd today = v ? v->days.back().date : 0;
  const double cut = v ? wall_abs(today, 0) : HUGE_VAL;
  if (h) {
    const std::vector<uint32_t> &t = h->t[k];
    for (auto it = std::ranges::lower_bound(t, from); it != t.end() && *it <= cut; ++it)
      w.push_back(*it), c.push_back(h->c[k][static_cast<size_t>(it - t.begin())]), g.push_back(h->idle[k][static_cast<size_t>(it - t.begin())]);
  }
  if (const Strip *s = v ? v->strip(k, today) : nullptr)
    for (int i = 0; i < kMinutes; ++i)
      if (const double t = cut + i + 1; s->has[static_cast<size_t>(i)] && t >= from)
        w.push_back(t), c.push_back(s->bar[static_cast<size_t>(i)].close), g.push_back(s->idle[static_cast<size_t>(i)]);
  const size_t j0 = static_cast<size_t>(std::ranges::upper_bound(w, w0) - w.begin()); // 首个晚于 w0 的点
  if (j0 == w.size())
    return {};
  std::vector<double> x, y;
  std::vector<uint8_t> gg;
  if (j0 > 0) // w0 处 = 其前末点的价
    x.push_back(ck.axis(w0)), y.push_back(c[j0 - 1]), gg.push_back(0);
  for (size_t j = j0; j < w.size(); ++j) {
    gg.push_back(!x.empty() && g[j] ? kGrayIdle : 0);
    x.push_back(ck.axis(w[j])), y.push_back(c[j]);
  }
  return hold24(ck, x, y, gg, {}, now);
}

void gray24(std::span<const double> x, std::span<const double> y, std::span<const uint8_t> gray, double x0, double x1, std::vector<double> &gx, std::vector<double> &gy) {
  assert(x.size() == y.size() && (gray.empty() || gray.size() == x.size()));
  for (size_t j = 1; j < gray.size(); ++j) {
    if (!gray[j] || x[j] < x0)
      continue;
    const size_t a = j - 1;
    if (gray[j] == kGrayIdle)
      while (j + 1 < gray.size() && gray[j + 1] == kGrayIdle)
        ++j;
    gx.insert(gx.end(), {x[a], x[j], kNaN}), gy.insert(gy.end(), {y[a], y[j], kNaN});
    if (x[j] > x1)
      break;
  }
}

void live24(std::span<const double> x, std::span<const double> y, std::span<const uint8_t> gray, std::vector<double> &cx, std::vector<double> &cy) {
  assert(x.size() == y.size() && (gray.empty() || gray.size() == x.size()));
  cx.clear(), cy.clear();
  if (gray.empty()) {
    cx.assign(x.begin(), x.end()), cy.assign(y.begin(), y.end());
    return;
  }
  size_t last = SIZE_MAX; // 末个收进的点
  for (size_t j = 1; j < x.size(); ++j) {
    if (gray[j])
      continue;
    if (last != j - 1) {
      if (!cx.empty())
        cx.push_back(kNaN), cy.push_back(kNaN);
      cx.push_back(x[j - 1]), cy.push_back(y[j - 1]);
    }
    cx.push_back(x[j]), cy.push_back(y[j]), last = j;
  }
  if (cx.empty() && x.size() == 1) // 只一点: 照留 (画点)
    cx.push_back(x[0]), cy.push_back(y[0]);
}

std::shared_ptr<const Days> foreign_today(const ForeignIn &in, const Tape *hist, Wall now) {
  const ForeignView &v = *in.raw;
  auto out = std::make_shared<Days>(kForeigns);
  const RawOf raw = [&](misc::Ymd d) { return v.day(d); };
  const double to = wall_abs(now.date, now.i + 1); // 此刻所在分钟的标号
  for (size_t k = 0; k < kForeigns; ++k) {
    const AxisId x = kForeignDefs[k].axis;
    const misc::Ymd D = misc::add_days(in.done[k], 1);
    if (axis_open(x, D) >= to)
      continue;
    float c = 0.f;
    if (const Series *s = hist ? hist->line(static_cast<uint32_t>(k)) : nullptr)
      c = s->daily.back().close;
    if (c <= 0.f)
      c = back_price(v, k, wall_of(axis_open(x, D)));
    if (c <= 0.f)
      c = v.ref[k];
    Day y;
    foreign_day(k, D, raw, to, c, y);
    if (y.candle.date)
      (*out)[k] = std::make_shared<const Day>(std::move(y));
  }
  return out;
}

} // namespace GUI::Quote
