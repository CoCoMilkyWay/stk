#include "gui/quote/Foreign.hpp"

#include "disk/Disk.hpp"
#include "gui/quote/Segment.hpp" // 全史的盘上段 (与价格库个股 / 篮子两侧同一套)
#include "misc/snap.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cfloat>
#include <climits>
#include <cmath>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <string_view>
#include <utility>
#include <vector>

namespace GUI::Quote {

namespace {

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

KLine KLine::of(std::span<const LvlBar> bs) {
  assert(std::ranges::adjacent_find(bs, std::greater_equal<>{}, &LvlBar::t) == bs.end() && "外盘 K: 切块的根须 t 升序不重");
  KLine o;
  chunk(bs, o.blocks, 0);
  return o;
}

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

double foreign_conv(size_t k, double v) {
  const Conv c = kForeignDefs[k].conv;
  switch (c.kind) {
  case ConvKind::Raw:
    return v;
  case ConvKind::Inv:
    assert(v > 0 && "外盘口径: 取倒数的原值须 > 0");
    return 1.0 / v;
  case ConvKind::Yield:
    assert(v > -100 && "外盘口径: 收益率须 > −100%");
    return 100.0 / std::pow(1.0 + v / 100.0, c.years);
  }
  assert(false && "外盘口径: 未知的换算");
  return v;
}

LvlBar foreign_conv(size_t k, const LvlBar &b) {
  if (kForeignDefs[k].conv.kind == ConvKind::Raw)
    return b;
  const auto f = [&](float x) { return static_cast<float>(foreign_conv(k, x)); }; // 换算皆减函数: 高低互换
  return {b.t, f(b.open), f(b.low), f(b.high), f(b.close)};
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
    uint32_t t, len;  // 时刻 / 所在级的跨度 [分]
    float c;          // 收 (显示口径)
    const LvlBar *x;  // 1 分钟原根 (原值; nullptr = 粗根)
    bool fin = false; // 收盘竞价终值 (c = 日 K 收)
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
        add.push_back({t, len, static_cast<float>(foreign_conv(k, b.close)), l == kL1m && b.t <= cap ? &b : nullptr});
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
  // 收盘竞价终值 (见 foreign_fin): 收盘时刻已过的日 K 收钉在该刻 (该刻已有锚点则换其收)
  if (const KLine *q = foreign_fin(k) ? v.k[k][kL1d].get() : nullptr)
    q->each(lo, std::min(hi, cap), [&](const LvlBar &b) {
      if (const auto j = std::ranges::lower_bound(pts, b.t, {}, &Pt::t); j != pts.end() && j->t == b.t)
        j->c = static_cast<float>(foreign_conv(k, b.close)), j->fin = true;
      else
        pts.insert(j, Pt{b.t, 1, static_cast<float>(foreign_conv(k, b.close)), nullptr, true});
    });
  if (pts.empty())
    return nullptr;
  auto s = std::make_shared<Strip>();
  s->date = d;
  const std::bitset<kMinutes> open = session_open(kForeignDefs[k].sess, d);
  float prev = 0; // 上一槽的值 (本槽的开)
  for (int i = 0; i < kMinutes; ++i) {
    const uint32_t t = base + static_cast<uint32_t>(i) + 1;
    if (t > cap)
      break;
    const auto j = std::ranges::lower_bound(pts, t, {}, &Pt::t);
    const size_t q = static_cast<size_t>(i);
    if (j != pts.end() && j->t == t && (j->x || j->fin)) { // 1 分钟原根 / 收盘竞价终值 (无原根: 开 = 上一槽, 再无 = 收)
      const LvlBar x = j->x ? foreign_conv(k, *j->x) : LvlBar{};
      const float o = j->x ? x.open : prev > 0 ? prev
                                               : j->c,
                  h = j->x ? x.high : o, l = j->x ? x.low : o;
      s->bar[q] = {o, std::max(h, j->c), std::min(l, j->c), j->c}, s->has.set(q), s->exact.set(q), prev = j->c;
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
    // 休市: 前后两锚点都是分钟级 (日 K 插值 = 低频, 不画灰) 且该分不在时段表的开市段 / 两锚点隔得超过 kIdleGap (假日 / 停牌: 时段表不知)
    s->idle[q] = j->t != t && std::max(a.len, b.len) < static_cast<uint32_t>(kMinutes) && (!open[q] || b.t - a.t > static_cast<uint32_t>(kIdleGap));
  }
  return s->has.any() ? std::shared_ptr<const Strip>(std::move(s)) : nullptr;
}

// ---------------------------------------------------------------------------
// 本轴的日
// ---------------------------------------------------------------------------
misc::Ymd foreign_done(size_t k, double now) {
  const AxisId x = kForeignDefs[k].axis;
  misc::Ymd d = misc::add_days(misc::from_days(std::chrono::sys_days(std::chrono::days(static_cast<long>(std::floor(now / kMinutes))))), 2);
  while (!axis_trades(x, d) || axis_close(x, d) > now)
    d = misc::add_days(d, -1);
  return d;
}

ForeignIn foreign_in(std::shared_ptr<const ForeignView> raw) {
  ForeignIn o{std::move(raw)};
  const Wall now = wall_now();
  const double w = wall_abs(now.date, now.i);
  for (size_t k = 0; k < kForeigns; ++k)
    o.done[k] = foreign_done(k, w);
  return o;
}

void foreign_day(size_t k, misc::Ymd D, const RawOf &raw, double to, float ref, Day &out) {
  const AxisId x = kForeignDefs[k].axis;
  out = Day{};
  Bars &b = out.bars;
  b.on(x);
  if (!axis_trades(x, D))
    return;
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
  long cur = LONG_MIN; // 在读的北京自然日 (日序)
  const Strip *st = nullptr;
  // 标号 t (墙钟绝对分) 那一分的合成根 (exact = 只认原根); 无 → nullptr
  const auto at = [&](double t, bool exact) -> const RawBar * {
    const long m = static_cast<long>(t) - 1, n = m >= 0 ? m / kMinutes : (m - kMinutes + 1) / kMinutes; // 该分的起点 → 自然日 / 日内槽
    if (n != cur)
      cur = n, st = strip(n);
    const size_t i = static_cast<size_t>(m - n * kMinutes);
    return st && st->has[i] && (!exact || st->exact[i]) ? &st->bar[i] : nullptr;
  };
  const double zero = axis_zero(x, D);
  float open = 0, hi = -FLT_MAX, lo = FLT_MAX, c = 0;
  int s0 = 0; // 段首槽
  for (const AxisSeg &g : axis_def(x).seg) {
    if (g.a == g.b)
      break;
    const double z = zero + (g.night ? axis_back(D) : 0); // 本段 0 点的墙钟
    // 段首之前那一分不在轴上 (竞价): 其原根并入段首槽
    std::optional<RawBar> pre;
    if (const RawBar *p = !axis_covers(x, g.a) && z + g.a <= to ? at(z + g.a, true) : nullptr)
      pre = *p;
    for (int m = g.a + 1; m <= g.b && z + m <= to; ++m) {
      const RawBar *r = at(z + m, false);
      if (!r && !pre)
        continue;
      RawBar y = r ? *r : *pre;
      if (pre)
        y.open = pre->open, y.high = std::max(y.high, pre->high), y.low = std::min(y.low, pre->low), pre.reset();
      const size_t s = static_cast<size_t>(s0 + m - g.a - 1);
      b.cell[s] = cell(y.open, y.high, y.low, y.close, 0), b.has.set(s);
      if (!(open > 0))
        open = y.open;
      hi = std::max(hi, y.high), lo = std::min(lo, y.low), c = y.close;
    }
    s0 += g.b - g.a;
  }
  if (c > 0)
    out.candle = {cell(open, hi, lo, c, 0), D, ref, {}};
}

// ---------------------------------------------------------------------------
// 全史
// ---------------------------------------------------------------------------
struct ForeignStore::Impl {
  // 一段: 首日下标 (自 origin) + 映射
  struct Part {
    size_t day = 0;
    std::shared_ptr<const seg::Seg> sg;
  };
  // 头的体 (见 Foreign.hpp ForeignStore)
  struct Body {
    misc::Ymd origin = 0, fixed = 0;
    uint64_t days = 0, sealed = 0;
    std::array<uint64_t, kForeigns> fp{};
    std::array<float, kForeigns> close{};
  };
  bool checked = false; // 本进程核对过
  uint64_t old = 0;     // 核对时的 ForeignView::old
  Body b;
  std::vector<Part> parts; // 日序
};

ForeignStore::ForeignStore() : p_(std::make_unique<Impl>()) {}
ForeignStore::~ForeignStore() = default;

namespace {

using Store = ForeignStore::Impl;

constexpr uint64_t kStoreMagic = 0x004E474652504B53ULL; // "SKPRFGN" 小端
constexpr uint64_t kStoreSemver = 1;                    // 合成口径变 (同原始根合出的日 / 24h 收盘序列不同) 时 +1
constexpr size_t kB = seg::kMaxDays;
struct StoreHead {
  uint64_t magic = kStoreMagic, semver = kStoreSemver, table = 0;
  bool operator==(const StoreHead &) const = default;
};

// 段形: 行 = 品种, 一日的槽数 = 所挂轴的槽数; 附件 = 24h 收盘序列
int width_of(uint32_t k) { return axis_def(kForeignDefs[k].axis).slots; }
constexpr seg::Shape kShape{0, &width_of, true};

uint64_t fnv(const void *p, size_t n, uint64_t h = 0xcbf29ce484222325ULL) {
  const auto *b = static_cast<const unsigned char *>(p);
  for (size_t i = 0; i < n; ++i)
    h = (h ^ b[i]) * 0x100000001b3ULL;
  return h;
}
// 品种表里合成所依的各列的指纹
uint64_t table_print() {
  uint64_t h = fnv(nullptr, 0);
  const auto put = [&](const auto &x) { h = fnv(&x, sizeof(x), h); };
  for (const ForeignDef &d : kForeignDefs) {
    h = fnv(d.code, std::strlen(d.code) + 1, h), h = fnv(d.form, std::strlen(d.form) + 1, h);
    put(d.conv.kind), put(d.conv.years), put(d.api), put(d.tz), put(d.axis), put(d.sess), put(d.close);
  }
  return h;
}
// 各品种原始根 (各级 K) 在自然日 fixed 之前的指纹
std::array<uint64_t, kForeigns> prints(const ForeignView &v, misc::Ymd fixed) {
  const uint32_t cut = static_cast<uint32_t>(wall_abs(fixed, 0));
  std::array<uint64_t, kForeigns> out{};
  for (size_t k = 0; k < kForeigns; ++k) {
    uint64_t h = fnv(nullptr, 0);
    for (int l = 0; l < kLvls; ++l)
      if (const std::shared_ptr<const KLine> &q = v.k[k][static_cast<size_t>(l)]; q && !q->empty() && cut > 0) {
        h = fnv(&l, sizeof(l), h);
        q->each(0, cut - 1, [&](const LvlBar &b) { h = fnv(&b, sizeof(b), h); });
      }
    out[k] = h;
  }
  return out;
}

misc::Ymd day_at(const Store &s, size_t i) { return misc::add_days(s.b.origin, static_cast<int>(i)); }
// 自然日 [a, b] 的日数 (b < a → 0)
size_t n_days(misc::Ymd a, misc::Ymd b) { return a && b >= a ? static_cast<size_t>((misc::to_days(b) - misc::to_days(a)).count()) + 1 : 0; }
std::filesystem::path seg_path(bool block, misc::Ymd d) { return disk::path(block ? disk::RunForeignBlock : disk::RunForeignDay, {.date = d}); }

template <class Ar, class B>
void body_io(Ar &ar, B &b) {
  ar(b.origin), ar(b.fixed), ar(b.days), ar(b.sealed), ar(b.fp), ar(b.close);
}
void save_head(const Store &s) {
  misc::snap::write_file(disk::path(disk::RunForeignHead), StoreHead{.table = table_print()}, [&](auto &ar) { body_io(ar, s.b); });
}
// 清空: 盘上件全删, 从 origin 起
void wipe(Store &s, misc::Ymd origin) {
  disk::remove(disk::RunForeign);
  s.parts.clear();
  s.b = {};
  s.b.origin = origin;
}
// 盘上的头 + 所述的段 → s (头外的段删); 没有 / 头对不上 / 段有缺 → false
bool load(Store &s) {
  s.parts.clear();
  if (!misc::snap::read_file(disk::path(disk::RunForeignHead), StoreHead{.table = table_print()}, [&](auto &ar) { body_io(ar, s.b); }))
    return false;
  const size_t D = s.b.days, B = s.b.sealed * kB;
  if (B > D)
    return false;
  std::set<misc::Ymd> blocks, singles;
  for (size_t i = 0; i < B; i += kB)
    blocks.insert(day_at(s, i));
  for (size_t i = B; i < D; ++i)
    singles.insert(day_at(s, i));
  for (const disk::Key &k : disk::list(disk::RunForeignBlock))
    if (!blocks.contains(k.date))
      disk::remove(disk::RunForeignBlock, k);
  for (const disk::Key &k : disk::list(disk::RunForeignDay))
    if (!singles.contains(k.date))
      disk::remove(disk::RunForeignDay, k);
  for (size_t i = 0; i < D; i += i < B ? kB : 1)
    if (!seg::Seg::whole(seg_path(i < B, day_at(s, i)), i < B ? kB : 1, kShape))
      return false;
  for (size_t i = 0; i < D; i += i < B ? kB : 1)
    s.parts.push_back({i, std::make_shared<const seg::Seg>(seg_path(i < B, day_at(s, i)), kShape)});
  return true;
}
// 首趟 / 原始根近日窗之前的值变过: 盘上件对不上此刻 (品种表 / origin / 各品种指纹) → 清空
void check(Store &s, const ForeignView &v, misc::Ymd origin) {
  if (s.checked && s.old == v.old)
    return;
  const bool first = !s.checked;
  s.checked = true, s.old = v.old;
  if ((!first || load(s)) && s.b.origin == origin && (s.b.days == 0 || prints(v, s.b.fixed) == s.b.fp))
    return;
  wipe(s, origin);
}

// 一自然日合成的件: 各品种本轴交易日的日 (紧凑; 落段的一格) + 24h 收盘序列 (落段的附件)
struct Made {
  std::array<seg::DayRec, kForeigns> rec{};
  std::array<uint8_t, kForeigns> has{}; // 有日根
  std::array<size_t, kForeigns> at{};   // 分钟根在 slots 的起位 (本轴槽数个)
  std::vector<Slot> slots;              // Series::mins 指进这里 (现合的日), 由 Series::hold 保活
  std::array<ForeignClock, kForeigns> night;
  const Slot *min(size_t k) const { return slots.data() + at[k]; }
};
// 交易日 D 各品种合本轴的日 (c = 各品种的前收, 逐日接续)
void make_day(Made &a, misc::Ymd D, const RawOf &raw, std::array<float, kForeigns> &c) {
  std::array<Day, kForeigns> ys;
  size_t n = 0;
  for (size_t k = 0; k < kForeigns; ++k) {
    foreign_day(k, D, raw, HUGE_VAL, c[k], ys[k]);
    if ((a.has[k] = ys[k].candle.date != 0))
      a.at[k] = n, n += static_cast<size_t>(ys[k].bars.slots());
  }
  a.slots.resize(n);
  for (size_t k = 0; k < kForeigns; ++k)
    if (a.has[k]) {
      const Candle &x = ys[k].candle;
      const Scale sk = pack(ys[k].bars, ys[k].bars.net, false, std::span<Slot>(a.slots).subspan(a.at[k], static_cast<size_t>(ys[k].bars.slots())));
      a.rec[k] = {1.0, x.open, x.high, x.low, x.close, x.ref, static_cast<float>(x.amount), x.flow, sk};
      c[k] = x.close;
    }
}
// 自然日 d 各品种的 24h 收盘序列: 原根全收, 插值的每 kLerpStep 分一点 + 休市段两端
void make_night(Made &a, misc::Ymd d, const RawOf &raw) {
  const uint32_t base = static_cast<uint32_t>(wall_abs(d, 0));
  if (const RawDay *r = raw(d))
    for (size_t k = 0; k < kForeigns; ++k)
      if (const Strip *s = r->s[k].get()) {
        ForeignClock &c = a.night[k];
        for (int i = 0; i < kMinutes; ++i) {
          const size_t q = static_cast<size_t>(i);
          const bool edge = (q > 0 && s->idle[q] != s->idle[q - 1]) || (q + 1 < kMinutes && s->idle[q] != s->idle[q + 1]); // 休市段的两端
          if (s->has[q] && (s->exact[q] || (i + 1) % kLerpStep == 0 || edge))
            c.t.push_back(base + static_cast<uint32_t>(i) + 1), c.c.push_back(s->bar[q].close), c.idle.push_back(s->idle[q]);
        }
      }
}
Candle candle_of(const seg::DayRec &r, misc::Ymd D) { return {{r.open, r.high, r.low, r.close, r.amount}, D, r.ref, r.flow}; }

// 一段 n 日的 24h 收盘序列 night(j) (日 j 的各品种) → 附件: 点数 [品种][日] (u32) + 各品种按日序接连的 时刻 (u32) | 收 (f32) | 休市段 (u8)
template <class Night>
std::vector<std::byte> night_blob(size_t n, Night &&night) {
  std::vector<uint32_t> cnt(kForeigns * n);
  size_t N = 0;
  for (size_t k = 0; k < kForeigns; ++k)
    for (size_t j = 0; j < n; ++j)
      N += cnt[k * n + j] = static_cast<uint32_t>(night(j)[k].t.size());
  std::vector<std::byte> out(cnt.size() * sizeof(uint32_t) + N * (sizeof(uint32_t) + sizeof(float) + sizeof(uint8_t)));
  std::byte *p = out.data();
  const auto put = [&](const void *x, size_t bytes) {
    if (bytes)
      std::memcpy(p, x, bytes);
    p += bytes;
  };
  put(cnt.data(), cnt.size() * sizeof(uint32_t));
  for (size_t k = 0; k < kForeigns; ++k)
    for (size_t j = 0; j < n; ++j)
      put(night(j)[k].t.data(), night(j)[k].t.size() * sizeof(uint32_t));
  for (size_t k = 0; k < kForeigns; ++k)
    for (size_t j = 0; j < n; ++j)
      put(night(j)[k].c.data(), night(j)[k].c.size() * sizeof(float));
  for (size_t k = 0; k < kForeigns; ++k)
    for (size_t j = 0; j < n; ++j)
      put(night(j)[k].idle.data(), night(j)[k].idle.size() * sizeof(uint8_t));
  assert(p == out.data() + out.size());
  return out;
}
// 段 sg 的附件 → f(品种 k, 段内日 j, 点 [i0, i1) 在三列里的位置, 三列的首址) (品种主序, 品种内日序)
template <class F>
void night_each(const seg::Seg &sg, F &&f) {
  const std::span<const std::byte> x = sg.extra();
  const size_t n = sg.days();
  std::vector<uint32_t> cnt(kForeigns * n);
  assert(x.size() >= cnt.size() * sizeof(uint32_t) && "外盘全史: 段的附件损坏");
  std::memcpy(cnt.data(), x.data(), cnt.size() * sizeof(uint32_t));
  size_t N = 0;
  for (const uint32_t m : cnt)
    N += m;
  const std::byte *t = x.data() + cnt.size() * sizeof(uint32_t), *c = t + N * sizeof(uint32_t), *g = c + N * sizeof(float);
  assert(g + N * sizeof(uint8_t) == x.data() + x.size() && "外盘全史: 段的附件损坏");
  size_t at = 0;
  for (size_t k = 0; k < kForeigns; ++k)
    for (size_t j = 0; j < n; ++j) {
      f(k, j, at, at + cnt[k * n + j], t, c, g);
      at += cnt[k * n + j];
    }
}
// 点 [i0, i1) 接到 o 末
void night_append(ForeignClock &o, size_t i0, size_t i1, const std::byte *t, const std::byte *c, const std::byte *g) {
  const size_t m = i1 - i0, z = o.t.size();
  if (!m)
    return;
  o.t.resize(z + m), o.c.resize(z + m), o.idle.resize(z + m);
  std::memcpy(o.t.data() + z, t + i0 * sizeof(uint32_t), m * sizeof(uint32_t));
  std::memcpy(o.c.data() + z, c + i0 * sizeof(float), m * sizeof(float));
  std::memcpy(o.idle.data() + z, g + i0 * sizeof(uint8_t), m * sizeof(uint8_t));
}

// 件 ds (日序) 落成一段 p
void write_made(const std::filesystem::path &p, std::span<const Made *const> ds) {
  std::array<uint32_t, kForeigns> keys;
  std::iota(keys.begin(), keys.end(), 0u);
  seg::write_seg(
      p, 0, ds.size(), keys, kShape, [&](size_t q, size_t j) { return ds[j]->has[q] ? &ds[j]->rec[q] : nullptr; },
      [&](size_t q, size_t j) { return ds[j]->has[q] ? ds[j]->min(q) : nullptr; },
      night_blob(ds.size(), [&](size_t j) -> const std::array<ForeignClock, kForeigns> & { return ds[j]->night; }));
}
// 末一块的单日段满了 → 并成块, 落头, 删单日段
void seal(Store &s) {
  const size_t B = s.b.sealed * kB;
  if (s.b.days < B + kB)
    return;
  const size_t at = s.b.sealed; // 块前各段都是块 ⇒ 首个单日段在 parts[sealed]
  assert(s.parts[at].day == B && s.parts[at + kB - 1].day == B + kB - 1);
  std::vector<const seg::Seg *> ds;
  std::vector<std::array<ForeignClock, kForeigns>> ns(kB);
  for (size_t j = 0; j < kB; ++j) {
    ds.push_back(s.parts[at + j].sg.get());
    night_each(*ds.back(), [&](size_t k, size_t, size_t i0, size_t i1, const std::byte *t, const std::byte *c, const std::byte *g) { night_append(ns[j][k], i0, i1, t, c, g); });
  }
  const std::filesystem::path f = seg_path(true, day_at(s, B));
  seg::seal_block(f, ds, kShape, night_blob(kB, [&](size_t j) -> const std::array<ForeignClock, kForeigns> & { return ns[j]; }));
  ++s.b.sealed;
  save_head(s);
  s.parts.erase(s.parts.begin() + static_cast<ptrdiff_t>(at), s.parts.begin() + static_cast<ptrdiff_t>(at + kB));
  s.parts.insert(s.parts.begin() + static_cast<ptrdiff_t>(at), Store::Part{B, std::make_shared<const seg::Seg>(f, kShape)});
  for (size_t j = 0; j < kB; ++j)
    disk::remove(disk::RunForeignDay, {.date = day_at(s, B + j)});
}

// 两份外盘全史同值 (恒带分钟 / 复权 1; 分钟根逐槽比, 指同一块即同)
bool same_series(const Series &a, const Series &b) {
  if (a.through != b.through || a.daily != b.daily || a.mins.size() != b.mins.size())
    return false;
  for (size_t i = 0; i < a.mins.size(); ++i) {
    const Series::Mins &x = a.mins[i], &y = b.mins[i];
    if (x.axis != y.axis || !(x.k == y.k) || (x.p != y.p && std::memcmp(x.p, y.p, static_cast<size_t>(axis_def(x.axis).slots) * sizeof(Slot)) != 0))
      return false;
  }
  return true;
}

} // namespace

Derived<ForeignIn, ForeignClocks> foreign_history(const ForeignIn &in, const Derived<ForeignIn, ForeignClocks> &was, ForeignStore &store, Progress &pg) {
  Store &s = store.impl();
  const ForeignView &fv = *in.raw;
  const misc::Ymd fixed = fv.days.front().date, today = fv.days.back().date; // 近日窗首日 / 今天
  uint32_t t0 = UINT32_MAX;                                                  // 首根 K
  for (const auto &ls : fv.k)
    for (const auto &q : ls)
      if (q && !q->empty())
        t0 = std::min(t0, q->first());
  const misc::Ymd head = t0 == UINT32_MAX ? 0 : misc::from_days(std::chrono::sys_days(std::chrono::days(t0 / kMinutes)));
  const misc::Ymd origin = head ? misc::add_days(head, -1) : 0; // 段日 0 (首根 K 所在日的前一日: 合本轴的日自此起)
  check(s, fv, origin);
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
  // 不再变的日 [origin, last] (D + 2 < fixed: 各轴的窗至迟止于次日, 窗全早于近日窗) 落盘; 其后至 end (合本轴的日) / 今天之前 (24h 收盘序列) 每趟现合
  const misc::Ymd last = head ? misc::add_days(fixed, -3) : 0, end = head ? *std::ranges::max_element(in.done) : 0;
  const size_t keep = n_days(origin, last);
  if (s.b.days > keep) // 本机钟往回拨过
    wipe(s, origin);
  const misc::Ymd q0 = head ? day_at(s, std::max<size_t>(s.b.days, keep)) : 0, q1 = head ? std::max(end, misc::add_days(today, -1)) : 0;
  pg.begin(Phase::Loading, keep - std::min(keep, static_cast<size_t>(s.b.days)) + n_days(q0, q1));
  std::array<float, kForeigns> c = s.b.close; // 各品种的前收 (自盘上末日接续)
  if (s.b.days < keep) {
    disk::ensure(disk::RunForeign);
    s.b.fixed = fixed, s.b.fp = prints(fv, fixed);
    while (s.b.days < keep) {
      const size_t i = s.b.days;
      if (i % kB == 0 && keep - i >= kB) { // 块界起且够一块: 直写成块
        std::vector<Made> ms(kB);
        std::vector<const Made *> ps;
        for (size_t j = 0; j < kB; ++j, pg.publish(1)) {
          make_day(ms[j], day_at(s, i + j), raw, c);
          make_night(ms[j], day_at(s, i + j), raw);
          ps.push_back(&ms[j]);
        }
        const std::filesystem::path f = seg_path(true, day_at(s, i));
        write_made(f, ps);
        s.parts.push_back({i, std::make_shared<const seg::Seg>(f, kShape)});
        s.b.days += kB, ++s.b.sealed, s.b.close = c;
        save_head(s);
        continue;
      }
      Made a;
      make_day(a, day_at(s, i), raw, c);
      make_night(a, day_at(s, i), raw);
      pg.publish(1);
      const std::filesystem::path f = seg_path(false, day_at(s, i));
      const Made *one = &a;
      write_made(f, {&one, 1});
      s.parts.push_back({i, std::make_shared<const seg::Seg>(f, kShape)});
      ++s.b.days, s.b.close = c;
      seal(s);
    }
    save_head(s);
  }
  // 全史 = 盘上的日 (分钟根 = 段映射的视图) + 其后现合的日; 24h 收盘序列同序接连
  std::array<std::shared_ptr<Series>, kForeigns> se;
  for (std::shared_ptr<Series> &x : se)
    x = std::make_shared<Series>(), x->minute = true;
  std::array<ForeignClock, kForeigns> all;
  for (const Store::Part &p : s.parts) {
    for (const seg::RowAt &r : p.sg->rows()) {
      Series &x = *se[r.key];
      const size_t n = x.daily.size();
      seg::bits(r.day, [&](size_t j) {
        const misc::Ymd D = day_at(s, p.day + j);
        if (D > in.done[r.key])
          return;
        const seg::DayRec &d = p.sg->day(r, j);
        x.daily.push_back(candle_of(d, D));
        x.adj.push_back(1.0);
        x.mins.push_back({p.sg->min(r, j), d.k, 1.0, kForeignDefs[r.key].axis});
      });
      if (x.daily.size() > n)
        x.hold.push_back(p.sg);
    }
    night_each(*p.sg, [&](size_t k, size_t, size_t i0, size_t i1, const std::byte *t, const std::byte *cl, const std::byte *g) { night_append(all[k], i0, i1, t, cl, g); });
  }
  for (misc::Ymd D = q0; head && D <= q1; D = misc::add_days(D, 1), pg.publish(1)) {
    auto a = std::make_shared<Made>();
    if (D <= end) {
      make_day(*a, D, raw, c);
      for (size_t k = 0; k < kForeigns; ++k) {
        if (!a->has[k] || D > in.done[k])
          continue;
        Series &x = *se[k];
        x.daily.push_back(candle_of(a->rec[k], D));
        x.adj.push_back(1.0);
        x.mins.push_back({a->min(k), a->rec[k].k, 1.0, kForeignDefs[k].axis});
        if (x.hold.empty() || x.hold.back() != a)
          x.hold.push_back(a);
      }
    }
    if (D >= head && D < today) {
      make_night(*a, D, raw);
      for (size_t k = 0; k < kForeigns; ++k)
        all[k].t.insert(all[k].t.end(), a->night[k].t.begin(), a->night[k].t.end()), all[k].c.insert(all[k].c.end(), a->night[k].c.begin(), a->night[k].c.end()),
            all[k].idle.insert(all[k].idle.end(), a->night[k].idle.begin(), a->night[k].idle.end());
    }
  }
  auto t = std::make_shared<Tape>();
  const Tape *wt = was.tape.get();
  for (size_t k = 0; k < kForeigns; ++k) {
    std::shared_ptr<const Series> x;
    if (!se[k]->daily.empty()) {
      se[k]->through = in.done[k];
      const std::shared_ptr<const Series> o = wt ? wt->list[k] : nullptr;
      x = o && same_series(*o, *se[k]) ? o : std::move(se[k]);
    }
    t->keys.push_back(static_cast<uint32_t>(k));
    t->list.push_back(std::move(x));
  }
  auto out = std::make_shared<ForeignClocks>();
  for (size_t k = 0; k < kForeigns; ++k)
    if (!all[k].t.empty()) {
      const std::shared_ptr<const ForeignClock> o = was.extra ? was.extra->s[k] : nullptr;
      out->s[k] = o && *o == all[k] ? o : std::make_shared<const ForeignClock>(std::move(all[k]));
    }
  return {in, std::move(t), std::move(out)};
}

int tz_shift(Tz z, misc::Ymd d) {
  using namespace std::chrono;
  const year y{d / 10000};
  const sys_days t = misc::to_days(d);
  const TzDef &z0 = tz_def(z);
  bool dst = false;
  switch (z0.rule) {
  case TzRule::None:
    break;
  case TzRule::South:
    dst = !(t >= sys_days{y / April / Sunday[1]} && t < sys_days{y / October / Sunday[1]});
    break;
  case TzRule::Eu:
    dst = t >= sys_days{y / March / Sunday[last]} && t < sys_days{y / October / Sunday[last]};
    break;
  case TzRule::Us:
    dst = t >= sys_days{y / March / Sunday[2]} && t < sys_days{y / November / Sunday[1]};
    break;
  }
  return z0.shift - (dst ? 60 : 0);
}

namespace {
constexpr uint64_t sess_bits(std::initializer_list<SessionId> xs) {
  uint64_t o = 0;
  for (const SessionId x : xs)
    o |= uint64_t{1} << static_cast<int>(x);
  return o;
}
// 各套所铺的时段 [Clock24::Fold] (位 = SessionId; 0 = 不折叠)
constexpr uint64_t kFoldSess[] = {
    0,
    sess_bits({SessionId::A}),
    sess_bits({SessionId::Inner230}),
    sess_bits({SessionId::Hk, SessionId::Tw, SessionId::Kr, SessionId::Au, SessionId::In, SessionId::Id}),
    sess_bits({SessionId::Eu, SessionId::Ld}),
    sess_bits({SessionId::Us, SessionId::Br}),
};
static_assert(kSessionCount <= 64 && std::size(kFoldSess) == static_cast<size_t>(Clock24::Fold::US) + 1);
} // namespace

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
    node(b, wall_abs(D, slot_label(0)));
    if (k == days.size())
      break;
    node(b + kAmSlots - 1, wall_abs(D, slot_label(kAmSlots - 1)));
    node(b + kAmSlots, wall_abs(D, slot_label(kAmSlots)));
    node(b + kSlots - 1, wall_abs(D, slot_label(kSlots - 1)));
    // 显示轴: 本日 (p 15:00, D 15:00] 只铺所折叠各时段之并 (休不算, 隔不过 kBridge 分的连成一片; 各片按时长分宽), 其余压成 0 宽
    if (const uint64_t on = kFoldSess[static_cast<size_t>(fold)]) {
      constexpr double kEps = 1e-3, kBridge = 30;
      const double lo = wall_abs(p, kCloseMin) + 0.5, hi = wall_abs(D, kCloseMin) + 0.5;
      std::vector<std::pair<double, double>> iv, segs; // 墙钟段 / 连成片后 (升序, 落在本日之内)
      for (int s = 0; s < kSessionCount; ++s)
        if (on >> s & 1)
          session_each(static_cast<SessionId>(s), lo, hi, false, [&](const SessSeg &g, double a, double z, int) {
            if (g.kind != SessKind::Rest)
              iv.emplace_back(std::max(a, lo), std::min(z, hi));
          });
      std::ranges::sort(iv);
      for (const auto &[a, z] : iv)
        if (!segs.empty() && a <= segs.back().second + kBridge)
          segs.back().second = std::max(segs.back().second, z);
        else
          segs.emplace_back(a, z);
      double len = 0;
      for (const auto &[a, z] : segs)
        len += z - a;
      assert(len > 0 && "24h 轴: 折叠的时段在本日无段");
      double at = b - 0.5;
      for (const auto &[a, z] : segs) {
        u.push_back(at + kEps), e.push_back(std::max(e.back() + kEps, a));
        at += (z - a) / len * kSlots;
        u.push_back(at - kEps), e.push_back(std::min(hi - kEps, z));
      }
    }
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
  const ForeignClock *h = src.past.foreign.get();
  const Strip *s = src.now.foreign.get();
  std::vector<double> w, c; // 墙钟 w0 往前 kStaleDays 日起的收盘点: 历史 (今天之前) + 今天
  std::vector<uint8_t> g;
  const double from = w0 - static_cast<double>(kStaleDays) * kMinutes;
  const double cut = s ? wall_abs(s->date, 0) : HUGE_VAL;
  if (h)
    for (auto it = std::ranges::lower_bound(h->t, from); it != h->t.end() && *it <= cut; ++it)
      w.push_back(*it), c.push_back(h->c[static_cast<size_t>(it - h->t.begin())]), g.push_back(h->idle[static_cast<size_t>(it - h->t.begin())]);
  if (s)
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
    gx.insert(gx.end(), {x[a], x[j], x[j]}), gy.insert(gy.end(), {y[a], y[j], kNaN});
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
        cx.push_back(cx.back()), cy.push_back(kNaN);
      cx.push_back(x[j - 1]), cy.push_back(y[j - 1]);
    }
    cx.push_back(x[j]), cy.push_back(y[j]), last = j;
  }
  if (cx.empty() && x.size() == 1) // 只一点: 照留 (画点)
    cx.push_back(x[0]), cy.push_back(y[0]);
}

void foreign_today(size_t k, misc::Ymd done, float close, const ForeignView &v, double to, Day &out) {
  const AxisId x = kForeignDefs[k].axis;
  misc::Ymd D = misc::add_days(done, 1);
  while (!axis_trades(x, D))
    D = misc::add_days(D, 1);
  if (axis_open(x, D) >= to) {
    out = Day{};
    return;
  }
  float c = close;
  if (c <= 0.f)
    c = back_price(v, k, wall_of(axis_open(x, D)));
  if (c <= 0.f)
    c = v.ref[k] > 0 ? static_cast<float>(foreign_conv(k, v.ref[k])) : 0.f;
  foreign_day(k, D, [&](misc::Ymd d) { return v.day(d); }, to, c, out);
  out.prev = done;
}

} // namespace GUI::Quote
