#include "gui/quote/Foreign.hpp"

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
namespace {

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

// 交易日 [head, 各品种 done] 逐日合本轴的日, 无根的日不收; 窗全早于 fixed 的日一次即入 cache; 与 was 同值的品种沿用其指针
std::shared_ptr<const Tape> tape_of(misc::Ymd head, const std::array<misc::Ymd, kForeigns> &done, const RawOf &raw, misc::Ymd fixed, const Tape *was,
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
    std::shared_ptr<const Series> s;
    if (!se[k]->daily.empty()) {
      se[k]->through = done[k];
      const std::shared_ptr<const Series> o = was ? was->list[k] : nullptr;
      s = o && same_series(*o, *se[k]) ? o : std::move(se[k]);
    }
    t->keys.push_back(static_cast<uint32_t>(k));
    t->list.push_back(std::move(s));
  }
  return t;
}

// 自然日 [head, end) 的 24h 收盘序列 (head 0 = 空): 原根全收, 插值的每 kLerpStep 分一点; 早于 fixed 的日一次即入 cache; 与 was 同值的品种沿用其指针
std::shared_ptr<const ForeignClocks> clock_of(misc::Ymd head, misc::Ymd end, const RawOf &raw, misc::Ymd fixed, const ForeignClocks *was,
                                              std::map<misc::Ymd, std::shared_ptr<const ForeignClocks>> &cache, Progress &pg) {
  std::array<ForeignClock, kForeigns> all;
  for (misc::Ymd d = head; head && d < end; d = misc::add_days(d, 1), pg.publish(1)) {
    std::shared_ptr<const ForeignClocks> day;
    if (const auto it = cache.find(d); it != cache.end()) {
      day = it->second;
    } else {
      auto x = std::make_shared<ForeignClocks>();
      const uint32_t base = static_cast<uint32_t>(wall_abs(d, 0));
      if (const RawDay *r = raw(d))
        for (size_t k = 0; k < kForeigns; ++k)
          if (const Strip *s = r->s[k].get()) {
            ForeignClock c;
            for (int i = 0; i < kMinutes; ++i) {
              const size_t q = static_cast<size_t>(i);
              const bool edge = (q > 0 && s->idle[q] != s->idle[q - 1]) || (q + 1 < kMinutes && s->idle[q] != s->idle[q + 1]); // 休市段的两端
              if (s->has[q] && (s->exact[q] || (i + 1) % kLerpStep == 0 || edge))
                c.t.push_back(base + static_cast<uint32_t>(i) + 1), c.c.push_back(s->bar[q].close), c.idle.push_back(s->idle[q]);
            }
            if (!c.t.empty())
              x->s[k] = std::make_shared<const ForeignClock>(std::move(c));
          }
      if (d < fixed)
        cache[d] = x;
      day = std::move(x);
    }
    for (size_t k = 0; k < kForeigns; ++k)
      if (const ForeignClock *c = day->s[k].get()) {
        ForeignClock &o = all[k];
        o.t.insert(o.t.end(), c->t.begin(), c->t.end());
        o.c.insert(o.c.end(), c->c.begin(), c->c.end());
        o.idle.insert(o.idle.end(), c->idle.begin(), c->idle.end());
      }
  }
  auto out = std::make_shared<ForeignClocks>();
  for (size_t k = 0; k < kForeigns; ++k)
    if (!all[k].t.empty()) {
      const std::shared_ptr<const ForeignClock> o = was ? was->s[k] : nullptr;
      out->s[k] = o && *o == all[k] ? o : std::make_shared<const ForeignClock>(std::move(all[k]));
    }
  return out;
}

} // namespace

Derived<ForeignIn, ForeignClocks> foreign_history(const ForeignIn &in, const Derived<ForeignIn, ForeignClocks> &was, ForeignCache &cache, Progress &pg) {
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
  return {in, tape_of(head, in.done, raw, fixed, was.tape.get(), cache.days, pg), clock_of(head, fv.days.back().date, raw, fixed, was.extra.get(), cache.nights, pg)};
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
    node(b, wall_abs(D, 9 * 60 + 31));
    if (k == days.size())
      break;
    node(b + 119, wall_abs(D, 11 * 60 + 30));
    node(b + 120, wall_abs(D, 13 * 60 + 1));
    node(b + kSlots - 1, wall_abs(D, kCloseMin));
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
