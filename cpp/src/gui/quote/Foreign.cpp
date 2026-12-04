#include "gui/quote/Foreign.hpp"

#include "disk/Disk.hpp"
#include "misc/mapped.hpp"

#include <algorithm>
#include <cassert>
#include <cfloat>
#include <cmath>
#include <cstring>
#include <ctime>
#include <map>
#include <set>
#include <string_view>

namespace GUI::Quote {

namespace {

// 盘上件 = misc::Grid<FileRec, CodeRec, SlotRec>: n 行 (品种码) + days × n × kMinutes 格 (槽 = 原子条目)
constexpr uint32_t kMagic = 0x32465651; // "QVF2"
struct FileRec {
  uint32_t magic;
  misc::Ymd first; // 首日
  uint32_t days, n;
};
struct CodeRec {
  char code[16];
};
struct SlotRec {
  RawBar bar;
  uint8_t has, exact, busy;
};
static_assert(std::ranges::all_of(kForeignDefs, [](const ForeignDef &d) { return std::string_view(d.code).size() < sizeof(CodeRec::code); }), "外盘: 品种码超长");

using Layout = misc::Grid<FileRec, CodeRec, SlotRec>;
Layout layout(size_t days, size_t n) { return {n, days * n * kMinutes}; }
size_t cell_of(size_t n, int day, size_t k, int i) { return (static_cast<size_t>(day) * n + k) * kMinutes + static_cast<size_t>(i); }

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

} // namespace

std::string foreign_sym(size_t k) {
  assert(k < kForeigns);
  const ForeignDef &d = kForeignDefs[k];
  return std::string(d.api == Api::Global ? "hf_" : d.api == Api::Inner ? "nf_"
                                                                        : "znb_") +
         d.code;
}

// ---------------------------------------------------------------------------
// 墙钟
// ---------------------------------------------------------------------------
Wall wall_at(std::time_t t) {
  const misc::Local l = misc::local_at(t);
  return {l.date, l.sec / 60};
}

Wall wall_now() { return wall_at(std::time(nullptr)); }

Wall wall_label(misc::Ymd d, int minute) {
  assert(minute >= 0 && minute <= kMinutes);
  return minute == 0 ? Wall{misc::add_days(d, -1), kMinutes - 1} : Wall{d, minute - 1};
}

Wall wall_next(Wall w) { return w.i + 1 < kMinutes ? Wall{w.date, w.i + 1} : Wall{misc::add_days(w.date, 1), 0}; }
Wall wall_prev(Wall w) { return w.i > 0 ? Wall{w.date, w.i - 1} : Wall{misc::add_days(w.date, -1), kMinutes - 1}; }

long wall_minutes(Wall a, Wall b) { return (misc::to_days(b.date) - misc::to_days(a.date)).count() * kMinutes + (b.i - a.i); }

const RawDay *ForeignView::day(misc::Ymd d) const {
  const auto it = std::ranges::lower_bound(days, d, {}, &RawDay::date);
  return it != days.end() && it->date == d ? &*it : nullptr;
}

const Strip *ForeignView::strip(size_t k, misc::Ymd d) const {
  const RawDay *r = day(d);
  return r ? r->s[k].get() : nullptr;
}

// ---------------------------------------------------------------------------
// 盘上件
// ---------------------------------------------------------------------------
size_t foreign_bytes(int days) { return layout(static_cast<size_t>(days), kForeigns).bytes(); }

void foreign_layout(std::byte *m, misc::Ymd first, int days) {
  const Layout g = layout(static_cast<size_t>(days), kForeigns);
  Layout::head(m) = {kMagic, first, static_cast<uint32_t>(days), static_cast<uint32_t>(kForeigns)};
  for (size_t k = 0; k < kForeigns; ++k) {
    CodeRec &c = g.row(m, k);
    c = {};
    std::memcpy(c.code, kForeignDefs[k].code, std::string_view(kForeignDefs[k].code).size());
  }
}

void foreign_put(std::byte *m, int days, int day, size_t k, int i, const Strip &s) {
  assert(day >= 0 && day < days && k < kForeigns && i >= 0 && i < kMinutes);
  const size_t j = static_cast<size_t>(i);
  misc::store(layout(static_cast<size_t>(days), kForeigns).cell(m, cell_of(kForeigns, day, k, i)),
              SlotRec{s.bar[j], static_cast<uint8_t>(s.has[j]), static_cast<uint8_t>(s.exact[j]), 0});
}

std::vector<RawDay> foreign_read(const std::string &blob) {
  if (blob.size() < sizeof(FileRec))
    return {};
  const FileRec f = misc::load<FileRec>(blob, 0);
  if (f.magic != kMagic)
    return {};
  const Layout g = layout(f.days, f.n);
  assert(blob.size() == g.bytes() && "外盘缓存: 文件长度与日数 / 品种数不符");
  std::vector<int> at(f.n, -1); // 文件里的品种 → 本次品种表 (表外 = −1)
  for (uint32_t j = 0; j < f.n; ++j) {
    const CodeRec c = misc::load<CodeRec>(blob, g.row_at(j));
    const std::string_view code(c.code, strnlen(c.code, sizeof(c.code)));
    for (size_t k = 0; k < kForeigns; ++k)
      if (code == kForeignDefs[k].code)
        at[j] = static_cast<int>(k);
  }
  std::vector<RawDay> out(f.days);
  for (uint32_t d = 0; d < f.days; ++d) {
    RawDay &r = out[d];
    r.date = misc::add_days(f.first, static_cast<int>(d));
    for (uint32_t j = 0; j < f.n; ++j) {
      if (at[j] < 0)
        continue;
      auto s = std::make_shared<Strip>();
      for (int i = 0; i < kMinutes; ++i) {
        const SlotRec x = misc::load<SlotRec>(blob, g.cell_at(cell_of(f.n, static_cast<int>(d), j, i)));
        if (x.busy)
          continue;
        const size_t q = static_cast<size_t>(i);
        s->has[q] = x.has, s->exact[q] = x.exact;
        s->bar[q] = x.bar;
      }
      if ((s->has | s->exact).any())
        r.s[static_cast<size_t>(at[j])] = std::move(s);
    }
  }
  return out;
}

std::string foreign_blob(const RawDay &d) {
  std::string out(foreign_bytes(1), '\0');
  std::byte *m = reinterpret_cast<std::byte *>(out.data());
  foreign_layout(m, d.date, 1);
  for (size_t k = 0; k < kForeigns; ++k)
    if (const Strip *s = d.s[k].get())
      for (int i = 0; i < kMinutes; ++i)
        foreign_put(m, 1, 0, k, i, *s);
  return out;
}

// ---------------------------------------------------------------------------
// A 股钟投影
// ---------------------------------------------------------------------------
void project(size_t k, misc::Ymd P, misc::Ymd D, const RawOf &raw, Wall to, float &c, Day &out) {
  const Wall start{P, kCloseMin}, end{D, kCloseMin};
  assert(P < D && start < to);
  out = Day{};
  Bars &b = out.bars;
  b.has.reset(), b.hole.reset(), b.guess.reset();
  b.net.fill(0);
  const float ref = c;
  float hi = -FLT_MAX, lo = FLT_MAX;
  for (misc::Ymd d = P; d <= to.date; d = misc::add_days(d, 1)) {
    const RawDay *r = raw(d);
    const Strip *s = r ? r->s[k].get() : nullptr;
    if (!s && (d != D || c <= 0)) // 无根且不出槽: 末价不变
      continue;
    const int i0 = d == P ? kCloseMin : 0, i1 = d == to.date ? to.i : kMinutes;
    for (int i = i0; i < i1; ++i) {
      const float open = c;
      const RawBar *x = s && s->has[static_cast<size_t>(i)] ? &s->bar[static_cast<size_t>(i)] : nullptr;
      if (x) {
        c = x->close;
        hi = std::max(hi, x->high), lo = std::min(lo, x->low);
      }
      const int sl = d == D ? label_slot(i + 1) : -1;
      if (sl < 0 || c <= 0)
        continue;
      const float o = open > 0 ? open : c;
      b.cell[static_cast<size_t>(sl)] = cell(o, std::max({o, c, x ? x->high : c}), std::min({o, c, x ? x->low : c}), c, 0);
      b.has.set(static_cast<size_t>(sl));
    }
  }
  if (c <= 0)
    return;
  if (end < to) { // 当日过了 D 15:00: 末槽收 = 此刻的价
    Cell &e = b.cell[kSlots - 1];
    if (!b.has[kSlots - 1])
      e = cell(c, c, c, c, 0), b.has.set(kSlots - 1);
    e.close = c, e.high = std::max(e.high, c), e.low = std::min(e.low, c);
  }
  size_t f = 0;
  while (f < static_cast<size_t>(kSlots) && !b.has[f])
    ++f;
  const float open = f < static_cast<size_t>(kSlots) ? b.cell[f].open : c;
  if (hi < lo)
    hi = lo = c;
  out.candle = {cell(open, std::max({hi, c, open}), std::min({lo, c, open}), c, 0), D, ref, {}};
}

// ---------------------------------------------------------------------------
// 全史
// ---------------------------------------------------------------------------
namespace {

// 品种 k 在北京时刻 w 的日 K 价 = 收盘时刻 (date, ForeignDef::close) 不晚于 w 的末根的收; 无 = 0
float daily_price(const ForeignView &v, size_t k, Wall w) {
  if (!v.daily[k])
    return 0.f;
  const std::vector<DayK> &d = *v.daily[k];
  const double t = wall_abs(w.date, w.i);
  const auto it = std::ranges::upper_bound(d, t, {}, [&](const DayK &x) { return wall_abs(x.date, kForeignDefs[k].close); });
  return it == d.begin() ? 0.f : std::prev(it)->close;
}
// 品种 k 在墙钟 t 的日 K 插值价: 前后两根日 K 的收 (各在其收盘时刻 ForeignDef::close) 之间线性; t 不在两根之间 = 0
float daily_lerp(const ForeignView &v, size_t k, double t) {
  if (!v.daily[k])
    return 0.f;
  const std::vector<DayK> &d = *v.daily[k];
  const auto at = [&](const DayK &x) { return wall_abs(x.date, kForeignDefs[k].close); };
  const auto it = std::ranges::upper_bound(d, t, {}, at);
  if (it == d.begin() || it == d.end())
    return 0.f;
  const DayK &a = *std::prev(it), &b = *it;
  return a.close + (b.close - a.close) * static_cast<float>((t - at(a)) / (at(b) - at(a)));
}
// 品种 k 在北京时刻 w 的日 K 价 (24h 收盘序列同一口径): 两根日 K 之间 = 插值 (daily_lerp), 末根之后 = 末根的收 (daily_price)
float daily_at(const ForeignView &v, size_t k, Wall w) {
  const float p = daily_lerp(v, k, wall_abs(w.date, w.i));
  return p > 0 ? p : daily_price(v, k, w);
}
// 只有日 K 的日 (段内无原始根): P 15:00 的价 ref → D 15:00 的价 close 逐槽线性插值 (两价同 = 持平)
void interp(misc::Ymd D, float ref, float close, Day &out) {
  out = Day{};
  Bars &b = out.bars;
  b.has.reset(), b.hole.reset(), b.guess.reset();
  b.net.fill(0);
  const auto at = [&](int j) { return ref + (close - ref) * static_cast<float>(j) / static_cast<float>(kSlots); };
  for (int j = 0; j < kSlots; ++j) {
    const float o = at(j), c = at(j + 1);
    b.cell[static_cast<size_t>(j)] = cell(o, std::max(o, c), std::min(o, c), c, 0);
  }
  b.has.set();
  out.candle = {cell(ref, std::max(ref, close), std::min(ref, close), close, 0), D, ref, {}};
}

// 日脊段 dates 上逐日投影 (首日的前一交易日 before): 段 (P 15:00, D 15:00] 有原始根 → 按根 (project), 否则按日 K 插值 (interp); 无价的日不收;
//   早于 fixed 的日一次即入 cache
std::shared_ptr<const Tape> tape_of(const std::vector<misc::Ymd> &dates, misc::Ymd before, const RawOf &raw, const ForeignView &fv, misc::Ymd fixed,
                                    std::map<misc::Ymd, std::shared_ptr<const ForeignCache::Done>> &cache) {
  std::array<std::shared_ptr<Series>, kForeigns> se;
  for (std::shared_ptr<Series> &s : se)
    s = std::make_shared<Series>(), s->minute = true;
  std::array<float, kForeigns> c{};
  for (size_t i = 0; i < dates.size(); ++i) {
    const misc::Ymd D = dates[i], P = i ? dates[i - 1] : before;
    std::shared_ptr<const ForeignCache::Done> got;
    if (const auto it = cache.find(D); it != cache.end() && it->second->prev == P) {
      got = it->second;
    } else {
      auto a = std::make_shared<ForeignCache::Done>();
      a->prev = P;
      std::array<Day, kForeigns> ys;
      for (size_t k = 0; k < kForeigns; ++k) {
        bool has_raw = false;
        for (misc::Ymd d = P; d <= D && !has_raw; d = misc::add_days(d, 1))
          has_raw = raw(d) && raw(d)->s[k];
        float ck = c[k];
        if (has_raw) {
          project(k, P, D, raw, {D, kCloseMin}, ck, ys[k]);
        } else if (const float e = daily_at(fv, k, {D, kCloseMin}); e > 0) {
          const float ref = ck > 0 ? ck : daily_at(fv, k, {P, kCloseMin});
          if (ref > 0)
            interp(D, ref, e, ys[k]), ck = e;
        }
        a->one[k].close = ck;
        a->one[k].candle = ys[k].candle;
      }
      a->packs.reserve(kForeigns); // 之后只 emplace 至多 kForeigns 个: 不搬家
      for (size_t k = 0; k < kForeigns; ++k)
        if (ForeignCache::One &o = a->one[k]; o.candle.date) {
          o.m = static_cast<int>(a->packs.size());
          a->packs.emplace_back();
          o.k = pack(ys[k].bars, ys[k].bars.net, false, a->packs.back());
        }
      if (D < fixed)
        cache[D] = a;
      got = std::move(a);
    }
    for (size_t k = 0; k < kForeigns; ++k) {
      const ForeignCache::One &o = got->one[k];
      c[k] = o.close;
      if (!o.candle.date)
        continue;
      Series &s = *se[k];
      s.daily.push_back(o.candle);
      s.adj.push_back(1.0);
      s.mins.push_back({&got->packs[static_cast<size_t>(o.m)], o.k, 1.0});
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

constexpr int kLerpStep = 15; // 日 K 插值进 24h 收盘序列的点距 [分] (< kHoldGap: 点间不补持平, 连成斜线)

// 自然日 [head, end) 的 24h 收盘序列 (head 0 = 空): 有原始根的日 = 原始根, 否则 = 日 K 插值 (每 kLerpStep 分一点); 早于 fixed 的日一次即入 cache
std::shared_ptr<const ForeignClock> clock_of(misc::Ymd head, misc::Ymd end, const RawOf &raw, const ForeignView &fv, misc::Ymd fixed,
                                             std::map<misc::Ymd, std::shared_ptr<const ForeignClock>> &cache) {
  auto out = std::make_shared<ForeignClock>();
  for (misc::Ymd d = head; head && d < end; d = misc::add_days(d, 1)) {
    std::shared_ptr<const ForeignClock> day;
    if (const auto it = cache.find(d); it != cache.end()) {
      day = it->second;
    } else {
      auto x = std::make_shared<ForeignClock>();
      const uint32_t base = static_cast<uint32_t>(wall_abs(d, 0));
      const RawDay *r = raw(d);
      for (size_t k = 0; k < kForeigns; ++k)
        if (const Strip *s = r ? r->s[k].get() : nullptr) {
          for (int i = 0; i < kMinutes; ++i)
            if (s->has[static_cast<size_t>(i)])
              x->t[k].push_back(base + static_cast<uint32_t>(i) + 1), x->c[k].push_back(s->bar[static_cast<size_t>(i)].close);
        } else {
          for (int i = kLerpStep; i <= kMinutes; i += kLerpStep)
            if (const float p = daily_lerp(fv, k, base + static_cast<double>(i)); p > 0)
              x->t[k].push_back(base + static_cast<uint32_t>(i)), x->c[k].push_back(p);
        }
      if (d < fixed)
        cache[d] = x;
      day = std::move(x);
    }
    for (size_t k = 0; k < kForeigns; ++k) {
      out->t[k].insert(out->t[k].end(), day->t[k].begin(), day->t[k].end());
      out->c[k].insert(out->c[k].end(), day->c[k].begin(), day->c[k].end());
    }
  }
  return out;
}

} // namespace

Derived<ForeignIn, ForeignClock> foreign_history(const ForeignIn &in, const std::vector<misc::Ymd> &dates, ForeignCache &cache) {
  const ForeignView &fv = *in.raw;
  std::set<misc::Ymd> archived; // 往日归档的日
  for (const disk::Key &k : disk::list(disk::ForeignDay))
    archived.insert(k.date);
  const misc::Ymd fixed = fv.days.front().date;               // 近日窗之前的原始根不再变
  misc::Ymd first = archived.empty() ? 0 : *archived.begin(); // 首个有原始根的日
  for (const RawDay &r : fv.days)
    if (std::ranges::any_of(r.s, [](const auto &s) { return s != nullptr; })) {
      first = first ? std::min(first, r.date) : r.date;
      break;
    }
  misc::Ymd head = first; // 首个有价的日 (原始根 / 日 K)
  for (const auto &d : fv.daily)
    if (d && !d->empty())
      head = head ? std::min(head, d->front().date) : d->front().date;
  if (cache.daily != fv.daily)
    cache.days.clear(), cache.nights.clear(), cache.daily = fv.daily;
  std::map<misc::Ymd, RawDay> read; // 本趟读过的归档 (日升序用, 只留末几份)
  const RawOf raw = [&](misc::Ymd d) -> const RawDay * {
    if (d >= fixed)
      return fv.day(d);
    if (!archived.contains(d))
      return nullptr;
    auto it = read.find(d);
    if (it == read.end()) {
      std::vector<RawDay> got = foreign_read(disk::read(disk::ForeignDay, {.date = d}));
      assert(got.size() == 1 && got[0].date == d && "外盘归档: 头与文件名不符");
      it = read.emplace(d, std::move(got[0])).first;
      while (read.size() > 4)
        read.erase(read.begin());
    }
    return &it->second;
  };
  // 投影自首个有价的日起 (之前的日无价; 首日的前一交易日取日脊上的)
  const auto at = head ? std::ranges::lower_bound(dates, head) : dates.end();
  const size_t i0 = std::max<size_t>(static_cast<size_t>(at - dates.begin()), 1);
  const std::vector<misc::Ymd> span = i0 < dates.size() ? std::vector<misc::Ymd>(dates.begin() + static_cast<ptrdiff_t>(i0), dates.end()) : std::vector<misc::Ymd>{};
  return {in, tape_of(span, i0 < dates.size() ? dates[i0 - 1] : 0, raw, fv, fixed, cache.days), clock_of(head, fv.days.back().date, raw, fv, fixed, cache.nights)};
}

void foreign_points(size_t k, const ForeignClock *h, const ForeignView *v, double w0, double w1, std::vector<double> &w, std::vector<double> &c) {
  const misc::Ymd today = v ? v->days.back().date : 0;
  const double cut = v ? wall_abs(today, 0) : HUGE_VAL; // 今天起取近日窗
  if (h) {
    const std::vector<uint32_t> &t = h->t[k];
    for (auto it = std::ranges::lower_bound(t, w0); it != t.end() && *it <= w1 && *it <= cut; ++it)
      w.push_back(*it), c.push_back(h->c[k][static_cast<size_t>(it - t.begin())]);
  }
  if (const Strip *s = v ? v->strip(k, today) : nullptr)
    for (int i = 0; i < kMinutes; ++i)
      if (const double x = cut + i + 1; s->has[static_cast<size_t>(i)] && x >= w0 && x <= w1)
        w.push_back(x), c.push_back(s->bar[static_cast<size_t>(i)].close);
}

Clock24::Clock24(std::span<const misc::Ymd> days) {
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

std::vector<std::pair<double, size_t>> hold24(const Clock24 &ck, std::span<const double> x, std::span<const double> y) {
  assert(x.size() == y.size());
  std::vector<std::pair<double, size_t>> o;
  o.reserve(x.size());
  for (size_t j = 0; j < x.size(); ++j) {
    if (j > 0 && std::isfinite(y[j - 1]) && std::isfinite(y[j]))
      if (const double b = ck.wall(x[j]); b - ck.wall(x[j - 1]) > kHoldGap)
        o.emplace_back(ck.axis(b - 1), j - 1);
    o.emplace_back(x[j], j);
  }
  return o;
}

std::shared_ptr<const Days> foreign_today(const ForeignView &v, misc::Ymd D, misc::Ymd P, const Tape *hist, Wall now) {
  auto out = std::make_shared<Days>(kForeigns);
  const RawOf raw = [&](misc::Ymd d) { return v.day(d); };
  const Wall to = wall_next(now);
  if (!(Wall{P, kCloseMin} < to))
    return out;
  for (size_t k = 0; k < kForeigns; ++k) {
    float c = 0.f;
    if (const Series *s = hist ? hist->line(static_cast<uint32_t>(k)) : nullptr; s && s->daily.back().date == P)
      c = s->daily.back().close;
    if (c <= 0.f)
      c = back_price(v, k, {P, kCloseMin});
    if (c <= 0.f)
      c = v.ref[k];
    Day y;
    project(k, P, D, raw, to, c, y);
    if (y.candle.date)
      (*out)[k] = std::make_shared<const Day>(std::move(y));
  }
  return out;
}

} // namespace GUI::Quote
