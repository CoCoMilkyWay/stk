#include "gui/quote/Foreign.hpp"

#include "misc/mapped.hpp"

#include <algorithm>
#include <cassert>
#include <cfloat>
#include <cstring>
#include <ctime>
#include <string_view>

namespace GUI::Quote {

namespace {

// 盘上件 = FileRec + n × CodeRec + days × n × kMinutes × SlotRec (定长, 本机字节序; 槽 = 原子条目)
constexpr uint32_t kMagic = 0x58465651; // "QVFX"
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
  uint8_t has, exact, coarse, busy;
};
static_assert(std::ranges::all_of(kForeignDefs, [](const ForeignDef &d) { return std::string_view(d.code).size() < sizeof(CodeRec::code); }), "外盘: 品种码超长");

size_t bytes_of(size_t days, size_t n) { return sizeof(FileRec) + n * sizeof(CodeRec) + days * n * kMinutes * sizeof(SlotRec); }
size_t slot_off(size_t n, int day, size_t k, int i) {
  return sizeof(FileRec) + n * sizeof(CodeRec) + ((static_cast<size_t>(day) * n + k) * kMinutes + static_cast<size_t>(i)) * sizeof(SlotRec);
}

template <class R>
R read_at(const std::string &blob, size_t off) {
  R r;
  std::memcpy(&r, blob.data() + off, sizeof(r));
  return r;
}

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
  return std::string(d.feed == Feed::Global ? "hf_" : d.feed == Feed::Inner ? "nf_"
                                                                            : "znb_") +
         d.code;
}

// ---------------------------------------------------------------------------
// 墙钟
// ---------------------------------------------------------------------------
Wall wall_at(std::time_t t) {
  std::tm tm{};
  localtime_r(&t, &tm);
  return {(tm.tm_year + 1900) * 10000 + (tm.tm_mon + 1) * 100 + tm.tm_mday, tm.tm_hour * 60 + tm.tm_min};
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
size_t foreign_bytes(int days) { return bytes_of(static_cast<size_t>(days), kForeigns); }

void foreign_layout(std::byte *m, misc::Ymd first, int days) {
  const FileRec f{kMagic, first, static_cast<uint32_t>(days), static_cast<uint32_t>(kForeigns)};
  std::memcpy(m, &f, sizeof(f));
  for (size_t k = 0; k < kForeigns; ++k) {
    CodeRec c{};
    std::memcpy(c.code, kForeignDefs[k].code, std::string_view(kForeignDefs[k].code).size());
    std::memcpy(m + sizeof(FileRec) + k * sizeof(CodeRec), &c, sizeof(c));
  }
}

void foreign_put(std::byte *m, int days, int day, size_t k, int i, const Strip &s) {
  assert(day >= 0 && day < days && k < kForeigns && i >= 0 && i < kMinutes);
  const size_t j = static_cast<size_t>(i);
  misc::store(*reinterpret_cast<SlotRec *>(m + slot_off(kForeigns, day, k, i)),
              SlotRec{s.bar[j], static_cast<uint8_t>(s.has[j]), static_cast<uint8_t>(s.exact[j]), static_cast<uint8_t>(s.coarse[j]), 0});
}

std::vector<RawDay> foreign_read(const std::string &blob) {
  if (blob.size() < sizeof(FileRec))
    return {};
  const FileRec f = read_at<FileRec>(blob, 0);
  if (f.magic != kMagic)
    return {};
  assert(blob.size() == bytes_of(f.days, f.n) && "外盘缓存: 文件长度与日数 / 品种数不符");
  std::vector<int> at(f.n, -1); // 文件里的品种 → 本次品种表 (表外 = −1)
  for (uint32_t j = 0; j < f.n; ++j) {
    const CodeRec c = read_at<CodeRec>(blob, sizeof(FileRec) + j * sizeof(CodeRec));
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
        const SlotRec x = read_at<SlotRec>(blob, slot_off(f.n, static_cast<int>(d), j, i));
        if (x.busy)
          continue;
        const size_t q = static_cast<size_t>(i);
        s->has[q] = x.has, s->exact[q] = x.exact, s->coarse[q] = x.coarse;
        s->bar[q] = x.bar;
      }
      if ((s->has | s->exact | s->coarse).any())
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

std::shared_ptr<const Tape> foreign_tape(const std::vector<misc::Ymd> &dates, misc::Ymd before, const RawOf &raw, misc::Ymd fixed, ForeignCache &cache) {
  std::array<std::shared_ptr<Series>, kForeigns> se;
  for (std::shared_ptr<Series> &s : se)
    s = std::make_shared<Series>(), s->minute = true;
  std::array<float, kForeigns> c{};
  for (size_t i = 0; i < dates.size(); ++i) {
    const misc::Ymd D = dates[i], P = i ? dates[i - 1] : before;
    std::shared_ptr<const ForeignCache::Done> got;
    if (const auto it = cache.days.find(D); it != cache.days.end() && it->second->prev == P) {
      got = it->second;
    } else {
      auto a = std::make_shared<ForeignCache::Done>();
      a->prev = P;
      std::array<Day, kForeigns> ys;
      for (size_t k = 0; k < kForeigns; ++k) {
        float ck = c[k];
        project(k, P, D, raw, {D, kCloseMin}, ck, ys[k]);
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
        cache.days[D] = a;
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
    Day y;
    project(k, P, D, raw, to, c, y);
    if (y.candle.date)
      (*out)[k] = std::make_shared<const Day>(std::move(y));
  }
  return out;
}

} // namespace GUI::Quote
