#include "features/engine/pool/Select.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "features/engine/store/read/Catalog.hpp"

#include "data/engine/fund/Derive.hpp"
#include "lib/factor/stat/book/Book.hpp"
#include "lib/math/order/Ord.hpp"
#include "lib/math/order/Rank.hpp"

#include "features/engine/schema/MetaCol.hpp" // metacol::lab_ok (标签有效判据, 与评估装载同一份)
#include "features/engine/store/read/Reader.hpp"
#include "lib/base/thread/Epoch.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cmath>
#include <limits>
#include <memory>
#include <mutex>
#include <ranges>
#include <utility>

namespace features::pool {

namespace {

constexpr float kNaN = std::numeric_limits<float>::quiet_NaN();

// 进程级成品 (原料带 / 选股表): 每进程代一份, 代内增量补
template <class T>
struct Shelf {
  std::mutex mu;
  std::shared_ptr<const T> cur;
};

// 切片列、类号进位与 covers 退位共用同一维序。
constexpr auto kDayTail = [] {
  std::array<ColDef, kDayCols - kColPre> cols{{{"pre_close"}, {"total_shares"}, {"ind_l1"}, {"list_age"}, {"delist_age"}, {"flt_susp"}}};
  size_t i = kColSlice - kColPre;
  for (int d = kDimSt; d < kDims; ++d)
    if (kDimDefs[d].kind == kKindPart)
      cols[i++] = {kDimDefs[d].col};
    else
      for (const FilterDef &f : kFilterDefs)
        cols[i++] = {f.col};
  cols[i++] = {"cs_valid"};
  cols[i++] = {"lb_t1"};
  cols[i++] = {"lb_nom_t1"};
  cols[i++] = {"lb_entry_ok"};
  return cols;
}();

template <class Read>
uint16_t class_of(const Read &v) {
  size_t id = 0, col = kColSlice;
  for (int k = 0; k < kSlices; ++k) {
    const DimDef &d = kDimDefs[kDimSt + k];
    const size_t radix = slice_radix(k);
    size_t digit = 0;
    if (d.kind == kKindFilter) {
      for (int i = 0; i < kFilters; ++i) {
        const float x = v(col++);
        const bool drop = kFilterDefs[i].drop == Drop::Flag ? x > 0.5f : !(x > 0.0f);
        digit |= static_cast<size_t>(drop) << i;
      }
    } else {
      const float x = v(col++);
      const float y = d.part == Partition::Flag ? static_cast<float>(x > 0.5f) : d.part == Partition::OneBased ? x - 1
                                                                                                               : x;
      if (!(y >= 0 && y < static_cast<float>(radix)))
        return kOut;
      digit = static_cast<size_t>(y);
    }
    id = id * radix + digit;
  }
  return static_cast<uint16_t>(id);
}

float key_of(KeyOp op, float x, float y, float cap) {
  switch (op) {
  case KeyOp::None:
    return kNaN;
  case KeyOp::Raw:
    return x;
  case KeyOp::Size:
    return x > 0 && y > 0 ? x * y : kNaN;
  case KeyOp::PerCap:
    return cap > 0 ? x / cap : kNaN;
  case KeyOp::Ratio:
    return y > 0 ? x / y : kNaN;
  }
  assert(false);
  return kNaN;
}

// 一组风格的键列 (同列只读一次)
struct KeyCols {
  std::vector<size_t> cols;   // 库列下标 (空 = 都只用原料带)
  size_t at[kStyles][2] = {}; // [风格][键列] 在 cols 里的位置
  void add(Style st) {
    for (int j = 0; j < 2; ++j)
      if (const char *c = kStyleDefs[st].col[j]) {
        const size_t k = level_col(TierId::Bar, L_1day, c, ts::TfId::None);
        at[st][j] = static_cast<size_t>(std::ranges::find(cols, k) - cols.begin());
        if (at[st][j] == cols.size())
          cols.push_back(k);
      }
  }
  // 风格 st 一行的键 [A] ← dc (cols 那天的读) + 该行收盘总市值 mc
  void row(Style st, const store::Reader::DayColumns &dc, const float *mc, size_t A, float *key) const {
    const StyleDef &k = kStyleDefs[st];
    for (size_t a = 0; a < A; ++a)
      key[a] = key_of(k.op, k.col[0] ? dc.at(0, at[st][0], a) : 0.0f, k.col[1] ? dc.at(0, at[st][1], a) : 0.0f, mc[a]);
  }
};

// seq [len] 的在市者按类分桶: n [kClasses] = 类内数, pos = 在市者在 seq 里的位置按 (类, 位置) 升序
void order_row(const uint16_t *cls, const Aid *seq, size_t len, uint16_t *n, Aid *pos) {
  std::fill(n, n + kClasses, uint16_t{0});
  for (size_t i = 0; i < len; ++i)
    if (const uint16_t c = cls[seq[i]]; c != kOut)
      ++n[c];
  size_t at[kClasses];
  for (size_t c = 0, s = 0; c < kClasses; s += n[c++])
    at[c] = s;
  for (size_t i = 0; i < len; ++i)
    if (const uint16_t c = cls[seq[i]]; c != kOut)
      pos[at[c]++] = static_cast<Aid>(i);
}

// 一日的读 (列序 = day_cols) → 原料带行 r (资产态 + 类号 + 类内在市数); pre / close [A] = 该行前收 / 收盘 (无成交 → 0)
void fill_row(const store::Reader::DayColumns &c, Strip &t, size_t r, float *pre, float *close) {
  const size_t A = t.A();
  uint16_t *cls = t.cls.data() + r * A, *n = t.n_listed.data() + r * kClasses;
  std::fill(n, n + kClasses, uint16_t{0});
  for (size_t a = 0; a < A; ++a) {
    const auto v = [&](size_t k) { return c.at(0, k, a); };
    const size_t i = r * A + a;
    const float price = v(kColClose), sh = v(kColShares), mc = price > 0.0f && sh > 0.0f ? price * sh : 0.0f, ind = v(kColInd);
    t.mcap[i] = mc;
    t.ind[i] = ind >= 1.0f && ind < static_cast<float>(data::fund::kSw2021L1Count) ? static_cast<uint8_t>(std::lround(ind)) : 0;
    pre[a] = v(kColPre) > 0.0f ? v(kColPre) : 0.0f;
    const bool gate = metacol::data_valid(v(kColTs)) && metacol::data_valid(v(kColCs));
    factor::stat::LabelData &l = t.t1;
    const metacol::LabBits lb = metacol::lab_bits(gate, c.get(0, kColLab, a), c.get(0, kColNom, a), true);
    l.lv[i] = lb.lv, l.nv[i] = lb.nv, l.m[i] = lb.m;
    t.eo[i] = metacol::entry_code(gate, c.get(0, kColEntry, a));
    assert((!l.m[i] || t.eo[i]) && "标签有效格须有建仓可成交码");
    close[a] = v(kColTs) > 0.5f && price > 0.0f ? price : 0.0f;
    cls[a] = kOut;
    if (!(mc > 0.0f && v(kColListAge) >= 0.0f && !(v(kColDelistAge) >= 0.0f) && !(v(kColSusp) > 0.5f) && t.ind[i]))
      continue;
    cls[a] = class_of(v);
    if (cls[a] != kOut)
      ++n[cls[a]];
  }
}

// 一行的键 k [A] → 有限键资产按 (键, 下标) 升序写进 seq, 返回个数;
//   稳定基数排序 ((键 << 16 | 下标), lib/math/order/Rank.hpp): 输入下标升序 ⇒ 并列按下标升序; a / b = 两条 [A] 暂存带
size_t sort_keys(const float *k, size_t A, Aid *seq, uint64_t *a, uint64_t *b) {
  size_t n = 0;
  for (size_t i = 0; i < A; ++i)
    if (std::isfinite(k[i]))
      a[n++] = (static_cast<uint64_t>(math::ord(k[i])) << 16) | i;
  math::rank::radix_sort(a, b, static_cast<int>(n), 16, 32);
  for (size_t i = 0; i < n; ++i)
    seq[i] = static_cast<Aid>(a[i]);
  return n;
}

// 日 d 的 L_1day 行 → c (所绑列集): 临时日取内存行 (L_1day 唯一有效行 0; 标签实盘不结算 → 当无), 否则读盘
void load_row(const store::Reader &rd, const Tmp &tmp, base::Ymd d, store::Reader::DayColumns &c) {
  if (!tmp.has(d)) {
    rd.read(d, c);
    return;
  }
  assert(c.level == L_1day);
  c.date = d;
  const LevelInfo &L = level_info(TierId::Bar, L_1day);
  for (size_t i = 0; i < c.fields.size(); ++i) {
    FeatureFloat *out = c.data.data() + i * c.T * c.A;
    if (L.fields[c.fields[i]].kind == FeatureDataType::LB)
      std::fill_n(out, c.A, std::bit_cast<FeatureFloat>(metacol::kNaNBits));
    else
      std::copy_n(tmp.row(d, c.fields[i]), c.A, out);
  }
}

// 行扫 (调优 rank / 落地 picks 同一条): 原料带 t 的行 [lo, 末行] 逐行并行, 每行为 sts 各风格现排一行次序 → visit(行, 风格, 次序, 线程);
//   键读库 (各风格的键列同列只读一次; 临时日 tmp 读内存行); 取消 / 库判废 → false
template <class Visit>
bool sweep(const store::Lib &lib, const Strip &t, size_t lo, std::span<const Style> sts, base::exec::ForkJoin &ex, const std::atomic<bool> &cancel, base::Progress &prog,
           const Tmp &tmp, Visit &&visit) {
  const size_t R = t.days(), A = t.A();
  assert(lo <= R);
  KeyCols kc;
  for (const Style st : sts)
    kc.add(st);
  struct Lane {
    store::Reader::DayColumns dc;
    std::vector<float> key;
    std::vector<uint64_t> a, b; // 基数排序暂存带
    std::vector<Aid> seq, pos;
    std::vector<uint16_t> n;
  };
  std::vector<Lane> lanes(static_cast<size_t>(ex.threads()));
  for (Lane &l : lanes) {
    if (!kc.cols.empty())
      l.dc.bind(A, L_1day, kc.cols);
    l.key.resize(A), l.a.resize(A), l.b.resize(A), l.seq.resize(A), l.pos.resize(A), l.n.resize(kClasses);
  }
  const store::Reader rd(lib);
  prog.begin(base::Phase::Loading, R - lo);
  ex.tasks(static_cast<int>(R - lo), [&](int i, int tid) {
    if (cancel.load(std::memory_order_relaxed))
      return;
    Lane &l = lanes[static_cast<size_t>(tid)];
    const size_t r = lo + static_cast<size_t>(i);
    if (!kc.cols.empty())
      load_row(rd, tmp, t.dates[r], l.dc);
    for (const Style st : sts) {
      kc.row(st, l.dc, t.mcap.data() + r * A, A, l.key.data());
      const Order o{t.cls.data() + r * A, t.n_listed.data() + r * kClasses, l.seq.data(), sort_keys(l.key.data(), A, l.seq.data(), l.a.data(), l.b.data()), l.n.data(), l.pos.data(), A};
      order_row(o.cls, o.seq, o.len, l.n.data(), l.pos.data());
      visit(r, st, o, tid);
    }
    prog.publish(1);
  });
  return !cancel.load(std::memory_order_relaxed) && !rd.stale();
}

} // namespace

std::vector<size_t> day_cols(size_t n) {
  assert(n >= kColPre && n <= kDayCols);
  std::vector<size_t> c = kline_cols(L_1day);
  for (const size_t k : level_cols(TierId::Bar, L_1day, std::span(kDayTail).first(n - kColPre)))
    c.push_back(k);
  return c;
}

int64_t week_of(base::Ymd d) { return (base::to_days(d).time_since_epoch().count() + 3) / 7; } // 1970-01-01 = 周四

base::Ymd next_day(std::span<const base::Ymd> rows, base::Ymd d) {
  assert(!rows.empty());
  if (const size_t k = base::upper(rows, d); k < rows.size())
    return rows[k];
  base::Ymd o = base::add_days(d, 1);
  while (base::weekday_of(o) >= 5)
    o = base::add_days(o, 1);
  return o;
}

size_t src_of(Rebal rb, std::span<const base::Ymd> rows, base::Ymd d) {
  const size_t k = rb == kRebalWeek ? static_cast<size_t>(std::ranges::partition_point(rows, [w = week_of(d)](base::Ymd r) { return week_of(r) < w; }) - rows.begin())
                                    : base::lower(rows, d);
  return k == 0 ? SIZE_MAX : k - 1;
}

bool rebal_at(Rebal rb, base::Ymd prev, base::Ymd d) { return rb == kRebalDay || week_of(prev) != week_of(d); }

bool extends(std::span<const base::Ymd> done, std::span<const base::Ymd> now) {
  return !done.empty() && done.size() <= now.size() && std::equal(done.begin(), done.end(), now.begin());
}

AllBar all_bar(std::string_view what) {
  AllBar b{store::load_lib(kAllBar), {}, {}};
  if (!b.lib.ready()) {
    b.lack = std::string(what) + ": 先在 Beta → Compute 算好 all 池的 Bar 库.";
    return b;
  }
  b.dates = store::landed_dates(b.lib);
  if (b.dates.size() < 2) // 首日只给成员 / 基准, 次日起才有收益
    b.lack = "all.bar 特征库落盘不足 2 日.";
  return b;
}

bool covers(const Spec &s, size_t c) {
  for (int k = kSlices; k-- > 0;) {
    const size_t r = slice_radix(k), x = c % r;
    c /= r;
    const uint8_t m = s.v[kDimSt + k];
    if (kDimDefs[kDimSt + k].kind == kKindFilter ? (m & x) != 0 : m && !(m >> x & 1))
      return false;
  }
  return true;
}

void Orders::resize(size_t R, size_t A) { seq.resize(R * A), len.resize(R), n.resize(R * kClasses), pos.resize(R * A); }

Order Orders::row(const Strip &t, size_t r) const {
  const size_t A = t.A();
  assert(r < rows() && r < t.days());
  return {t.cls.data() + r * A, t.n_listed.data() + r * kClasses, seq.data() + r * A, len[r], n.data() + r * kClasses, pos.data() + r * A, A};
}

size_t Strip::row_of(base::Ymd d) const {
  const size_t r = base::index(dates, d);
  assert(r < dates.size() && "日不在原料带上");
  return r;
}

base::Ymd Strip::holding_after(size_t r) const {
  assert(r < days());
  return r + 1 < days() ? dates[r + 1] : next_day(dates, dates[r]);
}

Order Strip::row(size_t r) const {
  assert(r < days());
  const size_t n = A();
  return {cls.data() + r * n, n_listed.data() + r * kClasses, nullptr, 0, nullptr, nullptr, n};
}

float Strip::omega(size_t r, size_t q, size_t a, Weight w, Drift d) const {
  assert(r <= q && q < days());
  const size_t n = A();
  const std::vector<float> &g = d == Drift::Price ? grow : gain;
  return static_cast<float>(pool::omega(w, mcap[r * n + a], static_cast<double>(g[q * n + a]) / g[r * n + a]));
}

namespace {

std::shared_ptr<const Strip> build_strip(const store::Lib &lib, std::span<const base::Ymd> rows, const std::shared_ptr<const Strip> &cur,
                                         const std::atomic<bool> &cancel, base::Progress &prog, std::span<const float> grow = {}, std::span<const float> gain = {}) {
  assert(lib.id == kAllBar && lib.ready() && "原料带的源 = 已建的 all.bar 库");
  static std::atomic<uint64_t> lines{0};
  if (rows.empty()) // 库已判废删除 (调用方持的是删前的清单): 同 stale 收工, 调用方下趟按新库再来
    return nullptr;
  const bool keep = cur && cur->axis.hash == lib.axis.hash && extends(cur->dates, rows);
  if (keep && cur->days() == rows.size())
    return cur;
  const size_t A = lib.axis.size(), lo = keep ? cur->days() : 0, R = rows.size();
  assert(A > 0 && A <= UINT16_MAX && R > lo && (grow.empty() || (!cur && grow.size() == A)));
  auto t = keep ? std::make_shared<Strip>(*cur) : std::make_shared<Strip>();
  t->axis = lib.axis, t->dates.assign(rows.begin(), rows.end());
  if (!keep)
    t->line = ++lines;
  t->cls.resize(R * A), t->n_listed.resize(R * kClasses), t->ind.resize(R * A), t->mcap.resize(R * A), t->grow.resize(R * A), t->gain.resize(R * A), t->eo.resize(R * A);
  t->t1.lv.resize(R * A), t->t1.nv.resize(R * A), t->t1.m.resize(R * A);
  t->pre.resize(A);
  std::vector<float> pre((R - lo) * A), close((R - lo) * A); // [新行 · A]
  const store::Reader rd(lib);
  const std::vector<size_t> cols = day_cols();
  base::exec::ForkJoin ex(base::exec::fit(R - lo));
  std::vector<store::Reader::DayColumns> dc(static_cast<size_t>(ex.threads()));
  for (store::Reader::DayColumns &c : dc)
    c.bind(A, L_1day, cols);
  prog.begin(base::Phase::Loading, R - lo);
  ex.tasks(static_cast<int>(R - lo), [&](int i, int tid) {
    if (cancel.load(std::memory_order_relaxed))
      return;
    store::Reader::DayColumns &c = dc[static_cast<size_t>(tid)];
    const size_t k = static_cast<size_t>(i);
    rd.read(t->dates[lo + k], c);
    fill_row(c, *t, lo + k, pre.data() + k * A, close.data() + k * A);
    prog.publish(1);
  });
  if (cancel.load(std::memory_order_relaxed) || rd.stale())
    return nullptr;
  for (size_t r = lo; r < R; ++r) {
    float *g = t->grow.data() + r * A;
    if (r == 0) {
      if (grow.empty())
        std::fill(g, g + A, 1.0f);
      else
        std::ranges::copy(grow, g);
      continue;
    }
    const float *p = r == lo ? t->pre.data() : pre.data() + (r - 1 - lo) * A, *c = close.data() + (r - lo) * A, *g0 = g - A;
    for (size_t a = 0; a < A; ++a)
      g[a] = p[a] > 0.0f && c[a] > 0.0f ? static_cast<float>(static_cast<double>(g0[a]) * c[a] / p[a]) : g0[a];
  }
  // 账的增长: 行 r−1 的续持收益 (行 r 价点可卖 → 做多值, 否则名义值; 与账集前一批的漂移同式)
  for (size_t r = lo; r < R; ++r) {
    float *g = t->gain.data() + r * A;
    if (r == 0) {
      if (gain.empty())
        std::fill(g, g + A, 1.0f);
      else {
        assert(gain.size() == A);
        std::ranges::copy(gain, g);
      }
      continue;
    }
    const float *g0 = g - A;
    const auto lb = t->t1.at((r - 1) * A);
    for (size_t a = 0; a < A; ++a)
      g[a] = lb.m[a] ? static_cast<float>(g0[a] * (1.0 + payoff(lb, a, t->eo[r * A + a], factor::stat::cpu::H2F{}).mark)) : g0[a];
  }
  t->pre.assign(pre.end() - static_cast<std::ptrdiff_t>(A), pre.end());
  return t;
}

} // namespace

std::shared_ptr<const Strip> strip(const store::Lib &lib, std::span<const base::Ymd> dates, const std::atomic<bool> &cancel, base::Progress &prog) {
  static base::Epochal<Shelf<Strip>> shelf;
  auto &[mu, cur] = shelf.get();
  const std::lock_guard<std::mutex> lock(mu);
  auto next = build_strip(lib, dates, cur, cancel, prog);
  if (next)
    cur = next;
  return next;
}

std::shared_ptr<const Strip> strip_tail(const AllBar &bar, size_t n, const std::atomic<bool> &cancel, base::Progress &prog) {
  assert(n > 0 && n <= bar.dates.size());
  return build_strip(bar.lib, std::span(bar.dates).last(n), nullptr, cancel, prog);
}

bool rank(const store::Lib &lib, const Strip &t, Style st, base::exec::ForkJoin &ex, const std::atomic<bool> &cancel, base::Progress &prog, Orders &rk) {
  const size_t lo = rk.rows(), A = t.A();
  rk.resize(t.days(), A);
  if (sweep(lib, t, lo, {&st, 1}, ex, cancel, prog, {}, [&](size_t r, Style, const Order &o, int) {
        std::copy_n(o.seq, o.len, rk.seq.data() + r * A);
        std::copy_n(o.n, kClasses, rk.n.data() + r * kClasses);
        std::copy_n(o.pos, A, rk.pos.data() + r * A);
        rk.len[r] = static_cast<uint16_t>(o.len);
      }))
    return true;
  rk.resize(lo, A);
  return false;
}

Selector::Selector(const Spec &s) : s_(s), in_(kClasses + 1, 0) {
  for (size_t c = 0; c < kClasses; ++c)
    if (covers(s, c))
      in_[c] = 1, cls_.push_back(static_cast<uint16_t>(c));
}

void Selector::at(const Order &o, std::vector<Aid> &out) const {
  out.clear();
  if (s_.style() == kStyleMkt) {
    for (size_t a = 0; a < o.A; ++a)
      if (in_[o.cls[a]])
        out.push_back(static_cast<Aid>(a));
    return;
  }
  const auto sum = [&](const uint16_t *p) {
    size_t n = 0;
    for (const uint16_t c : cls_)
      n += p[c];
    return n;
  };
  const size_t n_in = sum(o.n_listed), n = sum(o.n);
  if (n_in == 0 || static_cast<float>(n) < kCover * static_cast<float>(n_in))
    return;
  const bool high = s_.end() == kEndHigh;
  const size_t want = std::min<size_t>(static_cast<size_t>(s_.n()), n);
  // 收拢 ≈ 3n; 沿次序扫 ≈ want · len / n
  if (3 * n * n < want * o.len) {
    for (size_t c = 0, b = 0; c < kClasses; b += o.n[c++])
      if (in_[c])
        out.insert(out.end(), o.pos + b, o.pos + b + o.n[c]);
    if (want < n) {
      const auto cut = high ? out.end() - static_cast<std::ptrdiff_t>(want) : out.begin() + static_cast<std::ptrdiff_t>(want);
      std::nth_element(out.begin(), cut, out.end());
      if (high)
        out.erase(out.begin(), cut);
      else
        out.erase(cut, out.end());
    }
    for (Aid &x : out)
      x = o.seq[x];
  } else {
    const auto in = [&](Aid a) { return in_[o.cls[a]] != 0; };
    const Aid *b = o.seq, *e = o.seq + o.len;
    if (high) {
      while (e != b && out.size() < want)
        if (in(*--e))
          out.push_back(*e);
    } else
      for (; b != e && out.size() < want; ++b)
        if (in(*b))
          out.push_back(*b);
  }
  std::ranges::sort(out);
}

namespace {

// 成员按日打包, 枚举只走置位格。沿链查同一资产时偏移量是整行。
struct InPick {
  const uint64_t *word;
  uint64_t bit;
  ptrdiff_t A, stride;
  int level(ptrdiff_t o) const { return !o || (word[o / A * stride] & bit) ? 0 : -1; }
};

struct PickBooks {
  const Strip &t;
  const uint64_t *mem;
  const size_t *src;
  int stride;
  size_t size() const { return kWeights; }
  void each(const factor::stat::Targets &row) const {
    const int r = row.c.t;
    const uint64_t *bits = mem + static_cast<size_t>(r) * stride;
    for (int i = 0; i < stride; ++i)
      for (uint64_t m = bits[i]; m; m &= m - 1) {
        const uint32_t a = 64 * i + std::countr_zero(m);
        const auto p = row.pos(a, InPick{bits + i, m & -m, row.c.A, stride});
        if (p.held < 0)
          continue;
        for (int w = 0; w < kWeights; ++w)
          if (const float om = t.omega(src[r], r, a, static_cast<Weight>(w), Drift::Book); om > 0.0f)
            row.add(a, w, om, p);
      }
  }
};

} // namespace

void perf(const Strip &t, Rebal rb, const Pick &pick, Perf &b) {
  namespace st = factor::stat;
  const size_t D = t.days(), A = t.A();
  b.first = D;
  // 批 = 行 r 收盘建仓 (持仓日 r + 1): 成员位 mem / 源行 src
  const size_t stride = (A + 63) / 64;
  std::vector<uint64_t> mem(D * stride);
  std::vector<size_t> src(D, SIZE_MAX);
  std::vector<Aid> o;
  for (size_t r = 0; r + 1 < D; ++r) {
    src[r] = src_of(rb, t.dates, t.dates[r + 1]);
    if (src[r] == SIZE_MAX)
      continue;
    if (b.first == D)
      b.first = r + 1;
    uint64_t *bits = mem.data() + r * stride;
    if (r && src[r] == src[r - 1]) {
      std::copy_n(bits - stride, stride, bits);
      continue;
    }
    pick(src[r], o);
    for (const Aid a : o)
      bits[a / 64] |= uint64_t{1} << (a % 64);
  }
  // 篮子账 (键 = 权重; Stat 账集同一核): 收益 (持仓日 r + 1) / 流水; 不付冲击
  //   日层每行一批 (h̄ = 1), 收益记平仓日 ⇄ 流水记建仓日
  const st::Span sp{static_cast<int>(D), static_cast<int>(A), rule::geo_of(1)};
  const st::BookBlock q{sp, hold_on(rule::kHoldT1, sp.g), t.t1.at(0), t.eo.data()};
  const st::Realize z(q.hd, sp.T);
  const st::TargetBatch<PickBooks> batch[] = {{q, {t, mem.data(), src.data(), static_cast<int>(stride)}}};
  base::exec::Serial ex;
  b.reset(kWeights, sp.T, false);
  st::book_rows(ex, batch, [&](st::BookAt at, std::span<const st::BookRow> rows) { b.add(z, at.u, rows); });
}

size_t Picks::src(PoolId p, base::Ymd d) const {
  assert(p != kAllPool && p < n_pools() && rows.size() + 1 == n_pools() && "选股表: 不是子池");
  return src_of(store::pool_def(p).spec.rebal(), strip->dates, d);
}

std::span<const Aid> Picks::row(PoolId p, size_t r) const { return rows[p - 1][r]; }

std::span<const Aid> Picks::of(PoolId p, base::Ymd d) const {
  const size_t r = src(p, d);
  return r == SIZE_MAX ? std::span<const Aid>{} : row(p, r);
}

void Picks::pools(base::Ymd d, std::span<PoolMask> in) const {
  assert(in.size() == strip->A());
  for (const PoolId p : pool_ids() | std::views::drop(1))
    for (const Aid a : of(p, d))
      in[a] |= pool_bit(p);
}

namespace {

std::shared_ptr<const Picks> build_picks(const store::Lib &lib, const std::shared_ptr<const Strip> &t, const std::shared_ptr<const Picks> &cur,
                                         const std::atomic<bool> &cancel, base::Progress &prog) {
  if (!t)
    return nullptr;
  if (cur && cur->strip == t)
    return cur;
  const bool keep = cur && cur->strip->line == t->line;
  const size_t lo = keep ? cur->strip->days() : 0, R = t->days(), NP = n_pools();
  auto pk = keep ? std::make_shared<Picks>(*cur) : std::make_shared<Picks>(Picks{{}, std::vector<base::Csr<Aid>>(NP - 1)});
  pk->strip = t;

  // 子池按风格分组 (同风格共用一次排序)
  std::vector<Selector> sel;
  std::vector<PoolId> by[kStyles];
  for (const PoolId p : pool_ids() | std::views::drop(1))
    by[sel.emplace_back(store::pool_def(p).spec).style()].push_back(p);
  std::vector<Style> sts;
  for (int st = 0; st < kStyles; ++st)
    if (!by[st].empty())
      sts.push_back(static_cast<Style>(st));

  base::exec::ForkJoin ex(base::exec::fit(R - lo));
  std::vector<std::vector<std::vector<Aid>>> got(R - lo, std::vector<std::vector<Aid>>(NP - 1)); // [新行][p − 1]
  if (!sweep(lib, *t, lo, sts, ex, cancel, prog, {}, [&](size_t r, Style st, const Order &o, int) {
        for (const PoolId p : by[st])
          sel[p - 1u].at(o, got[r - lo][p - 1u]);
      }))
    return nullptr;
  for (size_t p = 0; p + 1 < NP; ++p) {
    base::Csr<Aid> &c = pk->rows[p];
    for (size_t i = 0; i < R - lo; ++i) {
      c.v.insert(c.v.end(), got[i][p].begin(), got[i][p].end());
      c.off.push_back(static_cast<uint32_t>(c.v.size()));
    }
  }
  return pk;
}

} // namespace

std::shared_ptr<const Picks> picks(const store::Lib &lib, std::span<const base::Ymd> dates, const std::atomic<bool> &cancel, base::Progress &prog) {
  static base::Epochal<Shelf<Picks>> shelf;
  auto &[mu, cur] = shelf.get();
  const std::lock_guard<std::mutex> lock(mu);
  auto next = build_picks(lib, strip(lib, dates, cancel, prog), cur, cancel, prog);
  if (next)
    cur = next;
  return next;
}

std::shared_ptr<const Picks> price_picks(const store::Lib &lib, std::span<const base::Ymd> dates, std::span<const float> grow, const std::atomic<bool> &cancel, base::Progress &prog) {
  assert(!grow.empty());
  return build_picks(lib, build_strip(lib, dates, nullptr, cancel, prog, grow), nullptr, cancel, prog);
}

std::shared_ptr<const Picks> book_picks(const store::Lib &lib, std::span<const base::Ymd> dates, bool baskets, const BookSeed &seed,
                                        const std::atomic<bool> &cancel, base::Progress &prog) {
  if (baskets && seed.grow.empty())
    return picks(lib, dates, cancel, prog);
  auto t = build_strip(lib, dates, nullptr, cancel, prog, seed.grow, seed.gain);
  if (!t)
    return nullptr;
  if (baskets)
    return build_picks(lib, t, nullptr, cancel, prog);
  return std::make_shared<Picks>(Picks{std::move(t), {}});
}

std::vector<Aid> picks_at(const store::Lib &lib, std::span<const base::Ymd> rows, PoolId p, base::Ymd d, const Tmp &tmp) {
  assert(lib.id == kAllBar && lib.ready() && p != kAllPool && p < n_pools() && "选股: all.bar 库上的子池");
  const size_t r = src_of(store::pool_def(p).spec.rebal(), rows, d);
  if (r == SIZE_MAX)
    return {};
  // 只有源行一行的原料带 (选股只读其类号 / 类内在市数 / 收盘总市值)
  Strip t;
  t.axis = lib.axis, t.dates = {rows[r]};
  const size_t A = t.A();
  t.cls.resize(A), t.n_listed.resize(kClasses), t.ind.resize(A), t.mcap.resize(A), t.eo.resize(A);
  t.t1.lv.resize(A), t.t1.nv.resize(A), t.t1.m.resize(A);
  const store::Reader rd(lib);
  store::Reader::DayColumns c;
  c.bind(A, L_1day, day_cols());
  load_row(rd, tmp, t.dates[0], c);
  std::vector<float> pre(A), close(A);
  fill_row(c, t, 0, pre.data(), close.data());
  const Selector sel(store::pool_def(p).spec);
  const Style st = sel.style();
  base::exec::ForkJoin ex(1);
  const std::atomic<bool> never{false};
  base::Progress quiet; // 单行: 不取消, 不报进度
  std::vector<Aid> out;
  [[maybe_unused]] const bool ok = sweep(lib, t, 0, {&st, 1}, ex, never, quiet, tmp, [&](size_t, Style, const Order &o, int) { sel.at(o, out); });
  assert(ok && !rd.stale() && "上游库判废 (头不符): 重算上游库");
  return out;
}

} // namespace features::pool
