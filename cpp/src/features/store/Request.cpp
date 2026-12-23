#include "features/store/Request.hpp"
#include "features/schema/Feature.hpp"
#include "features/store/Reader.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/time/Date.hpp"

#include <algorithm>
#include <cassert>
#include <map>
#include <mutex>
#include <numeric>
#include <random>
#include <tuple>

namespace features::store {

std::vector<base::Ymd> landed_dates(const Lib &lib) {
  std::vector<base::Ymd> out;
  out.reserve(lib.dates.size());
  for (base::Ymd d : lib.dates)
    if (Reader::has_date(lib.id, d))
      out.push_back(d);
  return out;
}

struct Catalog::Entry {
  explicit Entry(LibId id) : lib(load_lib(id)) {}
  Lib lib;
  mutable std::once_flag once;
  mutable std::vector<base::Ymd> dates;
};

const Lib &Catalog::load(LibId id) {
  auto &entry = entries_[id];
  if (!entry)
    entry = std::make_shared<Entry>(id);
  return entry->lib;
}

const Lib &Catalog::operator[](LibId id) const {
  static const Lib empty;
  return entries_[id] ? entries_[id]->lib : empty;
}

const std::vector<base::Ymd> &Catalog::dates(LibId id) const {
  assert(entries_[id] && entries_[id]->lib.ready());
  const Entry &e = *entries_[id];
  std::call_once(e.once, [&] { e.dates = landed_dates(e.lib); });
  return e.dates;
}

Catalog Catalog::select(LibMask mask) const {
  Catalog out;
  for (LibId l : lib_ids())
    if (mask & lib_bit(l)) {
      assert(entries_[l]);
      out.entries_[l] = entries_[l];
    }
  return out;
}

// 交集只过滤当日，承接日必须仍是主库清单的前一交易日，不能跨缺口回退。
std::vector<Day> common_days(const Catalog &libs, LibId main, LibMask mask) {
  assert(mask & lib_bit(main));
  const auto &axis = libs[main].dates;
  std::vector<LibMask> has(axis.size());
  for (LibId l : lib_ids()) {
    if (!(mask & lib_bit(l)))
      continue;
    size_t i = 0;
    for (base::Ymd d : libs.dates(l)) {
      while (i < axis.size() && axis[i] < d)
        ++i;
      if (i < axis.size() && axis[i] == d)
        has[i] |= lib_bit(l);
    }
  }
  std::vector<Day> out;
  out.reserve(axis.size());
  for (size_t i = 0; i < axis.size(); ++i)
    if (has[i] == mask)
      out.push_back({axis[i], i ? axis[i - 1] : 0, mask, i ? has[i - 1] : LibMask{0}});
  return out;
}

void map_axis(ReadScope &s, std::vector<uint32_t> assets) {
  const bool own = assets.empty();
  s.axis = own ? s.lib().axis : data::fund::PoolAxis{.ids = std::move(assets)};
  check_axis(s.axis.ids);
  for (const LibId l : lib_ids()) {
    s.to[l].clear();
    if (!s.has(l) || (own && l == s.main))
      continue;
    const data::fund::PoolAxis &side = s.libs[l].axis;
    s.to[l].resize(s.axis.size());
    for (size_t a = 0; a < s.axis.size(); ++a) {
      const size_t x = side.sub_of(s.axis.global(a));
      s.to[l][a] = x < side.size() ? static_cast<uint32_t>(x) : kAbsent;
    }
  }
}

bool landed(const Lib &lib, base::Ymd d) {
  return std::binary_search(lib.dates.begin(), lib.dates.end(), d) && Reader::has_date(lib.id, d);
}

Day listed_day(const Lib &lib, size_t i) {
  assert(i < lib.dates.size());
  Day day{.date = lib.dates[i], .prev = i ? lib.dates[i - 1] : 0};
  if (Reader::has_date(lib.id, day.date))
    day.has = lib_bit(lib.id);
  if (day.prev && Reader::has_date(lib.id, day.prev))
    day.has_prev = lib_bit(lib.id);
  return day;
}

namespace {
// 第 d 天库集里落了盘的库
LibMask landed_mask(const ReadScope &s, base::Ymd d) {
  LibMask m = 0;
  for (const LibId l : lib_ids())
    if (s.has(l) && landed(s.libs[l], d))
      m |= lib_bit(l);
  return m;
}
} // namespace

ReadScope read_scope(LibId main, const std::vector<ColRef> &cols, std::vector<uint32_t> assets,
                     DayAxis days) {
  ReadScope s;
  bool ready = true;
  const auto add = [&](LibId l) {
    if (s.has(l))
      return;
    ready &= s.libs.load(l).ready();
  };
  if (main != kAutoMain)
    add(main);
  for (const ColRef &c : cols)
    add(c.lib);
  if (!ready) // 未建库 = 空范围 (请求方见 months 为空即放弃)
    return s;
  if (main == kAutoMain) {
    assert(!cols.empty() && "自动主库要列");
    main = cols.front().lib;
    for (const LibId l : lib_ids())
      if (s.has(l) && s.libs[l].axis.size() < s.libs[main].axis.size())
        main = l;
  }
  s.main = main;
  if (days == DayAxis::Main) {
    s.days = lib_bit(main);
    const std::vector<base::Ymd> &d = s.libs[main].dates;
    assert(!d.empty() && "已建库日期轴为空");
    s.months = base::months_between(d.front(), d.back());
  } else {
    base::Ymd lo = 0, hi = 0;
    for (const LibId l : lib_ids())
      if (s.has(l)) {
        const std::vector<base::Ymd> &d = s.libs[l].dates;
        assert(!d.empty() && "已建库日期轴为空");
        s.days |= lib_bit(l);
        lo = lo == 0 ? d.front() : std::min(lo, d.front());
        hi = std::max(hi, d.back());
      }
    s.months = base::months_between(lo, hi);
  }
  map_axis(s, std::move(assets));
  return s;
}

PerLib<size_t> ReadScope::sizes() const {
  PerLib<size_t> out;
  for (const LibId l : lib_ids())
    out[l] = libs[l].axis.size();
  return out;
}

Readers ReadScope::readers(const PerLib<const Reader *> &fr) const {
  Readers rd;
  for (const LibId l : lib_ids())
    if (has(l)) {
      assert(fr[l] && "库集里的库缺 reader");
      rd.rd[l] = fr[l];
      rd.ids[l] = to[l].empty() ? nullptr : to[l].data();
    }
  return rd;
}

bool read_req(const Feature &feature, ReadSpec rs, ReadScope &scope, ReadPlan &plan) {
  scope = read_scope(rs.main, rs.cols, std::move(rs.assets), rs.days);
  if (scope.months.empty())
    return false;
  plan = read_plan(feature, rs.level, rs.rows, rs.carry, std::move(rs.cols));
  return true;
}

metacol::ColumnSet column_set(const Feature &feature, TierId tier, size_t level, std::vector<size_t> cols) {
  const auto &meta = feature.meta(tier);
  const auto &list = meta.features[level];
  assert(!cols.empty());
  metacol::ColumnSet cs;
  cs.vts.reserve(cols.size());
  bool gated = false;
  for (const size_t c : cols) {
    assert(c < list.size());
    cs.vts.push_back(list[c].valid_type);
    gated |= list[c].valid_type != data::orders::kValidAll;
  }
  cs.io = std::move(cols);
  if (gated)
    cs.io.push_back(level_col(tier, level, "ts_valid"));
  return cs;
}

DateList enumerate_dates(const ReadScope &s) {
  TRACE_N("EnumDates"); // 首帧账目: 日轴库每 (库, 日) 一次 stat
  assert(!s.months.empty());
  const base::Ymd lo = base::first_day(s.months.front()), hi = base::last_day(s.months.back());
  std::vector<std::pair<base::Ymd, LibMask>> axis; // (日, 落了盘的日轴库)
  for (const LibId l : lib_ids()) {
    if (!(s.days & lib_bit(l)))
      continue;
    const auto &dates = s.libs.dates(l);
    for (size_t k = base::lower(dates, lo), e = base::upper(dates, hi); k < e; ++k)
      axis.emplace_back(dates[k], lib_bit(l));
  }
  std::sort(axis.begin(), axis.end());
  DateList out;
  for (const auto &[d, bit] : axis) {
    if (!out.dates.empty() && out.dates.back() == d) {
      out.has.back() |= bit;
      continue;
    }
    out.dates.push_back(d);
    out.has.push_back(bit);
    const auto m = std::lower_bound(s.months.begin(), s.months.end(), base::ym_of(d));
    assert(m != s.months.end() && *m == base::ym_of(d));
    out.month.push_back(static_cast<uint16_t>(m - s.months.begin()));
  }
  return out;
}

// 同 (库, 层, 盘后) 的列并成一个源 (槽 = 请求序; prior 列按盘后归组), 源行由 rows 定
ReadPlan read_plan(const Feature &feature, size_t level, Rows rows, bool carry, std::vector<ColRef> cols, std::span<const uint32_t> prior) {
  assert(!cols.empty() && level < kLevelCount);
  assert((rows == Rows::Tail || carry) && "网格行恒承接 (as-of 投影到 -1 即前日末行)");
  assert((rows == Rows::AsOf || prior.empty()) && "按前一交易日读只给网格行");
  const size_t rpd = level_valid_rows(level);
  ReadPlan p;
  p.level = level;
  p.cols = std::move(cols);
  std::map<std::tuple<LibId, size_t, bool>, std::vector<uint32_t>> groups; // (库, 层, 盘后) → 平面列 (请求序)
  for (size_t c = 0; c < p.cols.size(); ++c) {
    const ColRef &r = p.cols[c];
    const LevelInfo &li = level_info(r.tier(), r.level);
    assert(r.col < li.n_fields);
    groups[{r.lib, r.level, li.fields[r.col].settle || std::ranges::contains(prior, static_cast<uint32_t>(c))}].push_back(static_cast<uint32_t>(c));
  }
  for (auto &[key, slot] : groups) {
    Source s;
    s.lib = std::get<0>(key);
    s.level = std::get<1>(key);
    s.settle = std::get<2>(key);
    std::vector<size_t> io;
    io.reserve(slot.size());
    for (const uint32_t c : slot)
      io.push_back(p.cols[c].col);
    s.cs = column_set(feature, lib_tier(s.lib), s.level, std::move(io));
    s.slot = std::move(slot);
    if (rows == Rows::AsOf)
      project_rows(s, level, rpd);
    else
      tail_rows(s, level, carry);
    p.srcs.push_back(std::move(s));
  }
  return p;
}

SegPlan plan_segs(const ReadScope &scope, size_t level, DayOrder order, size_t limit) {
  const DateList all = enumerate_dates(scope);
  const size_t days = seg_days(level), n = all.dates.size();
  std::vector<uint32_t> idx((n + days - 1) / days);
  std::iota(idx.begin(), idx.end(), 0u);
  if (order == DayOrder::Shuffle)
    std::shuffle(idx.begin(), idx.end(), std::mt19937{0x5eed}); // 与 shuffled_order 同种子: 跨构建稳定
  if (limit > 0 && idx.size() > limit)
    idx.resize(limit);
  // 第 i 天库集里落了盘的库 = 日轴库位 + 余库 (只判入选的日; 记住上一次: 相邻日的承接日 = 上一日, 不重判)
  size_t memo_i = SIZE_MAX;
  LibMask memo = 0;
  const auto has = [&](size_t i) {
    if (i == memo_i)
      return memo;
    LibMask m = all.has[i];
    for (const LibId l : lib_ids())
      if (scope.has(l) && !(scope.days & lib_bit(l)) && landed(scope.libs[l], all.dates[i]))
        m |= lib_bit(l);
    memo_i = i;
    memo = m;
    return m;
  };
  SegPlan p;
  p.days = days;
  p.dates.reserve(idx.size() * days);
  p.prev.reserve(idx.size() * days);
  p.has.reserve(idx.size() * days);
  p.has_prev.reserve(idx.size() * days);
  p.month.reserve(idx.size() * days);
  p.weekday.reserve(idx.size() * days);
  for (const uint32_t seg : idx) {
    for (size_t d = 0; d < days; ++d) {
      const size_t i = seg * days + d;
      const bool in = i < n;
      const LibMask hp = in && i > 0 ? has(i - 1) : 0; // 先承接日后当日: 顺序相邻时承接日命中上一次
      const LibMask hc = in ? has(i) : 0;
      p.dates.push_back(in ? all.dates[i] : 0);
      p.prev.push_back(in && i > 0 ? all.dates[i - 1] : 0);
      p.has.push_back(hc);
      p.has_prev.push_back(hp);
      p.month.push_back(in ? all.month[i] : 0);
      p.weekday.push_back(in ? static_cast<uint8_t>(base::weekday_of(all.dates[i])) : 0);
    }
  }
  return p;
}

SegPlan plan_day(const ReadScope &scope, base::Ymd date) {
  assert(date != 0 && !scope.months.empty());
  // 日轴上前一日 = 各日轴库 < date 的末个落盘日之最大者 (不早于区间首日; 0 = 轴首)
  const base::Ymd lo = base::first_day(scope.months.front());
  base::Ymd prev = 0;
  for (const LibId l : lib_ids()) {
    if (!(scope.days & lib_bit(l)))
      continue;
    const Lib &lib = scope.libs[l];
    for (size_t k = base::lower(lib.dates, date); k > 0 && lib.dates[k - 1] > prev && lib.dates[k - 1] >= lo; --k)
      if (Reader::has_date(lib.id, lib.dates[k - 1])) {
        prev = lib.dates[k - 1];
        break;
      }
  }
  SegPlan p;
  p.days = 1;
  p.dates = {date};
  p.prev = {prev};
  p.has = {landed_mask(scope, date)};
  p.has_prev = {prev != 0 ? landed_mask(scope, prev) : LibMask{0}};
  p.month = {0};
  p.weekday = {static_cast<uint8_t>(base::weekday_of(date))};
  return p;
}

std::vector<uint32_t> shuffled_order(size_t n) {
  std::vector<uint32_t> order(n);
  std::iota(order.begin(), order.end(), 0u);
  std::shuffle(order.begin(), order.end(), std::mt19937{0x5eed});
  return order;
}

void check_axis(const std::vector<uint32_t> &global_ids) {
  assert(!global_ids.empty() && "池轴为空");
  assert(std::is_sorted(global_ids.begin(), global_ids.end()) &&
         std::adjacent_find(global_ids.begin(), global_ids.end()) == global_ids.end() &&
         "global_ids 必须升序去重 (PoolAxis::ids)");
  (void)global_ids;
}

} // namespace features::store
