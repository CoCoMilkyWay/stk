#include "data/engine/fund/Audit.hpp"

#include "lib/base/file/Parquet.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/disk/Json.hpp"

#include <arrow/array.h>
#include <arrow/table.h>
#include <arrow/type.h>

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <future>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace data::fund::audit {

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Month, rows, days, at, ver)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Row, key, local_n, remote_n, col, sum, local, remote)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Sheet, months, rows)

namespace {

namespace pq = base::parquet;
using i128 = __int128;

enum class Kind { Real,
                  Int,
                  Ts,
                  Str,
                  Null };

template <class A, class F>
void valid(const A &a, F &&f) {
  for (std::int64_t i = 0; i < a.length(); ++i)
    if (a.IsValid(i))
      f(i, a.Value(i));
}

// ============================================================================
// 指纹列型: 远端 SQL 求和式 sql(列) ↔ 本地逐值整数 each(数组, f(i, 整数)), 逐位同口径
// ============================================================================
struct Real {
  static constexpr Kind kind = Kind::Real;
  static std::string sql(const std::string &c) {
    return "SUM(CASE WHEN isfinite(" + c + ") THEN CAST(ROUND(" + c + " * 1e6) AS HUGEINT) END)";
  }
  template <class A, class F>
  static void each(const A &a, F &&f) {
    valid(a, [&](std::int64_t i, auto x) { f(i, cell(static_cast<double>(x))); });
  }
  static i128 cell(double x) {
    if (!std::isfinite(x))
      return 0;
    const double r = std::round(x * 1e6);
    assert(std::fabs(r) < 1e36 && "audit: 数值超 HUGEINT 量程");
    return static_cast<i128>(r);
  }
};

struct Int {
  static constexpr Kind kind = Kind::Int;
  static std::string sql(const std::string &c) { return "SUM(CAST(" + c + " AS HUGEINT))"; }
  template <class A, class F>
  static void each(const A &a, F &&f) {
    valid(a, [&](std::int64_t i, auto x) { f(i, static_cast<i128>(x)); });
  }
};

struct Ts {
  static constexpr Kind kind = Kind::Ts;
  static std::string sql(const std::string &c) { return "SUM(epoch_ms(" + c + "))"; }
  template <class A, class F>
  static void each(const A &a, F &&f) {
    const auto u = static_cast<const arrow::TimestampType &>(*a.type()).unit();
    valid(a, [&](std::int64_t i, std::int64_t x) { f(i, ms(x, u)); });
  }
  static i128 ms(std::int64_t v, arrow::TimeUnit::type u) {
    switch (u) {
    case arrow::TimeUnit::SECOND:
      return static_cast<i128>(v) * 1000;
    case arrow::TimeUnit::MILLI:
      return v;
    case arrow::TimeUnit::MICRO:
      return v / 1000;
    case arrow::TimeUnit::NANO:
      return v / 1000000;
    }
    assert(false);
    return 0;
  }
};

struct Str {
  static constexpr Kind kind = Kind::Str;
  static std::string sql(const std::string &c) { return "SUM(strlen(" + c + "))"; }
  template <class A, class F>
  static void each(const A &a, F &&f) {
    valid(a, [&](std::int64_t i, std::string_view x) { f(i, static_cast<i128>(x.size())); });
  }
};

struct Null {
  static constexpr Kind kind = Kind::Null;
};

template <class F>
decltype(auto) dispatch(const arrow::DataType &t, F &&f) {
  switch (t.id()) {
  case arrow::Type::DOUBLE:
    return f.template operator()<arrow::DoubleArray, Real>();
  case arrow::Type::FLOAT:
    return f.template operator()<arrow::FloatArray, Real>();
  case arrow::Type::BOOL:
    return f.template operator()<arrow::BooleanArray, Int>();
  case arrow::Type::INT8:
    return f.template operator()<arrow::Int8Array, Int>();
  case arrow::Type::INT16:
    return f.template operator()<arrow::Int16Array, Int>();
  case arrow::Type::INT32:
    return f.template operator()<arrow::Int32Array, Int>();
  case arrow::Type::INT64:
    return f.template operator()<arrow::Int64Array, Int>();
  case arrow::Type::UINT8:
    return f.template operator()<arrow::UInt8Array, Int>();
  case arrow::Type::UINT16:
    return f.template operator()<arrow::UInt16Array, Int>();
  case arrow::Type::UINT32:
    return f.template operator()<arrow::UInt32Array, Int>();
  case arrow::Type::UINT64:
    return f.template operator()<arrow::UInt64Array, Int>();
  case arrow::Type::TIMESTAMP:
    return f.template operator()<arrow::TimestampArray, Ts>();
  case arrow::Type::STRING:
    return f.template operator()<arrow::StringArray, Str>();
  case arrow::Type::LARGE_STRING:
    return f.template operator()<arrow::LargeStringArray, Str>();
  case arrow::Type::NA:
    return f.template operator()<arrow::NullArray, Null>();
  default:
    break;
  }
  std::cerr << "[audit] 不支持的列类型: " << t.ToString() << std::endl;
  assert(false && "audit: 不支持的列类型");
  return f.template operator()<arrow::NullArray, Null>();
}

// ============================================================================
// 格表: 列 = 名 + 型 + 远端求和式 (空 = 无 s 格: 全 null 列 / 巨潮的栏)
//   格 = (列, nn | s), 列 < 0 = n; 逐日基格定宽 1 + 2·列数, 下标 Cell::at (n = 0, 列 c 的 nn = 1 + 2c, s = 2 + 2c)
// ============================================================================
struct Col {
  std::string name;
  Kind kind;
  std::string sum;
};
using Cols = std::vector<Col>;

struct Cell {
  int col = -1;
  bool sum = false;
  std::size_t at() const { return col < 0 ? 0 : 1 + 2 * static_cast<std::size_t>(col) + sum; }
};
using Cells = std::vector<Cell>; // [0] = n

using Fp = std::vector<i128>;  // 一组的格值, 与 Cells 同序
using Fps = std::map<Ymd, Fp>; // 组键 → 格值 (只含非空组)

i128 parse_i128(std::string_view v) {
  assert(!v.empty() && "audit: 远端指纹格为空");
  const bool neg = v.front() == '-';
  i128 x = 0;
  for (std::size_t i = neg ? 1 : 0; i < v.size(); ++i) {
    assert(v[i] >= '0' && v[i] <= '9' && "audit: 远端指纹格不是十进制整数");
    x = x * 10 + (v[i] - '0');
  }
  return neg ? -x : x;
}

std::string i128_str(i128 v) {
  if (v == 0)
    return "0";
  const bool neg = v < 0;
  unsigned __int128 u = neg ? -static_cast<unsigned __int128>(v)
                            : static_cast<unsigned __int128>(v);
  std::string s;
  while (u != 0) {
    s.push_back(static_cast<char>('0' + static_cast<int>(u % 10)));
    u /= 10;
  }
  if (neg)
    s.push_back('-');
  std::reverse(s.begin(), s.end());
  return s;
}

Cols cols_of(Client &c, const Spec &s, Window w) {
  Cols L;
  if (const Cn *cn = std::get_if<Cn>(&s.src)) {
    for (const std::string &tab : cn->tabs)
      L.push_back({tab, Kind::Null, {}});
    return L;
  }
  const auto schema = std::get<kTrackBq>(c).query(select(s, "*", w, " LIMIT 0"))->schema();
  for (const auto &f : schema->fields())
    if (std::ranges::find(s.drop, f->name()) == s.drop.end())
      dispatch(*f->type(), [&]<class A, class K>() {
        if constexpr (K::kind == Kind::Null)
          L.push_back({f->name(), K::kind, {}});
        else
          L.push_back({f->name(), K::kind, K::sql(ident(f->name()))});
      });
  return L;
}

// n + cs 各列的 nn (+ s)
Cells cells_of(const Cols &L, const std::set<int> &cs) {
  Cells out{{}};
  for (const int c : cs) {
    out.push_back({c, false});
    if (!L[static_cast<std::size_t>(c)].sum.empty())
      out.push_back({c, true});
  }
  return out;
}

// ============================================================================
// Remote ↔ Local 同签名对偶: fps(cells, g, w) = 窗口 w 内 g 级各非空组的格值; 远端按源分派, 远端故障 (巨潮) → 空
// ============================================================================
struct Remote {
  Client &c;
  const Spec &s;
  const Cols &L;

  std::optional<Fps> fps(const Cells &cells, Grain g, Window w) const { return from<Cn>(s) ? cn(cells, g, w) : bq(cells, g, w); }

  // 一次 SQL GROUP BY
  Fps bq(const Cells &cells, Grain g, Window w) const {
    std::string cols = group_expr(s, g) + " AS g";
    for (std::size_t k = 0; k < cells.size(); ++k) {
      const Cell &x = cells[k];
      const std::string e = x.col < 0 ? "COUNT(*)"
                            : x.sum   ? L[static_cast<std::size_t>(x.col)].sum
                                      : "COUNT(" + ident(L[static_cast<std::size_t>(x.col)].name) + ")";
      cols += ", CAST(COALESCE(" + e + ", 0) AS VARCHAR) AS f" + std::to_string(k);
    }
    pq::TableView tv(std::get<kTrackBq>(c).query(select(s, cols, w, " GROUP BY 1")));
    const pq::Col gc = tv.col("g");
    std::vector<pq::Col> fc;
    fc.reserve(cells.size());
    for (std::size_t k = 0; k < cells.size(); ++k)
      fc.push_back(tv.col("f" + std::to_string(k)));
    Fps out;
    for (std::int64_t i = 0; i < tv.rows(); ++i) {
      const Ymd key = gc.i32(i, 0);
      assert(key > 0 && "audit: 远端组键为 null");
      Fp &v = out[key];
      assert(v.empty() && "audit: 远端组键重复");
      for (const pq::Col &f : fc)
        v.push_back(parse_i128(f.str(i)));
    }
    return out;
  }

  // 每组每栏一次 count; n = 各栏之和 (与 cells 取哪几栏无关)
  std::optional<Fps> cn(const Cells &cells, Grain g, Window w) const {
    Fps out;
    for (Ymd lo = w.lo; lo <= w.hi;) {
      const Ymd hi = g == Grain::Month ? std::min(base::last_day(base::ym_of(lo)), w.hi) : lo;
      Fp per(L.size(), 0);
      i128 n = 0;
      for (std::size_t t = 0; t < L.size(); ++t) {
        const auto k = std::get<kTrackCn>(c).count(L[t].name, lo, hi);
        if (!k)
          return std::nullopt;
        per[t] = *k, n += *k;
      }
      if (n > 0) {
        Fp &v = out[group_of(g, lo)];
        v.push_back(n);
        for (std::size_t k = 1; k < cells.size(); ++k)
          v.push_back(per[static_cast<std::size_t>(cells[k].col)]);
      }
      lo = base::add_days(hi, 1);
    }
    return out;
  }
};

// 一列逐值累加进各行所属日的基格: nn +1, s += 值
void accumulate(const arrow::ChunkedArray &col, [[maybe_unused]] Kind k, std::size_t nn, const std::vector<i128 *> &acc) {
  std::int64_t base = 0;
  for (const auto &chunk : col.chunks()) {
    dispatch(*chunk->type(), [&]<class A, class K>() {
      if constexpr (K::kind != Kind::Null) {
        assert(K::kind == k && "audit: 本地列类型与远端不符");
        K::each(static_cast<const A &>(*chunk), [&](std::int64_t i, i128 x) {
          i128 *v = acc[static_cast<std::size_t>(base + i)];
          ++v[nn];
          v[nn + 1] += x;
        });
      }
    });
    base += chunk->length();
  }
}

// 巨潮: 逐行按类型码定栏, 该栏的 nn 格 +1
void tally(const arrow::Table &t, const Cols &L, const std::vector<i128 *> &acc) {
  const auto type = t.GetColumnByName(api::cninfo::kFields[api::cninfo::kFieldType].name);
  assert(type && "audit: 本地分片缺类型码列");
  std::int64_t base = 0;
  for (const auto &chunk : type->chunks()) {
    const pq::Col k(chunk);
    for (std::int64_t i = 0; i < chunk->length(); ++i) {
      const std::string_view tab = api::cninfo::tab_of(k.null(i) ? std::string_view() : k.str(i));
      const auto c = std::ranges::find(L, tab, &Col::name);
      assert(c != L.end() && "audit: 本地行的栏不在 Cn::tabs");
      ++acc[static_cast<std::size_t>(base + i)][Cell{static_cast<int>(c - L.begin())}.at()];
    }
    base += chunk->length();
  }
}

std::vector<Ymd> days_of(const arrow::Table &t, const Spec &s, Ym ym) {
  const auto vd = t.GetColumnByName(s.vd);
  assert(vd && "audit: 本地分片缺 vd 列");
  std::vector<Ymd> out, part;
  out.reserve(static_cast<std::size_t>(t.num_rows()));
  for (const auto &chunk : vd->chunks()) {
    pq::Col(chunk).yyyymmdd_all(part);
    out.insert(out.end(), part.begin(), part.end());
  }
  Ymd prev = 0;
  for (const Ymd d : out)
    if (d != prev) {
      assert(d > 0 && "audit: 本地 vd 为 null");
      assert(base::ym_of(d) == ym && "audit: 行的 vd 不在所属月分片");
      prev = d;
    }
  return out;
}

// 本地: 一单元的全部槽一次并行读盘 → 逐日基格 (各槽日不相交)
class Local {
public:
  Local(const Unit &u, const Cols &L) : width_(1 + 2 * L.size()) {
    std::vector<Fps> parts(u.slots.size());
    base::exec::ForkJoin ex(base::exec::fit(parts.size()));
    ex.tasks(static_cast<int>(parts.size()), [&](int k, int) {
      const auto i = static_cast<std::size_t>(k);
      parts[i] = base(u.table->spec, L, *u.slots[i]);
    });
    for (Fps &p : parts) {
      days_.merge(p);
      assert(p.empty() && "audit: 两槽同日");
    }
  }

  void tally_days(Sheet &out) const {
    for (const auto &[d, fp] : days_) {
      Month &m = out.months.at(group_of(Grain::Month, d));
      m.rows += static_cast<std::int64_t>(fp[0]);
      ++m.days;
    }
  }

  Fps fps(const Cells &cells, Grain g, Window w) const {
    Fps out;
    for (auto it = days_.lower_bound(w.lo); it != days_.end() && it->first <= w.hi; ++it) {
      Fp &o = out[group_of(g, it->first)];
      o.resize(cells.size(), 0);
      for (std::size_t k = 0; k < cells.size(); ++k)
        o[k] += it->second[cells[k].at()];
    }
    return out;
  }

private:
  // 一槽读盘一次: 每行 n +1, 各列逐值累加 (巨潮按栏计数)
  Fps base(const Spec &s, const Cols &L, const Slot &sl) const {
    const auto t = read(*sl.sh);
    Fps out;
    if (t->num_rows() == 0) // 0 行 / 读不回 (已删): 本地全无, 与远端对不上即修
      return out;
    const std::vector<Ymd> d = days_of(*t, s, sl.ym());
    std::vector<i128 *> acc(d.size());
    i128 *cur = nullptr;
    for (std::size_t i = 0; i < d.size(); ++i) {
      if (i == 0 || d[i] != d[i - 1]) {
        Fp &b = out[d[i]];
        b.resize(width_, 0);
        cur = b.data();
      }
      acc[i] = cur;
      ++cur[0];
    }
    if (from<Cn>(s))
      tally(*t, L, acc);
    else
      for (std::size_t c = 0; c < L.size(); ++c)
        if (const auto col = t->GetColumnByName(L[c].name))
          accumulate(*col, L[c].kind, Cell{static_cast<int>(c)}.at(), acc);
    return out;
  }

  std::size_t width_;
  Fps days_;
};

// 一组两侧的格值 (缺组按全 0)
struct Probe {
  Ymd key;
  Fp l, r;
  bool bad() const { return l != r; }
};

Probe probe(Ymd k, const Fps &l, const Fps &r, std::size_t width) {
  const auto get = [&](const Fps &f) {
    const auto it = f.find(k);
    return it == f.end() ? Fp(width, 0) : it->second;
  };
  return {k, get(l), get(r)};
}

// 一组的差异行: 每个不一致的列格一行; 无列格差 → 只记行数一行
void emit(std::vector<Row> &out, const Cols &L, const Cells &cells, const Probe &p) {
  const std::int64_t ln = static_cast<std::int64_t>(p.l[0]), rn = static_cast<std::int64_t>(p.r[0]);
  const std::size_t n0 = out.size();
  for (std::size_t k = 1; k < cells.size(); ++k)
    if (p.l[k] != p.r[k])
      out.push_back({p.key, ln, rn, L[static_cast<std::size_t>(cells[k].col)].name, cells[k].sum, i128_str(p.l[k]), i128_str(p.r[k])});
  if (out.size() == n0)
    out.push_back({p.key, ln, rn});
}

// 不一致的月 → 差异行: 两侧皆非空则只就差异列查该月 (窗口 w) 的日级, 部分日不一致即落到这些日, 否则留月. 远端故障 → false
bool locate(const Remote &rm, const Local &lc, const Cells &all, const Probe &top, Window w, std::vector<Row> &out) {
  if (top.l[0] == 0 || top.r[0] == 0) {
    emit(out, rm.L, all, top);
    return true;
  }
  std::set<int> D;
  for (std::size_t k = 1; k < all.size(); ++k)
    if (top.l[k] != top.r[k])
      D.insert(all[k].col);
  const Cells cells = cells_of(rm.L, D);
  const std::optional<Fps> rf = rm.fps(cells, Grain::Day, w);
  if (!rf)
    return false;
  const Fps lf = lc.fps(cells, Grain::Day, w);
  std::set<Ymd> keys;
  for (const Fps *f : {&lf, &*rf})
    for (const auto &[k, _] : *f)
      keys.insert(k);
  std::vector<Probe> bad;
  for (const Ymd k : keys)
    if (Probe p = probe(k, lf, *rf, cells.size()); p.bad())
      bad.push_back(std::move(p));
  if (bad.empty() || bad.size() == keys.size()) {
    emit(out, rm.L, all, top);
    return true;
  }
  for (const Probe &p : bad)
    emit(out, rm.L, cells, p);
  return true;
}

} // namespace

struct Columns {
  std::once_flag once;
  Cols cols;
  Cells cells;
};

Frozen::Frozen(const Spec &s, const Round &r) : spec(s), slots(fund::slots(s, r)) {
  assert(audited(s) && "audit: 表不参与核对");
  std::erase_if(slots, [](const Slot &sl) { return sl.st != State::Frozen; });
  for (const Slot &sl : slots)
    versions[month_at(sl.ym())] += static_cast<std::uint64_t>(sl.sh->mtime.time_since_epoch().count());
}

std::vector<Unit> plan(const Frozen &f, const std::function<bool(Ymd)> &keep) {
  std::vector<Unit> out;
  const auto columns = std::make_shared<Columns>();
  for (const Slot &sl : f.slots) {
    if (!keep(month_at(sl.ym())))
      continue;
    const int year = base::year_of(sl.at);
    if (out.empty() || out.back().year != year)
      out.push_back({&f, columns, year});
    out.back().slots.push_back(&sl);
  }
  return out;
}

std::optional<Sheet> run(Client &c, const Unit &u) {
  assert(u.table && u.columns && !u.slots.empty());
  const Spec &s = u.table->spec;
  const Window w = u.window();
  assert(c.index() == s.src.index());
  Columns &columns = *u.columns;
  std::call_once(columns.once, [&] {
    columns.cols = cols_of(c, s, w);
    std::set<int> every;
    for (std::size_t k = 0; k < columns.cols.size(); ++k)
      every.insert(static_cast<int>(k));
    columns.cells = cells_of(columns.cols, every);
  });
  const Cells &all = columns.cells;
  const Remote rm{c, s, columns.cols};

  // 月级: 远端整单元一次 (Bq 一次查询 / Cn 逐月逐栏 count) 与本地读盘重叠
  auto rf = std::async(std::launch::async, [&] { return rm.fps(all, Grain::Month, w); });
  const Local lc(u, columns.cols);

  Sheet out;
  for (const Slot *sl : u.slots)
    out.months[month_at(sl->ym())];
  lc.tally_days(out);

  const std::optional<Fps> rmf = rf.get();
  if (!rmf)
    return std::nullopt;
  const Fps lmf = lc.fps(all, Grain::Month, w);
  for (const auto &[k, _] : out.months) {
    const Probe top = probe(k, lmf, *rmf, all.size());
    if (!top.bad())
      continue;
    const Ym m = base::ym_of(k);
    if (!locate(rm, lc, all, top, {std::max(base::first_day(m), w.lo), std::min(base::last_day(m), w.hi)}, out.rows))
      return std::nullopt;
  }
  return out;
}

std::string label(const Unit &u) { return u.table->spec.name + " " + std::to_string(u.year); }

std::vector<Task> repair(const Frozen &f, const Sheet &t) {
  // 行与槽同序: 月表的日差异归月, 日表的月差异展开到该月全部冻结日。
  std::vector<Task> out;
  auto it = f.slots.begin();
  Ymd prev = 0;
  for (const Row &row : t.rows) {
    const Ymd key = f.spec.shape == Shape::Month ? group_of(Grain::Month, row.key) : row.key;
    if (key == prev)
      continue;
    assert(key > prev);
    prev = key;
    while (it != f.slots.end() && it->at < key)
      ++it;
    assert(it != f.slots.end() && overlap(key, it->at) && "repair: 差异键不在冻结槽里");
    while (it != f.slots.end() && overlap(key, it->at)) {
      out.push_back(it->replace(f.spec));
      ++it;
    }
  }
  return out;
}

Book::Book() {
  for (const disk::Key &k : disk::list(disk::FundAuditSheet)) // 读不回的已删: 该表当未核
    if (Sheet s; disk::load_json(disk::FundAuditSheet, k, s))
      sheets_[k.name] = std::move(s);
}

void Book::put(const Unit &u, Sheet part, const std::string &at) {
  const Frozen &f = *u.table;
  Sheet &t = sheets_[f.spec.name];
  std::erase_if(t.rows, [&](const Row &r) { return part.months.contains(group_of(Grain::Month, r.key)); });
  for (auto &[k, m] : part.months) {
    m.at = at;
    m.ver = f.versions.at(k);
    t.months[k] = m;
  }
  t.rows.insert(t.rows.end(), std::make_move_iterator(part.rows.begin()), std::make_move_iterator(part.rows.end()));
  std::ranges::stable_sort(t.rows, {}, &Row::key);
  disk::write_json(disk::FundAuditSheet, {.name = f.spec.name}, t);
}

void Book::clear(const Spec &s) {
  Sheet &t = sheets_[s.name];
  t = {};
  disk::write_json(disk::FundAuditSheet, {.name = s.name}, t);
}

Sheet Book::sheet(const Frozen &f) const {
  Sheet out;
  const auto it = sheets_.find(f.spec.name);
  if (it == sheets_.end())
    return out;
  for (const auto &[k, m] : it->second.months)
    if (const auto v = f.versions.find(k); v != f.versions.end() && v->second == m.ver)
      out.months.insert({k, m});
  for (const Row &row : it->second.rows)
    if (out.months.contains(group_of(Grain::Month, row.key)))
      out.rows.push_back(row);
  return out;
}

} // namespace data::fund::audit
