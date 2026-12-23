#include "features/engine/pool/Panel.hpp"
#include "data/engine/fund/Axis.hpp"
#include "features/engine/fund/Panel.hpp"
#include "features/engine/pool/Select.hpp" // 子池成员: all 库选股表
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/read/Catalog.hpp"
#include "features/engine/store/read/Load.hpp" // 上游读: Source / load_src / src_row (与读端同一份)

#include <algorithm>
#include <cassert>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace features::pool {

namespace {

// all: 全轴逐日成员位 [date_i][global] = 当日活跃
std::vector<uint8_t> live_members(const fund::Panel &fund, std::span<const base::Ymd> dates, size_t n) {
  std::vector<uint8_t> full(dates.size() * n);
  for (size_t i = 0; i < dates.size(); ++i)
    fund.live(dates[i], std::span(full).subspan(i * n, n));
  return full;
}

// 上游库 up 的 L_1day 列 col 在本库日 D 的盘中 as-of (盘后列 → D−1 收盘行, 盘中列 → D 行) > 0.5 → [date_i][上游轴下标]
// NaN (范围外) → 0 (本 TU precise-math)
std::vector<uint8_t> parent_bits(const store::Lib &up, size_t col, std::span<const base::Ymd> dates) {
  assert(up.ready() && "上游库未建: 先算上游库");
  const store::Source s = store::daily_source(up.id, {col});
  assert(s.cur != s.carry && "L_1day 单行: as-of 落当日或前一交易日其一");

  store::Reader reader(up);
  store::Readers rd;
  rd.rd[up.id] = &reader;
  store::IoSlot::Buf b;
  const size_t As = up.axis.size();
  (s.carry ? b.prev : b.cur).preallocate(As, s.level, 1);
  const LibMask bit = lib_bit(up.id);

  std::vector<uint8_t> bits(dates.size() * As);
  for (size_t i = 0; i < dates.size(); ++i) {
    assert(store::parent_covers(up.dates, s.carry, dates[i]) && "库日不在上游库日期轴 (或是其首日, 无 D−1)");
    const base::Ymd src = s.carry ? up.dates[base::lower(up.dates, dates[i]) - 1] : dates[i];
    assert(reader.has_date(src) && "上游库缺这天: 先把上游库算完");
    store::load_src(rd, s, store::Day{dates[i], s.carry ? src : 0, s.cur ? bit : 0, s.carry ? bit : 0}, s.cs.io, b);
    assert(!reader.stale() && "上游库判废 (头不符): 重算上游库");
    size_t r = 0;
    const store::Reader::DayColumns *dc = store::src_row(s, b, 0, r);
    assert(dc && "上游库无源");
    const FeatureFloat *row = dc->col(0) + r * As;
    for (size_t a = 0; a < As; ++a)
      bits[i * As + a] = static_cast<float>(row[a]) > 0.5f;
  }
  return bits;
}

} // namespace

Panel Panel::build(LibId lib, const fund::Panel &fund, std::span<const base::Ymd> dates, const store::Lib &old, const Tmp *tmp) {
  assert(!dates.empty() && std::is_sorted(dates.begin(), dates.end()));
  assert((!old.ready() || old.id == lib) && "旧清单不是本库");
  Panel p;
  p.dates_.assign(dates.begin(), dates.end());

  // 全轴逐日成员 [date_i][global]: 根 (all 定轴库) = 当日活跃; 子池定轴库 = all 库选股表; 随轴库 = 同池定轴库 cs_valid; 上游轴外 = 不在池
  const std::optional<store::LibParent> parent = store::lib_parent(lib);
  const size_t n = data::fund::asset_axis().size();
  std::vector<uint8_t> full;
  store::Lib up;
  if (!parent)
    full = live_members(fund, dates, n);
  else if (store::axis_lib(lib) != lib) {
    up = store::load_lib(parent->lib);
    const std::vector<uint8_t> bits = parent_bits(up, level_col(up.tier(), L_1day, "cs_valid"), dates);
    const size_t As = up.axis.size();
    full.assign(dates.size() * n, 0);
    for (size_t i = 0; i < dates.size(); ++i)
      for (size_t a = 0; a < As; ++a)
        full[i * n + up.axis.global(a)] = bits[i * As + a];
  } else {
    up = store::load_lib(parent->lib);
    assert(up.ready() && "上游库未建: 先算上游库");
    // 实盘 / 单日只读源行那一日 (picks_at); 多日走进程级选股表 (随原料带增量补); 两路同一份核, 成员逐位相同
    const std::atomic<bool> never{false};
    base::Progress quiet; // 选股表随原料带增量补 (多为沿用进程级那份): 不取消, 不报进度
    auto rows = store::landed_dates(up);
    if (tmp) {
      assert((tmp->dates.empty() || rows.empty() || rows.back() < tmp->dates.front()) && "临时日须接在已落盘日之后");
      rows.insert(rows.end(), tmp->dates.begin(), tmp->dates.end());
    }
    const std::shared_ptr<const Picks> pk = !tmp && dates.size() > 1 ? picks(up, rows, never, quiet) : nullptr;
    assert((tmp || dates.size() == 1 || pk) && "上游库判废 (头不符): 重算上游库");
    full.assign(dates.size() * n, 0);
    std::vector<Aid> one;
    for (size_t i = 0; i < dates.size(); ++i) { // 只读上游 D 之前的调仓行: D−1 (上游轴 + 临时日上 D 之前的末日) 须已落盘 / 是临时日
      const size_t k = base::lower(up.dates, dates[i]);
      assert(parent->prev && k > 0 && "库日不晚于上游库首日 (无 D−1)");
      assert(((tmp && base::lower(tmp->dates, dates[i]) > 0) || store::Reader::has_date(up.id, up.dates[k - 1])) && "上游库缺 D−1: 先把上游库算完");
      if (!pk)
        one = picks_at(up, rows, lib_pool(lib), dates[i], tmp ? *tmp : Tmp{});
      for (const Aid a : pk ? pk->of(lib_pool(lib), dates[i]) : std::span<const Aid>(one))
        full[i * n + up.axis.global(a)] = 1;
    }
  }

  // 自然轴: 根 = 全部标的; 其余 = dates 内进过池的
  std::vector<uint32_t> natural;
  for (size_t g = 0; g < n; ++g) {
    bool in = !parent;
    for (size_t i = 0; i < dates.size() && !in; ++i)
      in = full[i * n + g] != 0;
    if (in)
      natural.push_back(static_cast<uint32_t>(g));
  }
  assert(!natural.empty() && "池在区间内为空");

  p.axis_ = old.ready() ? old.axis : data::fund::pool_axis(natural);
  assert((store::axis_lib(lib) == lib || data::fund::axis_within(p.axis_, up.axis)) && "随轴库轴须 ⊆ 同池定轴库清单轴 (续算: 定轴库换过轴就全量重算本库)");
  std::vector<uint32_t> out;
  for (const uint32_t g : natural)
    if (p.axis_.sub_of(g) == p.axis_.size())
      out.push_back(g);
  std::ranges::set_union(old.outside, out, std::back_inserter(p.outside_));
  const size_t A = p.axis_.size();
  p.member_.resize(dates.size() * A);
  for (size_t i = 0; i < dates.size(); ++i)
    for (size_t s = 0; s < A; ++s)
      p.member_[i * A + s] = full[i * n + p.axis_.global(s)];
  return p;
}

const uint8_t *Panel::row(base::Ymd d) const {
  const size_t di = base::index(dates_, d);
  assert(di < dates_.size() && "pool: 该日不在本池日期轴");
  return member_.data() + di * axis_.size();
}

bool Panel::in_pool(size_t sub, base::Ymd d) const {
  assert(sub < axis_.size());
  return row(d)[sub] != 0;
}

} // namespace features::pool
