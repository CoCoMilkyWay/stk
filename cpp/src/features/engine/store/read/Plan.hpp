#pragma once

#include "features/engine/schema/Levels.hpp"
#include "features/engine/schema/MetaCol.hpp"
#include "features/engine/schema/Schema.hpp"
#include "lib/base/time/Date.hpp"
#include <cassert>
#include <cstdint>
#include <utility>
#include <vector>

namespace features::store {

class Reader;

// ---- 段: 平面一个 j. 日内层 1 天, L_1day 连续 kDaySegDays 个交易日 (日频序列成段); 段行数 = 每日有效行 × 段天数 ----
inline constexpr size_t kDaySegDays = 255;
inline constexpr size_t seg_days(size_t level) { return level == L_1day ? kDaySegDays : 1; }
inline constexpr size_t seg_rows(size_t level) { return level_valid_rows(level) * seg_days(level); }

// 日轴一天: 当日 + 承接日 (日轴上前一日, 0 = 轴首) + 两日各自落了盘的库 (日轴规划时一次判定, 装载时 O(1) 查位)
struct Day {
  base::Ymd date = 0, prev = 0;
  LibMask has = 0, has_prev = 0;
};
// 段序: [段][days] 平铺; dates 0 = 尾段空位 (整天作废, has = 0); has_prev[i] = 日轴上前一日的 has
struct SegPlan {
  size_t days = 1;
  std::vector<base::Ymd> dates, prev;
  std::vector<LibMask> has, has_prev;
  std::vector<uint16_t> month;  // months 下标
  std::vector<uint8_t> weekday; // Mon=0 .. Sun=6
  size_t size() const { return dates.size() / days; }
  Day day(size_t i) const { return {dates[i], prev[i], has[i], has_prev[i]}; }
};

// 源 = 同 (库, 层, 盘后) 的一组值列: 一天一次选列读 (cs 末位带该层 ts_valid), 行映射二选一 (row gather / at scatter)
// 读端 (平面) 与写端上游读 (core::Cs 旁读 / pool::Panel 池成员位) 同一份: 跨库跨层一律 level_asof, 不另写特例
struct Source {
  LibId lib = kAllBar; // 平面 a ← 该库轴 Readers::ids[lib][a] (nullptr = 同轴)
  size_t level = L_1min;
  bool settle = false;        // 盘后列 (FieldInfo::settle) 或按前一交易日读的列 (read_plan prior): emit 晚于同层盘中列, 盘中网格 as-of 恒落前一交易日
  metacol::ColumnSet cs;      // 值列 (+ 门控列)
  std::vector<uint32_t> slot; // [cs.n()] 值列 → 平面列
  std::vector<int32_t> row;   // 网格行: [网格每日有效行] → 源行; -1 = 前一交易日末行
  std::vector<uint32_t> at;   // 尾部行: [源层有效行] → 网格行 (行末秒 − 1 所在; 盘后 = 网格有效行数, 收盘之后)
  bool cur = false;           // 读当日 (网格: row 含 ≥ 0; 尾部: 恒读)
  bool carry = false;         // 读前一交易日 (网格: row 含 -1; 尾部: 要承接且开盘 as-of 落在前日)
  struct Position {
    size_t r;
    bool prev;
  };
  Position position(size_t t) const {
    const int32_t x = row[t];
    return x < 0 ? Position{level_valid_rows(level) - 1, true} : Position{static_cast<size_t>(x), false};
  }
  static Source raw(LibId lib, size_t level, std::vector<size_t> cols, bool carry) {
    Source s{.lib = lib, .level = level, .cur = true, .carry = carry};
    s.cs.vts.assign(cols.size(), data::orders::kValidAll);
    s.cs.io = std::move(cols);
    return s;
  }
};
// 网格行 (盘中): 网格层 grid 的 rows 个行 → level_asof(源层, 源盘后, grid, 盘中, t)
inline void project_rows(Source &s, size_t grid, size_t rows) {
  s.row.resize(rows);
  s.at.clear();
  s.cur = s.carry = false;
  for (size_t t = 0; t < rows; ++t) {
    s.row[t] = static_cast<int32_t>(level_asof(s.level, s.settle, grid, false, t));
    s.cur |= s.row[t] >= 0;
    s.carry |= s.row[t] < 0;
  }
}
// 日常量 (笼 / 成员位) 只读原值，不做额外门控。
inline Source daily_source(LibId lib, std::vector<size_t> cols) {
  assert(!cols.empty());
  Source s = Source::raw(lib, L_1day, std::move(cols), false);
  const auto *fields = level_info(lib_tier(lib), L_1day).fields;
  s.settle = fields[s.cs.io.front()].settle;
  for ([[maybe_unused]] size_t col : s.cs.io)
    assert(fields[col].settle == s.settle);
  project_rows(s, L_1day, 1);
  return s;
}
// 尾部行: 源行 r → 网格层 grid 中含 level_end_sec(源层, r) − 1 的行; 盘后列 → 收盘之后 (网格末哨兵位 = 有效行数);
// 承接 = carry 且网格开盘首行的 as-of 落在前一交易日 (该时刻源层尚无当日行, 已知值 = 前日末行)
inline void tail_rows(Source &s, size_t grid, bool carry) {
  const size_t R = level_valid_rows(s.level);
  s.row.clear();
  s.at.resize(R);
  for (size_t r = 0; r < R; ++r)
    s.at[r] = static_cast<uint32_t>(s.settle ? level_valid_rows(grid) : level_row_of_sec(grid, level_end_sec(s.level, r) - 1));
  s.cur = true;
  s.carry = carry && level_asof(s.level, s.settle, grid, false, 0) < 0;
}
// 读计划: 一组 ColRef → 网格层上的平面列 (GUI 线程构建, 见 store::read_plan); 源库 = 列所在库, 主库在 ReadScope
struct ReadPlan {
  size_t level = L_1min;    // 网格层 (尾部行: 定 at 与开盘承接)
  std::vector<ColRef> cols; // [平面列]
  std::vector<Source> srcs;
  size_t n() const { return cols.size(); }
};
// 资产不在该库轴 (Readers::ids 的值): 平面格 = 无源
inline constexpr uint32_t kAbsent = UINT32_MAX;
// 平面列 c 第 t 行的源视图: 值行 v / 同层门控行 g (nullptr = 不门控) / A → 源库轴 ids (nullptr = 同轴) / 门控语义; v nullptr = 无源
struct RowView {
  const FeatureFloat *v = nullptr, *g = nullptr;
  const uint32_t *ids = nullptr;
  data::orders::ValidType vt = data::orders::kValidAll;
  // 格 a (A 轴) → 源格 x (+ 门控值, 不门控 = 1); 无源 / 资产不在该库轴 → false
  bool get(size_t a, FeatureFloat &x) const {
    if (!v)
      return false;
    const uint32_t i = ids ? ids[a] : static_cast<uint32_t>(a);
    if (i == kAbsent)
      return false;
    x = v[i];
    return true;
  }
  bool get(size_t a, FeatureFloat &x, float &gv) const {
    if (!get(a, x))
      return false;
    gv = g ? static_cast<float>(g[ids ? ids[a] : a]) : 1.f;
    return true;
  }
};

// 库集各库 reader + A 轴 → 该库轴映射 (nullptr = 同轴; 库集外 nullptr). 哪天哪库有数据归日轴 (Day::has), 不归 reader
struct Readers {
  PerLib<const Reader *> rd{};
  PerLib<const uint32_t *> ids{};
  const Reader &of(LibId l) const {
    assert(rd[l] && "库不在库集内");
    return *rd[l];
  }
};

} // namespace features::store
