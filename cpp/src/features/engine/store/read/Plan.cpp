#include "features/engine/store/read/Plan.hpp"

namespace features::store {

Source Source::raw(LibId lib, size_t level, std::vector<size_t> cols, bool carry) {
  Source s{.lib = lib, .level = level, .cur = true, .carry = carry};
  s.cs.vts.assign(cols.size(), data::orders::kValidAll);
  s.cs.io = std::move(cols);
  return s;
}

void project_rows(Source &s, size_t grid, size_t rows) {
  s.row.resize(rows);
  s.at.clear();
  s.cur = s.carry = false;
  for (size_t t = 0; t < rows; ++t) {
    s.row[t] = static_cast<int32_t>(level_asof(s.level, s.settle, grid, false, t));
    s.cur |= s.row[t] >= 0;
    s.carry |= s.row[t] < 0;
  }
}

Source daily_source(LibId lib, std::vector<size_t> cols) {
  assert(!cols.empty());
  Source s = Source::raw(lib, L_1day, std::move(cols), false);
  const auto *fields = level_info(lib_tier(lib), L_1day).fields;
  s.settle = fields[s.cs.io.front()].settle;
  for ([[maybe_unused]] size_t col : s.cs.io)
    assert(fields[col].settle == s.settle);
  project_rows(s, L_1day, 1);
  return s;
}

void tail_rows(Source &s, size_t grid, bool carry) {
  const size_t R = level_valid_rows(s.level);
  s.row.clear();
  s.at.resize(R);
  for (size_t r = 0; r < R; ++r)
    s.at[r] = static_cast<uint32_t>(s.settle ? level_valid_rows(grid) : level_row_of_sec(grid, level_end_sec(s.level, r) - 1));
  s.cur = true;
  s.carry = carry && level_asof(s.level, s.settle, grid, false, 0) < 0;
}

} // namespace features::store
