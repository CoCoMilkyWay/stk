#pragma once

#include "data/engine/asset/Asset.hpp"
#include "data/gui/tab/TabEncode.hpp"
#include "shared/gui/table/Sheet.hpp"

#include <vector>

namespace data::gui::detail {

enum class GapSource { Archive,
                       Orders };

template <class Rows, class Key>
const std::vector<size_t> &sorted_rows(GapTable<Rows> &table, const Key &key) {
  const kit::SheetSort sort = kit::sheet_sort();
  table.order.update({table.scan.gen, sort}, [&](std::vector<size_t> &rows) {
    rows = table.scan.val.rows;
    kit::sheet_order(rows, sort, [&](size_t i) { return key(i, sort.col); });
  });
  return table.order.val;
}

void asset_table(const char *table_id, const asset::Asset &asset, GapTable<GapRows> &table, GapSource source, const char *what);
void date_table(const char *table_id, const asset::Asset &asset, GapTable<DateRows> &table, GapSource source, const char *what);
void gap_tables(TabEncodeState &ui, const asset::Asset &asset);
void checks(app::DataHub &hub, TabEncodeState &ui, const asset::Asset &asset);
void controls(app::DataHub &hub, TabEncodeState &ui, const asset::Asset &asset);

} // namespace data::gui::detail
