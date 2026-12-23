#include "lib/base/text/Pinyin.hpp" // 首字母搜索
#include "market/app/hub/MarketHub.hpp"
#include "market/gui/tab/asset/Common.hpp"

#include <array>
#include <cassert>
#include <numeric>

namespace market::gui::detail {

namespace {

bool shown(const data::asset::Item &asset, const data::asset::StockInfo *info, const AssetFilter &f) {
  if (!f.st.empty() && !f.st.count(st_level(info)))
    return false;
  // 无基本面 = 在市与否不明, 设了在市条件即不过
  const int listed = !info ? -1 : (info->out_date ? 1 : 0);
  if (!f.listed.empty() && (listed < 0 || !f.listed.count(listed)))
    return false;
  if (!f.board.empty() && !f.board.count(rule::board_of(asset.asset_code)))
    return false;
  if (!f.industry.empty() && (!info || !f.industry.count(info->ind_code)))
    return false;
  return f.search.empty() || asset.asset_code.find(f.search) != std::string::npos ||
         (info && (info->name.find(f.search) != std::string::npos || base::pinyin::initials_match(info->name, f.search)));
}

// 表行逐列填格 (part = 只填行情列)
void fill_row(AssetCells &o, size_t i, const Row &r, bool part) {
  kit::SheetCell *out = o.row(i);
  for (size_t c = 0; c < kColumns.size(); ++c)
    if (!part || kColumns[c].part)
      out[c] = cell_of(kColumns[c], r);
}
// 整表: 列 = kColumns; 过滤 (资产序) → 逐行逐列填格. 名次 (过滤后 pool 内, rank_by 并列取中) / 最宽随后由 SheetGrid::settle 定:
//   用名次而非数值归一化: 估值 / 市值重尾, min-max 染色会被几个极端值压成一片同色; 并列取中: 股息成片的 0 不被摊成渐变
void fill_cells(AssetCells &o, const data::asset::Asset &asset, const data::asset::StockInfos &stock_info, const Frame &quotes, const AssetFilter &filter) {
  assert(asset.asset_stats.size() == asset.items.size());
  for (const Column &c : kColumns)
    o.col(c.col, c.good, c.part);
  for (size_t id = 0; id < asset.items.size(); ++id)
    if (shown(asset.items[id], find_info(asset.items[id], stock_info), filter))
      o.ids.push_back(id);
  o.cells.assign(o.ids.size() * o.nc(), {});
  o.last.resize(o.ids.size());
  for (size_t i = 0; i < o.ids.size(); ++i)
    fill_row(o, i, make_row(asset, stock_info, quotes, o.ids[i]), false);
}

// 显示序 (按表头排序 s, sheet_order 同 Lines 右表): 走势列 → 按 spark(i) (线末值), 其余 → 格的排序键 (cell_key: 键, 无键按格文本); 原序 = 资产序
template <class Lead>
void fill_order(std::vector<size_t> &o, const AssetCells &cs, const kit::SheetSort &s, const Lead &spark) {
  assert(s.col < static_cast<int>(kColumns.size()));
  o.resize(cs.ids.size());
  std::iota(o.begin(), o.end(), size_t{0});
  sheet_order(o, s, [&](size_t i) { return kColumns[s.col].kind == Kind::Spark ? kit::SheetKey(spark(i)) : kit::cell_key(cs.row(i)[s.col]); });
}

} // namespace

// 格 → 显示序 (三级: 快照只重填行情列, 排序只重排, 都不重填其余格; 表格与截面分析共用)
void sync_view(TabAssetState &ui, const data::asset::Asset &asset, const data::asset::StockInfos &stock_info, const app::MarketHub &mk, const std::vector<base::Ymd> &days) {
  const Frame &q = mk.now();
  const AssetQuoteKey qk{q.view ? q.view->tape[kStock] : nullptr, q.live.days[kStock]};
  const auto some = [&](AssetCells &o) {
    for (size_t i = 0; i < o.ids.size(); ++i) {
      if (qk.same(ui.cells.part, static_cast<uint32_t>(o.ids[i])))
        continue;
      o.last[i] = {};
      fill_row(o, i, make_row(asset, stock_info, q, o.ids[i]), true);
    }
    return true;
  };
  const AssetCells &c = ui.cells.update(
      AssetCellsKey{asset.generation, asset.items.size(), stock_info.size(), ui.filter, kit::SheetStyle::now()}, qk,
      [&](AssetCells &o) { fill_cells(o, asset, stock_info, q, ui.filter); }, some,
      [](const AssetCells &o) { return std::array<size_t, 2>{0, o.ids.size()}; });
  spark_begin(ui.spark, mk, OverlayAxis{.kind = kOverlayIntra, .days = days});
  const int col = ui.sort.col;
  const bool part = col >= 0 && kColumns[col].part, spark = col >= 0 && kColumns[col].kind == Kind::Spark;
  ui.order.update(AssetOrderKey{part ? ui.cells.gen : ui.cells.full.gen, ui.sort, spark ? ui.spark.gen : 0}, [&](std::vector<size_t> &o) {
    fill_order(o, c, ui.sort, [&](size_t i) {
      return spark_last(ui.spark, q.of({kStock, static_cast<uint32_t>(c.ids[i])}, quote::Depth::Tail), c.last[i]);
    });
  });
}

} // namespace market::gui::detail
