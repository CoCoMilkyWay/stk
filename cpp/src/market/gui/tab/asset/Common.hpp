#pragma once

#include "imgui.h"                  // IWYU pragma: export
#include "lib/base/text/Format.hpp" // IWYU pragma: export
#include "market/gui/tab/TabAsset.hpp"
#include "shared/gui/chart/Palette.hpp" // IWYU pragma: export
#include "shared/gui/table/Sheet.hpp"   // SheetCol / SheetCell / draw_cell
#include "shared/gui/widget/Widget.hpp" // IWYU pragma: export

#include <span>
#include <string_view>

namespace market::gui::detail {

// 0 = 正常 (含无基本面), 1 = ST, 2 = *ST (退市风险警示); st = cn_stock_status.st_status 原值
inline int st_level(const data::asset::StockInfo *info) { return info ? info->st : 0; }

// 一行的取数源: 资产 + 基本面 (无 = nullptr) + 行统计 + 近况
struct Row {
  const data::asset::Item &a;
  const data::asset::StockInfo *info;
  const data::asset::Asset::AssetStats &s;
  Recent rc;
};

// 文本 (只排序, 左对齐) / 分类 (饼图, 左对齐) / 数值 (分布 + 排名, 右对齐) / 走势 (格内迷你图, 画到才算; 不排序, 无截面分析)
enum class Kind { Text,
                  Cat,
                  Number,
                  Spark };
// 一列: num = 排序 / 名次 / 统计同一个键 (数值升序; NaN = 无可比值, 排序恒末, 不铺底色); 无 num = 按格文本排;
//   good = 名次底色口径 (kit::rank_by: +1 = 高为好, −1 = 低为好, 0 = 不铺)
struct Column {
  kit::SheetCol col; // 表头 / 说明 (首行 = Statistics 标题)
  Kind kind;
  int good;
  const char *fmt;                             // Number 的默认格式
  double (*num)(const Row &);                  // 键
  std::string_view (*text)(const Row &);       // Text / Cat 的文本 ("-" = 无)
  kit::NumCell (*cell)(const Row &, double v); // 格文本 (v = num); 空 = Number 按 fmt, 其余按 text
  void (*hover)(const Row &);                  // 悬停格的补充; 空 = 无
  bool part = false;                           // 行情列 (SheetGrid::part): 只读近况 (随快照 / 价格库发布重填)
};

extern const std::span<const Column> kColumns;
const data::asset::StockInfo *find_info(const data::asset::Item &asset, const data::asset::StockInfos &stocks);
Row make_row(const data::asset::Asset &asset, const data::asset::StockInfos &stocks, const Frame &quotes, size_t id);
kit::SheetCell cell_of(const Column &column, const Row &row);

void sync_view(TabAssetState &ui, const data::asset::Asset &asset, const data::asset::StockInfos &stocks, const app::MarketHub &market, const std::vector<base::Ymd> &days);
void filter_bar(TabAssetState &ui, const std::vector<data::asset::Item> &assets, const data::asset::StockInfos &stocks);
void data_table(const data::asset::Asset &asset, const data::asset::StockInfos &stocks, TabAssetState &ui, const app::MarketHub &market, const std::vector<base::Ymd> &days,
                const beta::app::RiskHub &risk);
void notice_page(TabAssetState &ui, const data::asset::Asset &asset, const data::asset::Info &info);
void cross_section(const data::asset::Asset &asset, const data::asset::StockInfos &stocks, TabAssetState &ui);

} // namespace market::gui::detail
