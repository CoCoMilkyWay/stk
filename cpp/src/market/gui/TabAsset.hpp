// TabAsset — 资产表 (列定义一张表: 格 / 排序 / 名次底色 / 截面分析同源) + 右栏 行情 / 公告 / 统计
//   近况列 (涨幅 / Δ5日线) = Lines 右表同一核 market::quote::recent_of: 新浪当日接上价格库的日脊末段; 快照 / 价格库发布只重填这两列 (行与其余列不动)
//   走势列 (板块与涨幅之间) = Lines 右表走势列同一件 SparkCol (涨跌幅, A 股横轴, 日轴 = 右栏日内档), 逐行按源留, 画到才算
//   列 / 格 / 名次底色 / 表头排序 = 各表同一套 (lib/kit/table/Sheet.hpp, kit::rank_by / sheet_order); 估值列 (PE / PB / PS / PCF) 显示倍数, 键 = 倒数的收益率 (同股息高为好)
//   公告页 = 选中标的的公告 (data/asset/Notice.hpp 月件): 按月分段, 类按钮筛 (默认藏程序类) + 标题搜索, 双击一行 = 浏览器开附件
//   简称前 = 风控标志 (beta/gui/RiskBadge.hpp risk_mark; 全市场标定, 同 Board / 行情页右表)

#pragma once

#include "data/asset/Asset.hpp"
#include "data/asset/Info.hpp"
#include "lib/base/thread/Stage.hpp"
#include "lib/kit/table/Sheet.hpp"
#include "lib/rule/Sec.hpp"
#include "market/gui/Chart.hpp"
#include "market/gui/Notice.hpp"

#include <array>
#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace beta::app {
class RiskHub;
}

namespace market::gui {

// 过滤条件: 多选, 空集合 = 不过滤 (全选)
struct AssetFilter {
  std::set<int> st;               // 0=正常 1=ST 2=*ST (GetStLevel 口径)
  std::set<int> listed{0};        // 0=在市 1=退市 (out_date 是否为 0); 默认在市
  std::set<rule::Board> board;    // 板块 (lib/rule/Sec.hpp)
  std::set<std::string> industry; // 申万一级行业代码 (ind_code)
  std::string search;             // 代码 / 简称子串
  bool operator==(const AssetFilter &) const = default;
};

// 格的输入: 任一变 → 整表重填
struct AssetCellsKey {
  uint64_t generation = 0; // Asset::generation
  size_t assets = 0;       // Asset::items.size()
  size_t infos = 0;        // stock_info.size() (基本面首次载入)
  AssetFilter filter;
  kit::SheetStyle style;
  bool operator==(const AssetCellsKey &) const = default;
};
// 行情列 (近况 / 走势) 的输入 (各源的身份) = 格的部分键: 变 → 只重填近况列 (行与其余列不动; 走势列逐行按源留), 走势排序重排
struct AssetQuoteKey {
  std::shared_ptr<const quote::Tape> tape;  // 全史到达或逐出
  std::shared_ptr<const Tails> tails;       // 个股的日脊末段 (价格库变才换)
  std::shared_ptr<const quote::Days> today; // 个股的当日 (Today::days[kStock]; 新浪每份一换: 快照 / 补分钟根)
  bool operator==(const AssetQuoteKey &) const = default;
  bool same(const AssetQuoteKey &o, uint32_t id) const {
    const auto day = [id](const auto &d) { return d && id < d->size() ? (*d)[id].get() : nullptr; };
    return tails == o.tails && day(today) == day(o.today) && (tape == o.tape || (tape && o.tape && tape->line(id) == o.tape->line(id)));
  }
};
// 过滤后的行与全部格 (SheetGrid; 表格与截面分析共用; 每帧只画可见行): 名次 = 过滤后 pool 内, 只能跟行一起重填.
//   行统计 (交易日 / 逐笔) 要遍历帧目录整列, 取自扫描一次算好的 Asset::asset_stats. 只缓存格的文本 / 键, 不缓存 StockInfo 指针 (基本面可能整体重载)
struct AssetCells : kit::SheetGrid {
  std::vector<size_t> ids; // [行] asset_id (过滤后, 资产序)
  mutable std::vector<SparkLast> last;
};
// 显示序的输入: 格 (SheetStage::gen) + 表头排序
struct AssetOrderKey {
  uint64_t cells = 0;
  kit::SheetSort sort;
  uint64_t spark = 0;
  bool operator==(const AssetOrderKey &) const = default;
};

struct AssetStatsKey {
  uint64_t gen; // 静态列随整表, 行情列随局部重填
  int col;
  bool operator==(const AssetStatsKey &) const = default;
};
struct AssetStats {
  struct Board {
    std::string name;
    double mean, median, sd;
    size_t n;
  };
  struct Pie {
    std::string name;
    std::vector<std::string> labels;
    std::vector<float> counts;
  };
  struct End {
    std::string name;
    double value;
  };
  std::vector<Board> boards;
  std::vector<End> top, bottom;
  std::vector<Pie> pies; // 首张全体, 其后按板块
  double lo = 0, hi = 0, bin = 0, ymax = 0;
  std::vector<double> hx, hy, cx, pdf, cdf;
};

// 公告页: 选中标的的全部公告 (与行情页同一份 StockState::notices) ⇒ 筛出的行 ← (公告代, 类位, 搜索)
struct NoticeRowsKey {
  uint64_t notices = 0; // StockState::notices.gen
  unsigned cats = 0;
  std::string search;
  bool operator==(const NoticeRowsKey &) const = default;
};
inline constexpr unsigned kNoticeAll = (1u << data::asset::kNoticeCats) - 1;

struct TabAssetState {
  AssetFilter filter;
  std::array<char, 256> search_buf{};                                               // 搜索框
  base::Stage<size_t, std::vector<std::pair<std::string, std::string>>> industries; // 行业下拉 (ind_code, 名): stock_info.size() → 扫出 (基本面晚到 → 重扫)

  int selected_asset = -1; // 点中的行 (asset_id), Quotes 页看它
  kit::SheetSort sort;     // 表头排序 (表内读到的; 表前的显示序沿用上帧的)

  // 右栏: 行情 (选中标的) / 公告 (选中标的) / 统计 (选中列的截面分析); 点格子在统计页才切列
  bool quotes_page = true;
  int selected_column_idx = -1; // 截面分析的列 (-1 = 无)
  bool show_right_panel = true;
  StockState stock;

  unsigned notice_cats = kNoticeAll & ~(1u << static_cast<unsigned>(data::asset::NoticeCat::Routine)); // 公告页显示的类 (位, 默认藏程序类)
  std::string notice_search;                                                                           // 标题子串
  base::Stage<NoticeRowsKey, std::vector<int64_t>> notice_rows;                                        // [显示行] ≥ 0 = notices 下标, < 0 = 月头 (−Ym)

  kit::SheetStage<AssetCellsKey, AssetQuoteKey, AssetCells> cells; // 格 (整表 ⇄ 行情列)
  SparkCol spark;                                                  // 走势列 (逐行按源留, 画到 / 排序到才算)
  base::Stage<AssetOrderKey, std::vector<size_t>> order;           // [显示位] 行 (cells 的行下标)
  base::Stage<AssetStatsKey, AssetStats> stats;
};

void render_tab_asset(
    data::asset::Asset &asset,
    const data::asset::Info &info,
    TabAssetState &ui,
    app::MarketHub &mk,
    const beta::app::RiskHub &risk);

} // namespace market::gui
