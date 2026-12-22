// TabAsset — 资产表 + 右栏 行情 (选中标的) / 公告 (选中标的) / 统计 (选中列的截面分析)
//   列定义一张表 (kCols): 列 (表头 + 说明) / 取值 / 文本 / 格 / 悬停; 格 / 排序 / 名次底色 / 截面分析都只读它

#include "market/gui/TabAsset.hpp"
#include "imgui.h"
#include "imgui_internal.h" // TableGetHoveredRow / TableGetRowIndex
#include "implot.h"
#include "lib/base/text/Format.hpp"
#include "lib/base/text/Pinyin.hpp"       // 首字母搜索
#include "lib/kit/chart/Palette.hpp"      // tint / band_col
#include "lib/kit/table/Sheet.hpp"        // SheetCol / SheetCell / draw_cell
#include "lib/kit/widget/AssetFilter.hpp" // 筛选控件 (与 OrderFlow 共用)
#include "lib/kit/widget/Widget.hpp"      // 面板 / 表格样式
#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <functional>
#include <iterator>
#include <map>
#include <numbers>
#include <numeric>
#include <set>
#include <span>
#include <string>
#include <string_view>

namespace market::gui {

namespace {

constexpr ImVec4 kExchCol[rule::kExchCount] = {{0.0f, 0.6f, 0.5f, 1.0f}, {0.0f, 0.4f, 0.8f, 1.0f}, {0.8f, 0.5f, 0.1f, 1.0f}}; // 交易所色 [Exch]
constexpr ImVec4 kStCol = kit::theme::kBad;                                                                                   // ST 标
constexpr ImVec4 kDimCol = kit::theme::kSub;                                                                                  // 退市标
constexpr ImVec4 kHoverCol = kit::theme::fade(kit::theme::kSel, 0.6f);                                                        // 悬停列的格底 (统计页)
constexpr float kSplit = 0.65f;                                                                                               // 左右分栏比 (表 : 右栏)

// 在市时长 (ipo_date → out_date 或今天), 分解成 年 / 月 / 日
struct ListedSpan {
  int years = 0;
  int months = 0;
  int days = 0;
  int total_days = 0;
  bool valid = false;
};

ListedSpan listed_span(const data::asset::StockInfo &info) {
  ListedSpan span;
  if (!info.ipo_date)
    return span;

  using namespace std::chrono;

  const year_month_day ipo{base::to_days(info.ipo_date)};
  // 退市股的在市时长截到退市日, 不跟着今天一起涨
  const year_month_day end{info.out_date ? base::to_days(info.out_date)
                                         : floor<days>(system_clock::now())};
  if (!ipo.ok() || !end.ok() || sys_days(end) < sys_days(ipo))
    return span;

  span.total_days = static_cast<int>((sys_days(end) - sys_days(ipo)).count());

  int y = static_cast<int>(end.year()) - static_cast<int>(ipo.year());
  int m = static_cast<int>(static_cast<unsigned>(end.month())) -
          static_cast<int>(static_cast<unsigned>(ipo.month()));
  int d = static_cast<int>(static_cast<unsigned>(end.day())) -
          static_cast<int>(static_cast<unsigned>(ipo.day()));
  if (d < 0) {
    --m;
    // 借上一个月的天数 (相对 end)
    const year_month prev = year_month{end.year(), end.month()} - months{1};
    d += static_cast<int>(static_cast<unsigned>((prev / last).day()));
  }
  if (m < 0) {
    --y;
    m += 12;
  }

  span.years = y;
  span.months = m;
  span.days = d;
  span.valid = true;
  return span;
}

// 0 = 正常 (含无基本面), 1 = ST, 2 = *ST (退市风险警示); st = cn_stock_status.st_status 原值
int st_level(const data::asset::StockInfo *info) { return info ? info->st : 0; }

// 行业展示名: 优先申万一级名, 缺名回落到代码
const std::string &industry_name(const data::asset::StockInfo &info) { return info.ind_name.empty() ? info.ind_code : info.ind_name; }

// 基本面未载入 (stock_info 空) 或档案无此代码 → nullptr
const data::asset::StockInfo *find_info(const data::asset::Item &asset, const data::asset::StockInfos &stock_info) {
  if (stock_info.empty())
    return nullptr;
  assert(asset.asset_id < stock_info.size() && "asset::Info 未与 items 对齐");
  const data::asset::StockInfo &s = stock_info[asset.asset_id];
  return s.known ? &s : nullptr;
}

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

// 一行的取数源: 资产 + 基本面 (无 = nullptr) + 行统计 + 近况
struct Row {
  const data::asset::Item &a;
  const data::asset::StockInfo *info;
  const data::asset::Asset::AssetStats &s;
  Recent rc;
};

Row make_row(const data::asset::Asset &asset, const data::asset::StockInfos &stock_info, const Frame &quotes, size_t id) {
  const data::asset::Item &a = asset.items[id];
  return {a, find_info(a, stock_info), asset.asset_stats[id], quote::recent_of(quotes.of({kStock, static_cast<uint32_t>(a.asset_id)}))};
}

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

template <float data::asset::StockInfo::*F>
double field(const Row &r) { return r.info ? r.info->*F : kNaN; }

const ImVec4 &ink() { return ImGui::GetStyleColorVec4(ImGuiCol_Text); }
// 近况格: v [%], 按涨跌着色
kit::NumCell pct_cell(const Row &, double v) { return std::isnan(v) ? kit::num_none() : kit::num_cell(kit::tint(v, 0.0), "%+.2f%%", v); }
// 估值列 (PE / PB / PS / PCF) 的键 = 倍数 F 的倒数 (收益率 %): 便宜 → 高, 亏损为负 (越亏越低); 倍数 0 / 无 → NaN.
//   升序 = 亏得多 → 亏得少 → 贵 → 便宜, 与 DY 列同向 (高为好)
template <float data::asset::StockInfo::*F>
double yield(const Row &r) {
  const float m = r.info ? r.info->*F : 0.f;
  return m != 0.f && std::isfinite(m) ? 100.0 / m : kNaN;
}
// 估值格: 照画倍数 (P 位小数)
template <float data::asset::StockInfo::*F, int P>
kit::NumCell multiple_cell(const Row &r, double v) { return std::isnan(v) ? kit::num_none() : kit::num_cell(ink(), "%.*f", P, static_cast<double>(r.info->*F)); }

// 列表 (悬停只给读数要点, 空 = 不悬停; 首行 = Statistics 标题, 空 = 列名). 口径:
//   简称 = cn_stock_instruments 逐日 PIT 取最新交易日 (退市股回落 cn_stock_basic_info), 与 ST 列同源同日 (简称前缀 ↔ ST 严格一致)
//   板块 = lib/rule/Sec.hpp 板块表的缩写 (交易所.板块字)
//   走势 = NAV 日内栏一核 (各日前复权到末日, 缺口按估值连上; 历史日 = 价格库日脊末段的分钟根, 选中的 = 分钟全史; 当日 = 新浪快照合成); 按本只最大振幅缩放
//   涨幅 / Δ5日线: 新浪当日接得上 (其前一交易日 = 本只 bar1d 水位) 取新浪快照, 否则 bar1d 最新有成交日 (与 Lines 右表近况列同一核); 窗内除权的跳空照算
//   行业 = cn_stock_industry_component 最新月度快照的 industry_level1_name (缺名回落到 ind_code)
//   估值: 财务取当日可见的最新; PB 权益 = total_equity_to_parent_shareholders − other_equity_instruments (永续债 / 优先股不属普通股东), MRQ = max report_date 的最新可见行;
//     PCF = net_cffoa_ttm (非现金净增加额). 排序 / 名次 / 统计按倒数 (收益率), 负值保留排最差端
//   退市股简称 = 最后简称; 0 股息 = 所计年度确无分红公告 (非缺失); 逐笔完整 = (应有 − 缺失) / 应有, 应有 = 在市且非全天停牌的交易日, 本不该有数据 (北交所 / 未上市 / 已退市) → -
//   股息: 一笔分红归其报告期所在会计年度 (中期 / 年末同归一年); 1 年 = 税前分红 TTM / 总市值 (data::fund::div_ttm, 同特征 dy_ttm);
//     3 / 5 年 = 最新年报年度起近 N 个会计年度税前分红总额 / 年数 / 总市值, 上市不足按上市起的会计年度数; 无已披露年报 → -;
//     每股分红按其除息后已除权的送转折到现股本
//   总市值 = cn_stock_real_bar1d.close × cn_stock_shares.total_shares (缺一 → -); 估值 / 股息各列的分母
//   ST = cn_stock_status.st_status (逐日): ST = 特别处理 (涨跌幅 ±5%), *ST = 退市风险警示; 退市 / 在市 = out_date / ipo_date (退市股截到退市日)
//   交易日 = 帧目录里已编码的天数; 日均笔数 = Σ 逐笔条数 (委托 + 成交合并后) / 交易日; 逐笔完整与 Calendar 页完整性 / Encode 页缺失表同源
const Column kCols[] = {
    {{"代码", ""},
     Kind::Text,
     0,
     nullptr,
     nullptr,
     [](const Row &r) -> std::string_view { return r.a.asset_code; },
     nullptr,
     nullptr},

    {{"简称", ""},
     Kind::Text,
     0,
     nullptr,
     nullptr,
     [](const Row &r) -> std::string_view { return r.info && !r.info->name.empty() ? std::string_view(r.info->name) : "-"; },
     nullptr,
     nullptr},

    {{"板块", "板块 = 交易所.板块\n"
              "• 主 / 科 / 创 / 北 = 主板 / 科创板 / 创业板 / 北交所"},
     Kind::Cat,
     0,
     nullptr,
     [](const Row &r) { return static_cast<double>(rule::board_of(r.a.asset_code)); },
     [](const Row &r) -> std::string_view { return rule::kBoardDefs[rule::board_of(r.a.asset_code)].abbr; },
     [](const Row &r, double) {
       const rule::Board b = rule::board_of(r.a.asset_code);
       return b == rule::kBoardNone ? kit::num_none() : kit::num_cell(kExchCol[r.a.exch], "%s", rule::kBoardDefs[b].abbr);
     },
     nullptr},

    {{"走势", "走势 = 右栏日内图的迷你图\n"
              "• 各日高于开盘红 / 低于绿"},
     Kind::Spark,
     0,
     nullptr,
     nullptr,
     nullptr,
     nullptr,
     nullptr,
     true},

    {{"涨幅", ""},
     Kind::Number,
     0,
     nullptr,
     [](const Row &r) { return 100.0 * r.rc.chg; },
     nullptr,
     &pct_cell,
     nullptr,
     true},

    {{"Δ5日线", "Δ5日线 = 收 / 5 日均线 − 1"},
     Kind::Number,
     0,
     nullptr,
     [](const Row &r) { return 100.0 * r.rc.ma5; },
     nullptr,
     &pct_cell,
     nullptr,
     true},

    {{"行业", "行业 = 申万一级行业"},
     Kind::Cat,
     0,
     nullptr,
     nullptr,
     [](const Row &r) -> std::string_view { return r.info && !industry_name(*r.info).empty() ? std::string_view(industry_name(*r.info)) : "-"; },
     nullptr,
     [](const Row &r) {
       if (r.info && !r.info->ind_code.empty())
         kit::tip("%s", r.info->ind_code.c_str());
     }},

    {{"PE", "PE = 滚动市盈率\n"
            "• 按 1/PE 排, 亏损在最差端"},
     Kind::Number,
     1,
     nullptr,
     &yield<&data::asset::StockInfo::pe_ttm>,
     nullptr,
     &multiple_cell<&data::asset::StockInfo::pe_ttm, 1>,
     nullptr},

    {{"PB", "PB = 市净率\n"
            "• 按 1/PB 排"},
     Kind::Number,
     1,
     nullptr,
     &yield<&data::asset::StockInfo::pb_mrq>,
     nullptr,
     &multiple_cell<&data::asset::StockInfo::pb_mrq, 2>,
     nullptr},

    {{"PS", "PS = 滚动市销率\n"
            "• 按 1/PS 排"},
     Kind::Number,
     1,
     nullptr,
     &yield<&data::asset::StockInfo::ps_ttm>,
     nullptr,
     &multiple_cell<&data::asset::StockInfo::ps_ttm, 2>,
     nullptr},

    {{"PCF", "PCF = 滚动市现率\n"
             "• 按 1/PCF 排, 负现金流在最差端"},
     Kind::Number,
     1,
     nullptr,
     &yield<&data::asset::StockInfo::pcf_ttm>,
     nullptr,
     &multiple_cell<&data::asset::StockInfo::pcf_ttm, 1>,
     nullptr},

    {{"股息1年", "股息1年 = 股息率 TTM (%; 同 dy_ttm)"},
     Kind::Number,
     1,
     "%.2f",
     &field<&data::asset::StockInfo::dy1y>,
     nullptr,
     nullptr,
     nullptr},

    {{"股息3年", "股息3年 = 近 3 个会计年度年均股息率 (%)"},
     Kind::Number,
     1,
     "%.2f",
     &field<&data::asset::StockInfo::dy3y>,
     nullptr,
     nullptr,
     nullptr},

    {{"股息5年", "股息5年 = 近 5 个会计年度年均股息率 (%)"},
     Kind::Number,
     1,
     "%.2f",
     &field<&data::asset::StockInfo::dy5y>,
     nullptr,
     nullptr,
     nullptr},

    {{"总市值", "总市值 (亿元)"},
     Kind::Number,
     1,
     "%.1f",
     [](const Row &r) { return r.info && r.info->mcap > 0 ? static_cast<double>(r.info->mcap) : kNaN; },
     nullptr,
     nullptr,
     nullptr},

    {{"ST", "ST = 风险警示 (*ST = 退市风险警示)"},
     Kind::Cat,
     0,
     nullptr,
     [](const Row &r) { return static_cast<double>(st_level(r.info)); },
     [](const Row &r) -> std::string_view {
       const int level = st_level(r.info);
       return level == 2 ? "*ST" : level == 1 ? "ST"
                                              : "正常";
     },
     [](const Row &, double v) { return v > 0 ? kit::num_cell(kStCol, "%s", v == 2 ? "*ST" : "ST") : kit::num_none(); },
     nullptr},

    {{"退市", ""},
     Kind::Cat,
     0,
     nullptr,
     [](const Row &r) { return r.info && r.info->out_date ? 1.0 : 0.0; },
     [](const Row &r) -> std::string_view { return r.info && r.info->out_date ? "退市" : "在市"; },
     [](const Row &, double v) { return v > 0 ? kit::num_cell(kDimCol, "退市") : kit::num_none(); },
     [](const Row &r) {
       if (r.info && r.info->out_date)
         kit::tip("退市 %s", base::dash(r.info->out_date).c_str());
     }},

    {{"在市", "在市时长 (年/月/日)"},
     Kind::Number,
     1,
     nullptr,
     [](const Row &r) {
       const ListedSpan span = r.info ? listed_span(*r.info) : ListedSpan{};
       return span.valid ? static_cast<double>(span.total_days) : kNaN;
     },
     nullptr,
     [](const Row &r, double v) {
       if (std::isnan(v))
         return kit::num_none();
       const ListedSpan span = listed_span(*r.info);
       return kit::num_cell(ink(), "%02d/%02d/%02d", span.years, span.months, span.days);
     },
     [](const Row &r) {
       const ListedSpan span = r.info ? listed_span(*r.info) : ListedSpan{};
       if (span.valid)
         kit::tip("上市 %s → %s\n在市 %d 年 %d 月 %d 天 (共 %d 天)", base::dash(r.info->ipo_date).c_str(),
                  r.info->out_date ? base::dash(r.info->out_date).c_str() : "至今", span.years, span.months, span.days, span.total_days);
     }},

    {{"交易日", "交易日 = 有数据的交易日数"},
     Kind::Number,
     0,
     "%.0f",
     [](const Row &r) { return static_cast<double>(r.s.total_days); },
     nullptr,
     nullptr,
     nullptr},

    {{"日均笔数", "日均逐笔记录数"},
     Kind::Number,
     0,
     nullptr,
     [](const Row &r) { return r.s.total_days > 0 ? static_cast<double>(r.s.total_orders) / static_cast<double>(r.s.total_days) : kNaN; },
     nullptr,
     [](const Row &, double v) {
       return std::isnan(v) ? kit::num_none() : kit::num_cell(ink(), "%s", base::count(v).c_str());
     },
     nullptr},

    {{"逐笔完整", "逐笔完整 = 回测区间内逐笔的完整度\n"
                  "• 绿 ≥ 99.9%, 黄 ≥ 95%"},
     Kind::Number,
     0,
     nullptr,
     [](const Row &r) { return r.s.expected_days > 0 ? static_cast<double>(r.s.orders_coverage_percent()) : kNaN; },
     nullptr,
     [](const Row &, double v) {
       if (std::isnan(v))
         return kit::num_none();
       const ImVec4 color = v >= 99.9   ? kit::theme::kOk
                            : v >= 95.0 ? kit::theme::kWarn
                                        : kit::theme::kBad;
       return kit::num_cell(color, "%.1f%%", v);
     },
     [](const Row &r) {
       if (r.s.expected_days > 0)
         kit::tip("缺 %zu / 应有 %zu 个交易日", r.s.orders_missing, r.s.expected_days);
     }},
};
constexpr int kNumCols = static_cast<int>(std::size(kCols));

// 列 c 在行 r 的格: 文本 = c.cell / Number 按 fmt / 走势 = 占位 (画 / 排序走 TabAssetState::spark, 同 Lines 右表走势段) / 其余按 text; 键 = c.num
kit::SheetCell cell_of(const Column &c, const Row &r) {
  if (c.kind == Kind::Spark)
    return {};
  const double v = c.num ? c.num(r) : kNaN;
  if (c.cell)
    return {c.cell(r, v), v};
  if (c.kind == Kind::Number) {
    assert(c.num && c.fmt);
    return kit::sheet_cell(v, ink(), c.fmt, v);
  }
  const std::string_view t = c.text(r);
  return {t == "-" ? kit::num_none() : kit::num_cell(ink(), "%.*s", static_cast<int>(t.size()), t.data()), v};
}

// 表行逐列填格 (part = 只填行情列)
void fill_row(AssetCells &o, size_t i, const Row &r, bool part) {
  kit::SheetCell *out = o.row(i);
  for (size_t c = 0; c < static_cast<size_t>(kNumCols); ++c)
    if (!part || kCols[c].part)
      out[c] = cell_of(kCols[c], r);
}
// 整表: 列 = kCols; 过滤 (资产序) → 逐行逐列填格. 名次 (过滤后 pool 内, rank_by 并列取中) / 最宽随后由 SheetGrid::settle 定:
//   用名次而非数值归一化: 估值 / 市值重尾, min-max 染色会被几个极端值压成一片同色; 并列取中: 股息成片的 0 不被摊成渐变
void fill_cells(AssetCells &o, const data::asset::Asset &asset, const data::asset::StockInfos &stock_info, const Frame &quotes, const AssetFilter &filter) {
  assert(asset.asset_stats.size() == asset.items.size());
  for (const Column &c : kCols)
    o.col(c.col, c.good, c.part);
  for (size_t id = 0; id < asset.items.size(); ++id)
    if (shown(asset.items[id], find_info(asset.items[id], stock_info), filter))
      o.ids.push_back(id);
  o.cells.assign(o.ids.size() * o.nc(), {});
  for (size_t i = 0; i < o.ids.size(); ++i)
    fill_row(o, i, make_row(asset, stock_info, quotes, o.ids[i]), false);
}
// 只重填行情列 (行 / 其余列不动)
void fill_part(AssetCells &o, const data::asset::Asset &asset, const data::asset::StockInfos &stock_info, const Frame &quotes) {
  for (size_t i = 0; i < o.ids.size(); ++i)
    fill_row(o, i, make_row(asset, stock_info, quotes, o.ids[i]), true);
}

// 显示序 (按表头排序 s, sheet_order 同 Lines 右表): 走势列 → 按 spark(i) (线末值), 其余 → 格的排序键 (cell_key: 键, 无键按格文本); 原序 = 资产序
template <class Lead>
void fill_order(std::vector<size_t> &o, const AssetCells &cs, const kit::SheetSort &s, const Lead &spark) {
  assert(s.col < kNumCols);
  o.resize(cs.ids.size());
  std::iota(o.begin(), o.end(), size_t{0});
  sheet_order(o, s, [&](size_t i) { return kCols[s.col].kind == Kind::Spark ? kit::SheetKey(spark(i)) : kit::cell_key(cs.row(i)[s.col]); });
}

// 格 → 显示序 (三级: 快照只重填行情列, 排序只重排, 都不重填其余格; 表格与截面分析共用)
void sync_view(TabAssetState &state, const data::asset::Asset &asset, const data::asset::StockInfos &stock_info, const app::MarketHub &mk, const std::vector<base::Ymd> &days) {
  const Frame &q = mk.now();
  const AssetQuoteKey qk{q.view ? q.view->tails[kStock] : nullptr, q.live ? q.live->days[kStock] : nullptr, days};
  const AssetCells &c = state.cells.update(
      AssetCellsKey{asset.generation, asset.items.size(), stock_info.size(), state.filter, kit::SheetStyle::now()}, qk,
      [&](AssetCells &o) { fill_cells(o, asset, stock_info, q, state.filter); }, [&](AssetCells &o) { fill_part(o, asset, stock_info, q); },
      [](const AssetCells &o) { return std::array<size_t, 2>{0, o.ids.size()}; });
  spark_begin(state.spark, mk, OverlayAxis{.kind = kOverlayIntra, .days = days});
  state.order.update(AssetOrderKey{state.cells.gen, state.sort}, [&](std::vector<size_t> &o) {
    fill_order(o, c, state.sort, [&](size_t i) { // 走势列: 同走势格的线 (排序时全表都算)
      return spark_last(state.spark, q.of({kStock, static_cast<uint32_t>(c.ids[i])}));
    });
  });
}

// 过滤条: 搜索 / ST / 在市 / 板块 / 行业 + 列出数 + 截面色图例 + 右栏开关
void filter_bar(TabAssetState &state, const std::vector<data::asset::Item> &assets, const data::asset::StockInfos &stock_info) {
  ImGui::SetNextItemWidth(kit::em(15.5f));
  if (ImGui::InputTextWithHint("##Search", "搜代码 / 名称 / 拼音首字母…", state.search_buf.data(), state.search_buf.size()))
    state.filter.search = state.search_buf.data();

  // ST/Listed/Board: 与 Features → OrderFlow 共用控件 (lib/kit/widget/AssetFilter.hpp).
  // ST 只有 0..2 (st_level 口径, 无退市整理期一级); Listed 看 out_date 是否为 0
  ImGui::SameLine();
  kit::assetfilter::common_filters("Assets", false, state.filter.st, state.filter.listed, state.filter.board);

  // 行业维自绘: 这里的键是字符串行业码 ind_code, 与 OrderFlow 的数字 SW2021 ID
  // 不同源, 且选项要从当前 stock_info 动态扫出来
  state.industries.update(stock_info.size(), [&](std::vector<std::pair<std::string, std::string>> &o) {
    std::map<std::string, std::string> ind_map; // code -> name
    for (const data::asset::Item &asset : assets)
      if (const data::asset::StockInfo *info = find_info(asset, stock_info); info && !info->ind_code.empty())
        ind_map[info->ind_code] = info->ind_name;
    o.clear();
    for (const auto &[code, name] : ind_map)
      o.emplace_back(code, name.empty() ? code : name);
  });
  ImGui::SameLine();
  kit::assetfilter::multi_select_combo("行业##IndFilter", state.industries.val, state.filter.industry);

  ImGui::SameLine();
  ImGui::TextDisabled("%zu / %zu", state.cells.val().ids.size(), assets.size());
  if (ImGui::IsItemHovered())
    kit::tip("列出 / 全部");

  ImGui::SameLine();
  ImGui::BeginGroup();
  ImGui::TextColored(kit::band_col(0.0, 1.f), "■");
  ImGui::SameLine(0, 0);
  ImGui::TextColored(kit::band_col(0.5, 1.f), "■");
  ImGui::SameLine(0, 0);
  ImGui::TextColored(kit::band_col(1.0, 1.f), "■");
  ImGui::EndGroup();
  if (ImGui::IsItemHovered())
    kit::tip("名次底色: 绿 = 好, 红 = 差\n"
             "• 只铺最好 / 最差各 20%%, 中间留空\n"
             "• 估值越便宜越绿, 股息 / 总市值 / 在市越大越绿");

  ImGui::SameLine();
  if (kit::toggle_btn("右栏", state.show_right_panel))
    state.show_right_panel = !state.show_right_panel;
}

// 资产表: 只画可见的行 (clipper; 走势格可见才算, 日轴 days); 点行 = 选中 (Quotes 看它), Statistics 页再切截面分析的列
void data_table(const data::asset::Asset &asset_data, const data::asset::StockInfos &stock_info, TabAssetState &asset_state, const app::MarketHub &mk, const std::vector<base::Ymd> &days) {
  const Frame &quotes = mk.now();
  const ImGuiTableFlags flags = kit::kSheetFlags | ImGuiTableFlags_Sortable | ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_Reorderable |
                                ImGuiTableFlags_NoSavedSettings;

  if (!ImGui::BeginTable("AssetsTable", kNumCols, flags))
    return;

  for (int ci = 0; ci < kNumCols; ++ci)
    if (kCols[ci].kind == Kind::Spark)
      spark_column(kCols[ci].col.name.c_str());
    else
      ImGui::TableSetupColumn(kCols[ci].col.name.c_str(), ci == 0 ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortAscending
                                                                  : 0);
  ImGui::TableSetupScrollFreeze(0, 1);
  kit::head_row(kNumCols, [](int c) { return kCols[c].col.head(); });

  asset_state.sort = kit::sheet_sort(); // 重排在 fill_order 里, 只在键变时做一次
  sync_view(asset_state, asset_data, stock_info, mk, days);
  const AssetCells &cs = asset_state.cells.val();
  const std::vector<size_t> &order = asset_state.order.val;
  const int hovered_col = ImGui::TableGetHoveredColumn();
  const int hovered_row = ImGui::TableGetHoveredRow(); // 上帧的表行号 (0 = 表头; clipper 下 = 本帧第几个交的行)
  size_t hit = SIZE_MAX;                               // 悬停行 (cells 的行下标)
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(order.size()));
  while (clip.Step())
    for (int i = clip.DisplayStart; i < clip.DisplayEnd; ++i) {
      const size_t at = order[static_cast<size_t>(i)], id = cs.ids[at];
      ImGui::TableNextRow();
      if (ImGui::TableGetRowIndex() == hovered_row)
        hit = at;
      for (int ci = 0; ci < kNumCols; ++ci) {
        const bool vis = ImGui::TableSetColumnIndex(ci);
        if (ci == 0 && asset_state.selected_asset == static_cast<int>(id))
          kit::sel_row();
        const Column &c = kCols[ci];
        const kit::SheetCell &x = cs.row(at)[ci];
        if (c.kind != Kind::Spark)
          draw_cell(x, c.kind == Kind::Number ? cs.cw[static_cast<size_t>(ci)] : x.text.w);
        else if (vis)
          spark_draw(asset_state.spark, quotes.of({kStock, static_cast<uint32_t>(id)}));
        if (!asset_state.quotes_page && hovered_col == ci) // 点格切截面分析的列: 盖过名次底色
          ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::GetColorU32(kHoverCol));
        if (c.hover && ImGui::IsItemHovered()) // StockInfo 现查 (基本面可能整体重载, 不缓存指针)
          c.hover(make_row(asset_data, stock_info, quotes, id));
      }
    }

  // 左键点行内任意处 (格子的文字 / 内边距 / 边框都算) 即点该行: 行 = 表的行背景带 (上下相接无缝), 列 = 列区 (左右相接无缝); 滚动条不算
  const ImRect inner = ImGui::GetCurrentWindow()->InnerClipRect;
  if (ImGui::IsMouseClicked(ImGuiMouseButton_Left) && ImGui::IsWindowHovered() && inner.Contains(ImGui::GetMousePos()) && hit != SIZE_MAX &&
      hovered_col >= 0 && hovered_col < kNumCols) {
    asset_state.selected_asset = static_cast<int>(cs.ids[hit]);
    asset_state.show_right_panel = true;
    if (!asset_state.quotes_page)
      asset_state.selected_column_idx = asset_state.selected_column_idx == hovered_col ? -1 : hovered_col;
  }

  ImGui::EndTable();
}

// ---- 截面统计 (Statistics 页; 行 = 表格的视图): 板块按代码前缀; 非有限值 / 空类别不计 ----
// 一组数 (升序) 的统计
struct Stats {
  float mean = 0, median = 0, sd = 0;
  size_t n = 0;
};
Stats stats_of(const std::vector<float> &v) {
  Stats s{.n = v.size()};
  if (v.empty())
    return s;
  const size_t mid = s.n / 2;
  s.mean = std::accumulate(v.begin(), v.end(), 0.0f) / static_cast<float>(s.n);
  s.median = s.n % 2 ? v[mid] : (v[mid - 1] + v[mid]) / 2.0f;
  float sq = 0.0f;
  for (const float x : v)
    sq += (x - s.mean) * (x - s.mean);
  s.sd = std::sqrt(sq / static_cast<float>(s.n));
  return s;
}
bool counted(float v) { return std::isfinite(v); }
bool counted(const std::string &c) { return !c.empty(); }
// codes[i] ↔ xs[i] 按板块分组 (板块名序; 不计的项丢掉)
template <class T>
std::map<std::string, std::vector<T>> by_board(const std::vector<std::string> &codes, const std::vector<T> &xs) {
  assert(codes.size() == xs.size());
  std::map<std::string, std::vector<T>> by;
  for (size_t i = 0; i < codes.size(); ++i)
    if (const rule::Board b = rule::board_of(codes[i]); b != rule::kBoardNone && counted(xs[i]))
      by[rule::kBoardDefs[b].name].push_back(xs[i]);
  return by;
}
// 一类的只数
struct CatCount {
  std::string label;
  size_t count = 0;
};
// 各类只数, 多 → 少
std::vector<CatCount> counts_of(const std::vector<std::string> &cs) {
  std::map<std::string, size_t> by;
  for (const std::string &c : cs)
    if (counted(c))
      ++by[c];
  std::vector<CatCount> o;
  for (const auto &[label, count] : by)
    o.push_back({label, count});
  std::ranges::stable_sort(o, std::greater{}, &CatCount::count);
  return o;
}

// 数值列的截面分析: 分板块统计 + 分布 (去首尾 5%; 直方 / 拟合正态 / 经验 CDF) + 首尾 10 名. 行 = 表格的视图 (只取有值的)
void numeric_analysis(const data::asset::Asset &asset_data, const data::asset::StockInfos &stock_info, const TabAssetState &asset_state, const Frame &quotes, const Column &col) {
  std::vector<std::string> names;
  std::vector<float> values;
  std::vector<std::string> codes;
  for (const size_t id : asset_state.cells.val().ids) {
    const Row r = make_row(asset_data, stock_info, quotes, id);
    const double v = col.num(r);
    if (std::isnan(v))
      continue;
    names.push_back(r.info && !r.info->name.empty() ? r.info->name : r.a.asset_code);
    values.push_back(static_cast<float>(v));
    codes.push_back(r.a.asset_code);
  }

  if (values.empty()) {
    ImGui::TextDisabled("无有效数据");
    return;
  }

  kit::section("板块统计");
  if (ImGui::BeginTable("BoardStatsTable", 5,
                        kit::kSheetFlags | ImGuiTableFlags_NoSavedSettings)) {
    ImGui::TableSetupColumn("板块");
    ImGui::TableSetupColumn("均值");
    ImGui::TableSetupColumn("中位");
    ImGui::TableSetupColumn("标准差");
    ImGui::TableSetupColumn("只数");
    kit::head_row();
    for (auto &[board, v] : by_board(codes, values)) {
      std::ranges::sort(v);
      const Stats s = stats_of(v);
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      ImGui::Text("%s", board.c_str());
      ImGui::TableSetColumnIndex(1);
      ImGui::Text("%.2f", s.mean);
      ImGui::TableSetColumnIndex(2);
      ImGui::Text("%.2f", s.median);
      ImGui::TableSetColumnIndex(3);
      ImGui::Text("%.2f", s.sd);
      ImGui::TableSetColumnIndex(4);
      ImGui::Text("%zu", s.n);
    }
    ImGui::EndTable();
  }

  kit::section("分布  ·  去首尾各 5%");
  std::vector<float> kept = values; // 升序, 去首尾各 5%
  std::ranges::sort(kept);
  if (const size_t cut = kept.size() / 20; kept.size() > 2 * cut + 1)
    kept = std::vector<float>(kept.begin() + static_cast<std::ptrdiff_t>(cut), kept.end() - static_cast<std::ptrdiff_t>(cut));
  {
    constexpr int kBins = 100, kCurve = 200; // 直方格数 / 曲线点数
    const float lo = kept.front(), hi = kept.back(), range = hi - lo, bin = range / kBins;
    const Stats st = stats_of(kept);
    const float n = static_cast<float>(st.n), mean = st.mean, sd = st.sd;

    // 直方 (密度) / 拟合正态 / 经验 CDF (右轴)
    std::vector<float> hx(kBins), hy(kBins, 0.0f);
    for (const float v : kept)
      hy[static_cast<size_t>(std::clamp(static_cast<int>((v - lo) / bin), 0, kBins - 1))] += 1.0f;
    for (int i = 0; i < kBins; ++i)
      hx[i] = lo + (i + 0.5f) * bin, hy[i] /= n * bin;
    std::vector<float> cx(kCurve), pdf(kCurve), cdf(kCurve);
    for (int i = 0; i < kCurve; ++i) {
      const float x = lo + i * range / (kCurve - 1), z = (x - mean) / sd;
      cx[i] = x;
      pdf[i] = std::exp(-0.5f * z * z) / (sd * std::sqrt(2.0f * std::numbers::pi_v<float>));
      cdf[i] = static_cast<float>(std::upper_bound(kept.begin(), kept.end(), x) - kept.begin()) / n;
    }
    const float ymax = std::max(*std::max_element(hy.begin(), hy.end()), *std::max_element(pdf.begin(), pdf.end())) * 1.15f;

    if (ImPlot::BeginPlot("##Distribution", ImVec2(-1, kit::em(22.0f)))) {
      ImPlot::SetupAxes("值", "密度");
      ImPlot::SetupAxisLimits(ImAxis_X1, lo, hi, ImPlotCond_Always);
      ImPlot::SetupAxisLimits(ImAxis_Y1, 0, ymax, ImPlotCond_Always);
      ImPlot::SetupAxis(ImAxis_Y2, "CDF", ImPlotAxisFlags_AuxDefault);
      ImPlot::SetupAxisLimits(ImAxis_Y2, 0, 1.05, ImPlotCond_Always);
      ImPlot::SetNextFillStyle(kit::theme::fade(kit::theme::kGrab, 0.4f));
      ImPlot::PlotBars("直方", hx.data(), hy.data(), kBins, bin * 0.9);
      ImPlot::SetNextLineStyle(kit::kStratCol, 2.0f);
      ImPlot::PlotLine("拟合正态 PDF", cx.data(), pdf.data(), kCurve);
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
      ImPlot::SetNextLineStyle(kit::theme::kAcc, 2.0f);
      ImPlot::PlotLine("经验 CDF", cx.data(), cdf.data(), kCurve);
      ImPlot::EndPlot();
    }
  }

  kit::section("两端");
  const float half = (ImGui::GetContentRegionAvail().x - ImGui::GetStyle().ItemSpacing.x) * 0.5f;
  std::vector<size_t> rank(values.size()); // 值降序
  std::iota(rank.begin(), rank.end(), size_t{0});
  std::ranges::stable_sort(rank, std::greater{}, [&](size_t i) { return values[i]; });
  const auto top = [&](const char *id, const char *title, const ImVec4 &c, bool desc) {
    begin_panel(id, kit::Tone::Light, ImVec2(half, kit::em(15.5f)));
    ImGui::TextColored(c, "%s", title);
    for (size_t k = 0, n = std::min<size_t>(10, rank.size()); k < n; ++k) {
      const size_t i = rank[desc ? k : rank.size() - 1 - k];
      ImGui::Text("%zu. %s: %.2f", k + 1, names[i].c_str(), values[i]);
    }
    kit::end_panel();
  };
  top("Top10", "最高 10", kit::kUp, true);
  ImGui::SameLine();
  top("Bottom10", "最低 10", kit::kDn, false);
}

// 饼图: 各类的只数
void pie(const char *id, const std::vector<CatCount> &cs, float height, double radius) {
  if (cs.empty() || !ImPlot::BeginPlot(id, ImVec2(-1, height)))
    return;
  std::vector<const char *> labels;
  std::vector<float> counts;
  for (const CatCount &c : cs)
    labels.push_back(c.label.c_str()), counts.push_back(static_cast<float>(c.count));
  ImPlot::PlotPieChart(labels.data(), counts.data(), static_cast<int>(counts.size()), 0.5, 0.5, radius);
  ImPlot::EndPlot();
}

// 分类列的截面分析: 全体饼图 + 分板块饼图 (两列). 行 = 表格的视图
void cat_analysis(const data::asset::Asset &asset_data, const data::asset::StockInfos &stock_info, const TabAssetState &asset_state, const Frame &quotes, const Column &col) {
  std::vector<std::string> cats, codes;
  for (const size_t id : asset_state.cells.val().ids) {
    const Row r = make_row(asset_data, stock_info, quotes, id);
    cats.emplace_back(col.text(r));
    codes.push_back(r.a.asset_code);
  }
  if (cats.empty()) {
    ImGui::TextDisabled("无有效数据");
    return;
  }

  kit::section("全体");
  pie("##OverallPie", counts_of(cats), kit::em(15.5f), 0.4);

  kit::section("分板块");
  constexpr int kPerRow = 2;
  const float w = (ImGui::GetContentRegionAvail().x - ImGui::GetStyle().ItemSpacing.x) / kPerRow;
  size_t i = 0;
  for (const auto &[board, cs] : by_board(codes, cats)) {
    if (i % kPerRow != 0)
      ImGui::SameLine();
    begin_panel(("BoardPie_" + std::to_string(i++)).c_str(), kit::Tone::Light, ImVec2(w, kit::em(14.0f)));
    ImGui::TextDisabled("%s", board.c_str());
    pie("##BoardPie", counts_of(cs), kit::em(11.0f), 0.35);
    kit::end_panel();
  }
}

// 截面分析: 表格里点中的列 (统计页), 按列的种类分派
void cross_section(const data::asset::Asset &asset_data, const data::asset::StockInfos &stock_info, const TabAssetState &asset_state, const Frame &quotes) {
  const int ci = asset_state.selected_column_idx;
  if (ci < 0) {
    ImGui::TextDisabled("点表里任一格: 看该列的截面分析");
    return;
  }
  assert(ci < kNumCols);
  const Column &col = kCols[ci];
  const std::string &t = col.col.tip.empty() ? col.col.name : col.col.tip;
  ImGui::TextUnformatted(t.c_str(), t.c_str() + std::min(t.find('\n'), t.size()));
  ImGui::Separator();
  switch (col.kind) {
  case Kind::Text:
    ImGui::TextDisabled("文本列, 无截面分析.");
    break;
  case Kind::Cat:
    cat_analysis(asset_data, stock_info, asset_state, quotes, col);
    break;
  case Kind::Number:
    numeric_analysis(asset_data, stock_info, asset_state, quotes, col);
    break;
  case Kind::Spark:
    ImGui::TextDisabled("走势列, 无截面分析.");
    break;
  }
}

// ---- 公告页 (选中标的; 月件 data/asset/Notice.hpp): 类按钮 (左键开关 / 右键只看该类) + 标题搜索 → 按月分段的列表; 双击一行 = 浏览器开附件 ----
using data::asset::NoticeCat;
constexpr ImVec4 kNoticeCol[data::asset::kNoticeCats] = {
    kit::theme::kBad,          // 风险
    kit::theme::kWarn,         // 监管
    kit::theme::kGrab,         // 业绩
    kit::theme::rgb(0xffd700), // 分红
    kit::theme::kBusy,         // 股本
    kit::theme::kAcc,          // 重组
    kit::theme::rgb(0x78b4ff), // 治理
    kit::theme::kOk,           // 调研
    kit::theme::kSub,          // 其他
    kit::theme::kDim,          // 程序
};
const ImVec4 &notice_col(NoticeCat c) { return kNoticeCol[static_cast<size_t>(c)]; }
unsigned notice_bit(NoticeCat c) { return 1u << static_cast<unsigned>(c); }

void notice_bar(TabAssetState &st, const std::vector<data::asset::Notice> &all) {
  std::array<size_t, data::asset::kNoticeCats> count{};
  for (const data::asset::Notice &n : all)
    ++count[static_cast<size_t>(n.cat)];
  for (size_t c = 0; c < data::asset::kNoticeCats; ++c) {
    const NoticeCat cat = static_cast<NoticeCat>(c);
    const bool on = st.notice_cats & notice_bit(cat);
    if (c)
      ImGui::SameLine(0, 2);
    char label[48];
    std::snprintf(label, sizeof(label), "%s %zu##notice%zu", data::asset::notice_def(cat).name, count[c], c);
    if (kit::toggle_btn(label, on, count[c] == 0, on ? &notice_col(cat) : nullptr))
      st.notice_cats ^= notice_bit(cat);
    if (ImGui::IsItemClicked(ImGuiMouseButton_Right))
      st.notice_cats = st.notice_cats == notice_bit(cat) ? kNoticeAll : notice_bit(cat);
    if (ImGui::IsItemHovered())
      kit::tip("%s\n• 左键 = 显示 / 隐藏; 右键 = 只看这一类 (再点 = 全部)", data::asset::notice_def(cat).desc);
  }
  ImGui::SetNextItemWidth(-FLT_MIN);
  kit::input_text("##noticeSearch", st.notice_search, "搜索标题");
}

void notice_row(const data::asset::Notice &n, size_t i) {
  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(0);
  ImGui::PushID(static_cast<int>(i));
  char day[8];
  std::snprintf(day, sizeof(day), "%02d-%02d", base::month_of(n.d), base::mday_of(n.d));
  ImGui::PushStyleColor(ImGuiCol_Text, kit::theme::kSub);
  ImGui::Selectable(day, false, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowDoubleClick);
  ImGui::PopStyleColor();
  ImGui::PopID();
  if (ImGui::IsItemHovered()) {
    kit::Card card{.title = n.title};
    card.row("发布", base::dash(n.d) + (n.minute ? "  " + base::hm(n.minute) : std::string()))
        .row("类", data::asset::notice_def(n.cat).name)
        .note(n.url.empty() ? "无附件" : "附件 " + std::to_string(n.kb) + " KB  ·  双击 = 浏览器打开");
    card.show();
    if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) && !n.url.empty()) {
      const auto open = ImGui::GetPlatformIO().Platform_OpenInShellFn;
      assert(open && "ImGui: 无 Platform_OpenInShellFn");
      open(ImGui::GetCurrentContext(), n.url.c_str());
    }
  }
  ImGui::TableSetColumnIndex(1);
  ImGui::TextColored(notice_col(n.cat), "%s", data::asset::notice_def(n.cat).name);
  ImGui::TableSetColumnIndex(2);
  const bool loud = n.cat == NoticeCat::Risk, faint = n.cat == NoticeCat::Routine;
  ImGui::PushStyleColor(ImGuiCol_Text, loud ? kit::theme::kBad : faint ? kit::theme::kDim
                                                                       : kit::theme::kText);
  ImGui::TextUnformatted(n.title.c_str());
  ImGui::PopStyleColor();
}

void notice_page(TabAssetState &st, const data::asset::Asset &asset, const data::asset::Info &info) {
  if (st.selected_asset < 0) {
    ImGui::TextDisabled("点表里一行: 看该股公告");
    return;
  }
  const data::asset::Item &a = asset.items[static_cast<size_t>(st.selected_asset)];
  const std::string code = a.code_ex();
  st.notices.update({code, info.events.seq}, [&](std::vector<data::asset::Notice> &v) { v = data::asset::load_notices(code); });
  const std::vector<data::asset::Notice> &all = st.notices.val;
  st.notice_rows.update({st.notices.gen, st.notice_cats, st.notice_search}, [&](std::vector<int64_t> &rows) {
    rows.clear();
    base::Ym m = 0;
    for (size_t i = 0; i < all.size(); ++i) {
      const data::asset::Notice &n = all[i];
      if (!(st.notice_cats & notice_bit(n.cat)) || (!st.notice_search.empty() && n.title.find(st.notice_search) == std::string::npos))
        continue;
      if (const base::Ym nm = base::ym_of(n.d); nm != m)
        rows.push_back(-(m = nm));
      rows.push_back(static_cast<int64_t>(i));
    }
  });

  const data::asset::StockInfo *info_s = find_info(a, info.stocks);
  ImGui::Text("%s  %s", info_s && !info_s->name.empty() ? info_s->name.c_str() : "-", code.c_str());
  ImGui::SameLine();
  ImGui::TextDisabled("  共 %zu 条", all.size());
  if (all.empty()) {
    ImGui::TextDisabled("无公告 (公告月件随每轮同步构建)");
    return;
  }
  notice_bar(st, all);

  const std::vector<int64_t> &rows = st.notice_rows.val;
  if (!ImGui::BeginTable("##Notices", 3, kit::kSheetFlags | ImGuiTableFlags_ScrollY, ImVec2(0, 0)))
    return;
  ImGui::TableSetupColumn("日", ImGuiTableColumnFlags_WidthFixed);
  ImGui::TableSetupColumn("类", ImGuiTableColumnFlags_WidthFixed);
  ImGui::TableSetupColumn("标题", ImGuiTableColumnFlags_WidthStretch);
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(rows.size()));
  while (clip.Step())
    for (int r = clip.DisplayStart; r < clip.DisplayEnd; ++r) {
      const int64_t x = rows[static_cast<size_t>(r)];
      if (x >= 0) {
        notice_row(all[static_cast<size_t>(x)], static_cast<size_t>(x));
        continue;
      }
      ImGui::TableNextRow();
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg0, ImGui::GetColorU32(kit::theme::kFrame));
      ImGui::TableSetColumnIndex(0);
      ImGui::TextColored(kit::theme::kAcc, "%s", base::dash_ym(static_cast<base::Ym>(-x)).c_str());
    }
  ImGui::EndTable();
}

} // namespace

void render_tab_asset(data::asset::Asset &asset, const data::asset::Info &info, TabAssetState &asset_state, app::MarketHub &mk) {
  const data::asset::StockInfos &stock_info = info.stocks;
  const std::vector<data::asset::Item> &assets = asset.items;
  // 每资产统计由扫描一次算好 (见 ScanService::run), 这里只等它到位
  if (asset.asset_stats.size() != assets.size()) {
    ImGui::TextDisabled("等扫描…");
    return;
  }
  assert(mk.started());
  const Frame &quotes = mk.now();                                                       // 本帧的个股行情 (近况列的源)
  const std::vector<base::Ymd> days = intra_days(mk, asset_state.stock.chart.intraday); // 走势列的日轴 = 右栏日内档
  sync_view(asset_state, asset, stock_info, mk, days);                                  // 过滤条的列出数也读它

  // 左 = 过滤条 + 资产表, 右 = 行情 / 统计
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const float left = asset_state.show_right_panel ? avail.x * kSplit : avail.x;
  begin_panel("LeftTable", kit::Tone::Mid, ImVec2(left, avail.y), ImGuiWindowFlags_HorizontalScrollbar);
  filter_bar(asset_state, assets, stock_info);
  ImGui::Spacing();
  data_table(asset, stock_info, asset_state, mk, days);
  kit::end_panel();

  if (asset_state.show_right_panel) {
    ImGui::SameLine();
    begin_panel("RightPanel", kit::Tone::Mid, ImVec2(0, avail.y), 0, kit::kPanelPadTight);
    if (ImGui::BeginTabBar("##RightPanel")) {
      if (ImGui::BeginTabItem("行情")) {
        asset_state.quotes_page = true;
        // 键 = asset_id (== 全局 id)
        want(mk, asset_state.stock, asset_state.selected_asset >= 0 ? static_cast<uint32_t>(asset_state.selected_asset) : Ref::kNone);
        std::string title;
        if (const uint32_t k = asset_state.stock.shown; k != Ref::kNone) {
          assert(k < assets.size());
          const data::asset::Item &a = assets[k];
          const data::asset::StockInfo *info = find_info(a, stock_info);
          title = (info && !info->name.empty() ? info->name : std::string("-")) + "  " + a.code_ex();
        }
        render_stock_panel(mk, asset_state.stock, title);
        ImGui::EndTabItem();
      }
      if (ImGui::BeginTabItem("公告")) {
        asset_state.quotes_page = true;
        notice_page(asset_state, asset, info);
        ImGui::EndTabItem();
      }
      if (ImGui::BeginTabItem("统计")) {
        asset_state.quotes_page = false;
        cross_section(asset, stock_info, asset_state, quotes);
        ImGui::EndTabItem();
      }
      ImGui::EndTabBar();
    }
    kit::end_panel();
  }
}

} // namespace market::gui