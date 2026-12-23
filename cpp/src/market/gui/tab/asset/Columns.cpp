#include "imgui.h"
#include "lib/base/text/Format.hpp"
#include "market/gui/tab/asset/Common.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Tip.hpp"

#include <cassert>
#include <chrono>
#include <cmath>

namespace market::gui::detail {

namespace {

constexpr ImVec4 kExchCol[rule::kExchCount] = {{0.0f, 0.6f, 0.5f, 1.0f}, {0.0f, 0.4f, 0.8f, 1.0f}, {0.8f, 0.5f, 0.1f, 1.0f}}; // 交易所色 [Exch]
constexpr ImVec4 kStCol = kit::theme::kBad;                                                                                   // ST 标
constexpr ImVec4 kDimCol = kit::theme::kSub;                                                                                  // 退市标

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

// 行业展示名: 优先申万一级名, 缺名回落到代码
const std::string &industry_name(const data::asset::StockInfo &info) { return info.ind_name.empty() ? info.ind_code : info.ind_name; }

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
const Column kDefs[] = {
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

} // namespace

constinit const std::span<const Column> kColumns{kDefs};

// 基本面未载入 (stock_info 空) 或档案无此代码 → nullptr
const data::asset::StockInfo *find_info(const data::asset::Item &asset, const data::asset::StockInfos &stock_info) {
  if (stock_info.empty())
    return nullptr;
  assert(asset.asset_id < stock_info.size() && "asset::Info 未与 items 对齐");
  const data::asset::StockInfo &s = stock_info[asset.asset_id];
  return s.known ? &s : nullptr;
}

Row make_row(const data::asset::Asset &asset, const data::asset::StockInfos &stock_info, const Frame &quotes, size_t id) {
  const data::asset::Item &a = asset.items[id];
  return {a, find_info(a, stock_info), asset.asset_stats[id], quote::recent_of(quotes.of({kStock, static_cast<uint32_t>(a.asset_id)}, quote::Depth::Tail))};
}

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

} // namespace market::gui::detail
