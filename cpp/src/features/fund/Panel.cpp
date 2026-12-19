// fund — 日频 PIT 基本面实现
//
// 结构: 源    静态档案 + 网格表 + 事件表 登记进同一个 fundamental::Scan (列裁剪 + 字典键 + 跨表重段先跑):
//               网格表 → 全 D 轴网格 (kGridCols / kByteCols 一表声明: 表.列 → 列, cutoff, 清洗, ffill, 直出口)
//               事件表 → per-A 事件链 Chains (v 升序; 三表 = StmtEv 同形)
//       派生  全史网格上一遍, 只留切片窗口 [首回测日 − 15, 末]: build_hist (逐资产状态机: 资产态 + 行业 + 估值史)
//             → build_market (长窗时序 + 全市场 / 行业截面 + 股本同比); 之后网格切片, 其余历史只在事件链上
//       State per-A 沿 D 轴逐日推进的状态机 (估值分母 / 因子 raw / filter), 与按事件批量前扫逐日等价:
//               事件链一律经 Feed 游标吸收; ttm/balance 取 latest (上市前事件丢弃), 分红按报告期年份归会计年度 (最新年报年度起近 3 年 + 同口径 TTM),
//               预亏/营收区间 = Until (区间并集的流式形式), 行业 replay, trading_st 连续计数,
//               解禁 = 相邻股本变更的限售减 ∧ 流通增, 业绩预告 / 业绩快报 / 股东户数 / 龙虎榜取 latest (同 ttm), 预约披露 / 股东户数按报告期 / 截止日取最新 (同 mrq), 龙虎榜近 20 日窗,
//               送转 / 配股 按除权日对本行日 (已公告未到 → 距除权, 已到 → 最近一次的比例 + 距今), 年报 {营收, EPS, 归母净利} 按会计年度 (5 年增长 / 分红预警)
//             每日产出 node::Fund::kCount 列 (缺失 = NaN, fp16 存不下的极值也归 NaN).
//
// 注意: 本文件依赖 NaN 语义, 必须在 CMake MATH_PRECISE 列表里 (-fno-fast-math).
#include "features/fund/Panel.hpp"

#include "base/Date.hpp"
#include "base/Exec.hpp"
#include "base/Parquet.hpp"
#include "data/fundamental/Axis.hpp"
#include "data/fundamental/Derive.hpp"
#include "data/fundamental/Scan.hpp"
#include "features/Input.hpp"
#include "features/node/fund/Fund.hpp" // node::Fund::Out 输出行布局
#include "math/Lsq.hpp"
#include "math/Stat.hpp"
#include "rule/Sec.hpp"
#include "rule/ValRoll.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <map>
#include <numeric>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace features::fund {

namespace {

namespace pq = base::parquet;
namespace lsq = math::lsq;
using base::month_of;
using base::year_of;
using base::Ymd;
using data::fundamental::Announces;
using data::fundamental::Append;
using data::fundamental::Part;
using data::fundamental::report_period;
using data::fundamental::Rows;
using data::fundamental::Sink;

constexpr float kNaNF = std::numeric_limits<float>::quiet_NaN();
constexpr float kInfF = std::numeric_limits<float>::infinity();
constexpr double kNaND = std::numeric_limits<double>::quiet_NaN();

constexpr std::size_t sz(int i) { return static_cast<std::size_t>(i); }

// 财报合成项: 分项缺失视为 0, 全部缺失 → NaN
inline float sum_nan0(std::initializer_list<float> xs) {
  double s = 0.0;
  bool any = false;
  for (float x : xs)
    if (std::isfinite(x)) {
      s += static_cast<double>(x);
      any = true;
    }
  return any ? static_cast<float>(s) : kNaNF;
}
// 首选缺失 → 回退
inline float first_finite(float a, float b) { return std::isfinite(a) ? a : b; }
// 出口: sat = fp16 存不下的极值 / +inf 违约束标记 → NaN; pos = 正值口, 其余 → NaN; bit = 0/1 口
inline float sat(float v) { return (std::isfinite(v) && v > -kFp16Max && v < kFp16Max) ? v : kNaNF; }
inline float pos(float v) { return (std::isfinite(v) && v > 0.0f) ? v : kNaNF; }
inline float bit(bool b) { return b ? 1.0f : 0.0f; }

// 逐资产活计重轻不一 (A 轴按入轴序, 老股全史 / 新股短史混排): 资产切 kStrip 宽的条带动态抢单, fn(a0, a1, tid)
constexpr int kStrip = 16;
template <class Fn>
void strips(base::exec::ForkJoin &pool, int n_a, Fn &&fn) {
  pool.tasks((n_a + kStrip - 1) / kStrip, [&](int i, int tid) { fn(i * kStrip, std::min(n_a, (i + 1) * kStrip), tid); });
}

// ============================================================================
// 轴 + 静态 meta
// ============================================================================
struct Axes {
  std::vector<Ymd> dates;                  // 升序, 全交易日历截到 today
  std::vector<std::chrono::sys_days> days; // 同上, 日历日
  int n_a = 0;
  int warm3y = 0; // 数据轴满 3 年的首日 (dividend_st / flt_div 生效起点)

  int n_d() const { return static_cast<int>(dates.size()); }
  // 日轴查询 (base::lower / upper 的 int 口): #{< d} / #{≤ d}
  int lower(Ymd d) const { return static_cast<int>(base::lower(dates, d)); }
  int upper(Ymd d) const { return static_cast<int>(base::upper(dates, d)); }
  // d 是交易日 → 其下标; 否则 -1
  int exact(Ymd d) const {
    const std::size_t i = base::index(dates, d);
    return i < dates.size() ? static_cast<int>(i) : -1;
  }
  // 首个年份 ≥ y 的下标; 无 → n_d
  int year0(int y) const { return lower(y * 10000 + 101); }
};

struct Meta {
  // 与 A 轴同序; 0 = 缺失 (list 缺失 = 永未上市)
  std::vector<Ymd> list, delist;
  std::vector<std::uint8_t> main_board; // list_sector == 1
  std::vector<std::uint8_t> board;      // Board (rule/Sec.hpp board_of)
};

// ============================================================================
// 网格: [a-major, d-minor], 行 d ∈ 窗口 [g0, g0 + n_g). 源网格 build 期覆盖全 D 轴 (g0 = 0), 切片后与派生网格同窗
// ============================================================================
struct Win {
  int g0 = 0, n_g = 0;
  std::size_t at(int a, int d) const {
    assert(d >= g0 && d < g0 + n_g && "网格窗口不覆盖该日");
    return sz(a) * sz(n_g) + sz(d - g0);
  }
};

template <class T, std::size_t N>
struct Grid : Win {
  std::vector<T> g[N];

  T operator()(std::size_t c, int a, int d) const { return g[c][at(a, d)]; }
  T *row(std::size_t c, int a) { return g[c].data() + sz(a) * sz(n_g); }
  const T *row(std::size_t c, int a) const { return g[c].data() + sz(a) * sz(n_g); }
  void alloc(int n_a, int w0, int wn, T fill) {
    g0 = w0, n_g = wn;
    for (auto &x : g)
      x.assign(sz(n_a) * sz(wn), fill);
  }
  // 窗口起点切到 w0 (只从 g0 = 0 切): 逐列拷贝 (峰值 = 全网格 + 一列切片), 已释放的列跳过
  void slice(int n_a, int w0) {
    assert(g0 == 0 && w0 >= 0 && w0 <= n_g);
    if (w0 == 0)
      return;
    const int nn = n_g - w0;
    for (auto &x : g) {
      if (x.empty())
        continue;
      std::vector<T> out(sz(n_a) * sz(nn));
      for (int a = 0; a < n_a; ++a)
        std::copy_n(x.begin() + static_cast<std::ptrdiff_t>(a) * n_g + w0, nn, out.begin() + static_cast<std::ptrdiff_t>(a) * nn);
      x.swap(out);
    }
    g0 = w0, n_g = nn;
  }
};

// ============================================================================
// 源网格列 (各表 cutoff 语义见 Fund.hpp 文件头 PIT 口径): 源表 date = T 的行 → 行 T − cutoff (须是交易日)
//   浮点列: 清洗 (NaN = 缺失, ffill 透传; 违约束 → +inf 标记 "业务异常", ffill 不传播) + 可选 ffill;
//           直出口 out = pos(格) × 单位 (Pos) / sat(格 × 单位) (其余)
//   字节列: 行 → 派生值 (无行 = 0, 不 ffill); 直出口 out = 格
// ============================================================================
enum F : std::size_t {
  f_close,
  f_pre_close,
  f_adj,
  f_volume,
  f_shares,
  f_close_shares,
  f_float,
  f_free,
  f_lim_up,
  f_lim_dn,
  f_rz_bal,
  f_rq_bal,
  f_rz_buy,
  f_rz_repay,
  f_rq_sell,
  f_rq_repay,
  f_deal,
  kFCount
};
enum U : std::size_t {
  u_st,
  u_susp,
  u_margin,
  u_live,
  u_ind,
  kUCount
};
enum class Clean : std::uint8_t { Raw,
                                  Pos,
                                  NonNeg };

inline float clean_cell(Clean c, float v) {
  if (c == Clean::Raw || std::isnan(v))
    return v;
  return (std::isfinite(v) && (c == Clean::Pos ? v > 0.0f : v >= 0.0f)) ? v : kInfF;
}

struct GridCol {
  std::string_view table, col;
  int cutoff;
  Clean clean;
  bool ffill;
  std::size_t out; // 直出口 node::Fund::Out; node::Fund::kCount = 不直出
  float unit;
};
constexpr GridCol kGridCols[kFCount] = {
    // real_bar1d: close CUTOFF=-1; pre_close / adjust_factor CUTOFF=0 (盘前可知: 交易所公布前收, 除权事先公告);
    //   volume CUTOFF=0 (row T = T 日成交 [股], 无行 = NaN; 只供 build_market)
    {"cn_stock_real_bar1d", "close", -1, Clean::Pos, true, node::Fund::kCount, 1.0f},
    {"cn_stock_real_bar1d", "pre_close", 0, Clean::Pos, true, node::Fund::pre_close, 1.0f},
    {"cn_stock_real_bar1d", "adjust_factor", 0, Clean::Pos, true, node::Fund::adj_factor, 1.0f},
    {"cn_stock_real_bar1d", "volume", 0, Clean::Raw, false, node::Fund::kCount, 1.0f},
    // shares CUTOFF=0: 按生效日记账, 除权日与 adj_factor 同日变动, 盘前公告可知 (按 -1 则送转/除权日股本滞后一天而价格已调整, mcap/换手率当日错位);
    //   total_shares 另落收盘口 (CUTOFF=-1, 与 close 同行): 收盘市值 = close × 收盘口股本, 送转除权日不错配
    {"cn_stock_shares", "total_shares", 0, Clean::Pos, true, node::Fund::total_shares, 1e-8f},
    {"cn_stock_shares", "total_shares", -1, Clean::Pos, true, node::Fund::kCount, 1.0f},
    {"cn_stock_shares", "a_float_shares", 0, Clean::Pos, true, node::Fund::float_shares, 1e-8f},
    {"cn_stock_shares", "free_float_shares", 0, Clean::Pos, true, node::Fund::free_shares, 1e-8f},
    // real_bar1d.upper_limit / lower_limit CUTOFF=0: date=T 行即 T 当日适用涨跌停, 由 pre_close(T) 推出, 盘前可知 (同 pre_close; 按 -1 则全列滞后一天, 涨跌停次日必被打穿)
    //   与 cn_stock_limit_price 同值, 但后者有整段缺行 (北交所 2023 下半年): ffill 会把旧涨跌停价沿用到价格早已离开的日子
    {"cn_stock_real_bar1d", "upper_limit", 0, Clean::Pos, true, node::Fund::lim_up, 1.0f},
    {"cn_stock_real_bar1d", "lower_limit", 0, Clean::Pos, true, node::Fund::lim_dn, 1.0f},
    // margin_trading_detail CUTOFF=-1: date=T 行是 T 日盘后余额/流量 (余额差 = 当行买入-偿还, 已验证), 交易所 T+1 盘前公布 → T+1 起可用
    //   (按 0 则盘中用当日盘后数据, 未来函数)
    {"cn_stock_margin_trading_detail", "financing_balance", -1, Clean::NonNeg, false, node::Fund::rz_bal, 1e-8f},
    {"cn_stock_margin_trading_detail", "securities_lending_balance", -1, Clean::NonNeg, false, node::Fund::rq_bal, 1e-8f},
    {"cn_stock_margin_trading_detail", "financing_purchase", -1, Clean::NonNeg, false, node::Fund::rz_buy_amt, 1e-8f},
    {"cn_stock_margin_trading_detail", "financing_repayment", -1, Clean::NonNeg, false, node::Fund::rz_repay_amt, 1e-8f},
    {"cn_stock_margin_trading_detail", "securities_lending_sales_quantity", -1, Clean::NonNeg, false, node::Fund::rq_sell_vol, 1e-4f},
    {"cn_stock_margin_trading_detail", "securities_lending_repayment_quantity", -1, Clean::NonNeg, false, node::Fund::rq_repay_vol, 1e-4f},
    // real_bar1d.deal_number CUTOFF=-1: T 日成交笔数, 与 close 同为 T 盘后可知 (无行 = NaN, 不 ffill)
    {"cn_stock_real_bar1d", "deal_number", -1, Clean::NonNeg, false, node::Fund::deal_n, 1e-4f},
};

struct ByteCol {
  std::string_view table, c0, c1; // 空表 = 不来自源表; 空列 = 不读 (取 0)
  int cutoff;
  std::uint8_t (*of)(int x0, int x1);
  std::size_t out;
};
constexpr ByteCol kByteCols[kUCount] = {
    // status CUTOFF=0, 4 态: st 1/2 优先; 否则 risk_warning=1 → 3 (退市整理期)
    {"cn_stock_status", "st_status", "is_risk_warning", 0, [](int st, int rw) -> std::uint8_t { return st == 1 ? 1 : st == 2 ? 2
                                                                                                                 : rw != 0   ? 3
                                                                                                                             : 0; }, node::Fund::st_level},
    {"cn_stock_status", "suspended", "", 0, [](int sp, int) -> std::uint8_t { return sp != 0; }, node::Fund::flt_susp},
    // 两融标的 = 两融明细有行 (CUTOFF=-1, 同余额)
    {"cn_stock_margin_trading_detail", "", "", -1, [](int, int) -> std::uint8_t { return 1; }, node::Fund::is_margin},
    // 资产态 / 行业 replay (build_hist 判定, 行业截面 build_market 读)
    {"", "", "", 0, nullptr, node::Fund::live},
    {"", "", "", 0, nullptr, node::Fund::ind_l1},
};
static_assert([] {
  for (const GridCol &c : kGridCols)
    if (c.cutoff != 0 && c.cutoff != -1)
      return false;
  for (const ByteCol &c : kByteCols)
    if (c.cutoff != 0 && c.cutoff != -1)
      return false;
  return true;
}(),
              "网格列 cutoff 只取 0 / −1 (GridScan 按 −cutoff 取行)");

// 网格表 → 其列里最紧的 cutoff (0 比 −1 紧: 要齐到次日盘前); 首见序
std::vector<std::pair<std::string_view, int>> grid_tables() {
  std::vector<std::pair<std::string_view, int>> out;
  const auto put = [&](std::string_view t, int cutoff) {
    if (t.empty())
      return;
    const auto it = std::find_if(out.begin(), out.end(), [&](const auto &x) { return x.first == t; });
    if (it == out.end())
      out.emplace_back(t, cutoff);
    else
      it->second = std::max(it->second, cutoff);
  };
  for (const GridCol &c : kGridCols)
    put(c.table, c.cutoff);
  for (const ByteCol &c : kByteCols)
    put(c.table, c.cutoff);
  return out;
}

// ============================================================================
// PIT 事件 (只含本模块用到的字段; v = 可见行)
// ============================================================================
constexpr std::string_view kMetaTable = "cn_stock_basic_info";

// 事件表: 一律 CUTOFF=-1 (公告日 T 盘后可知), 公告日 Floor 到交易日
enum EvTable : std::size_t {
  e_ttm,
  e_balance,
  e_income,
  e_cashflow,
  e_nonrecur,
  e_dividend,
  e_capital,
  e_forecast,
  e_disclosure,
  e_ind_comp,
  e_ind_change,
  e_holder,
  e_lhb,
  e_express,
  e_allot,
  kEvTableCount
};
constexpr std::string_view kEventTables[kEvTableCount] = {
    "cn_stock_financial_ttm_shift", "cn_stock_financial_balance_general_pit", "cn_stock_financial_income_general_pit",
    "cn_stock_financial_cashflow_general_pit", "cn_stock_financial_notes_shift", "cn_stock_dividend", "cn_stock_capital",
    "forecast", "disclosure", "cn_stock_industry_component", "cn_stock_industry_change", "cn_stock_shareholder",
    "cn_stock_dragon_list", "express", "cn_stock_allotment"};

struct FinancialTtmEv {
  std::int32_t v;
  std::int32_t report_date;
  float total_operating_revenue_ttm;
  float net_profit_to_parent_shareholders_ttm;
  float net_profit_ttm; // 含少数 (roa 分子)
  float net_cffoa_ttm;
  float net_cffoa_ttm_ly; // 同一公告里的去年同期
};
// 三表项 (下标即项). 资产负债表与 node::Fund::bs_ta.. 同序 (MRQ 直出); 合成项在读入时 NaN→0 求和, 全缺 → NaN
enum BalanceItem : std::size_t {
  bs_ta,       // 总资产
  bs_tl,       // 总负债
  bs_ncl,      // 非流动负债
  bs_ibd,      // 有息负债 = 短期借款 + 一年内到期非流动负债 + 长期借款 + 应付债券
  bs_ca,       // 流动资产
  bs_cl,       // 流动负债
  bs_cash,     // 货币资金
  bs_inv,      // 存货
  bs_ar,       // 应收账款
  bs_ap,       // 应付账款
  bs_fa_cip,   // 固定资产 + 在建工程
  bs_intang,   // 无形资产
  bs_eq,       // 归母普通股权益 = 归母权益 − 其他权益工具 (永续债 / 优先股; 缺 → 0)
  bs_minority, // 少数股东权益
  bs_nr,       // 应收票据 + 应收款项融资
  bs_prepay,   // 预付款项
  bs_oar,      // 其他应收款 (合计口径优先)
  bs_ctr_a,    // 合同资产
  bs_fin_a,    // 金融投资 = 交易性 + 可供出售 + 持有至到期 + 债权 + 其他债权 + 其他权益工具 + 其他非流动金融资产
  bs_lt_eqi,   // 长期股权投资
  bs_inv_re,   // 投资性房地产
  bs_gw,       // 商誉
  bs_dev,      // 开发支出
  bs_rou,      // 使用权资产
  bs_np,       // 应付票据
  bs_adv,      // 预收款项 + 合同负债 (2018 新收入准则后预收转合同负债, 合并跨口径)
  bs_emp,      // 应付职工薪酬
  bs_tax,      // 应交税费
  bs_oap,      // 其他应付款 (合计口径优先)
  bs_stb,      // 短期借款
  bs_ncl1y,    // 一年内到期的非流动负债
  bs_ltb,      // 长期借款
  bs_bond,     // 应付债券
  bs_lease,    // 租赁负债
  bs_share,    // 股本
  bs_capr,     // 资本公积
  bs_re,       // 留存收益 = 盈余公积 + 未分配利润
  bs_treas,    // 库存股
  kBalanceCount
};
// 利润表 / 现金流量表: 值 = 报告期年初至今累计 (YTD); 三口径 (Q 单季 / TTM / LYR) 在 YtdState 里由报告期差分得到; 与 node::Fund::pl_* / cf_* 三口一组同序
enum IncomeItem : std::size_t {
  inc_rev,       // 营业总收入
  inc_cogs,      // 营业成本
  inc_cost,      // 营业总成本
  inc_op,        // 营业利润
  inc_ebit,      // 利润总额 + 利息费用 (利息费用缺 → 财务费用)
  inc_int,       // 利息费用 (同上回退)
  inc_tax,       // 所得税
  inc_np,        // 净利润 (含少数)
  inc_np_parent, // 归母净利润
  inc_eps,       // 基本 EPS [元]
  inc_sell,      // 销售费用
  inc_admin,     // 管理费用
  inc_rd,        // 研发费用
  inc_finexp,    // 财务费用
  inc_levy,      // 税金及附加
  inc_impair,    // 减值损失 = 资产减值损失 + 信用减值损失 (源表损失为正)
  inc_invest,    // 投资收益
  inc_fv,        // 公允价值变动收益
  inc_oinc,      // 其他收益
  inc_nonop,     // 营业外收支净额 = 营业外收入 − 营业外支出
  kIncomeCount
};
enum CashflowItem : std::size_t {
  cf_ocf,      // 经营活动现金流净额
  cf_icf,      // 投资活动现金流净额
  cf_fin,      // 筹资活动现金流净额
  cf_net,      // 现金及等价物净增加
  cf_capex,    // 购建固定/无形/长期资产支付
  cf_div,      // 分配股利利润或偿付利息支付
  cf_da,       // 折旧 + 无形摊销 + 长期待摊摊销 (间接法附表, 多为年报/半年报)
  cf_sales,    // 销售商品提供劳务收到的现金
  cf_goods,    // 购买商品接受劳务支付的现金
  cf_emp,      // 支付给职工以及为职工支付的现金
  cf_inv_paid, // 投资支付的现金
  cf_acq,      // 取得子公司及其他营业单位支付的现金净额
  cf_disp,     // 处置固定 / 无形 / 长期资产收回的现金净额
  cf_equity,   // 吸收投资收到的现金
  cf_borrow,   // 取得借款收到的现金
  cf_repay,    // 偿还债务支付的现金
  kCashflowCount
};
// 三表事件 (每公告每报告期一行, 含追溯重述行)
template <std::size_t N>
struct StmtEv {
  std::int32_t v;
  std::int32_t report_date;
  float x[N];
};
using BalanceEv = StmtEv<kBalanceCount>;
using IncomeEv = StmtEv<kIncomeCount>;
using CashflowEv = StmtEv<kCashflowCount>;
static_assert(node::Fund::bs_treas == node::Fund::bs_ta + std::size_t{bs_treas} && bs_treas + 1 == kBalanceCount, "资产负债表项序须与 node::Fund::Out 一致");
static_assert(node::Fund::pl_nonop_lyr == node::Fund::pl_rev_q + 3 * std::size_t{kIncomeCount} - 1, "利润表项序须与 node::Fund::Out 一致");
static_assert(node::Fund::cf_repay_lyr == node::Fund::cf_ocf_q + 3 * std::size_t{kCashflowCount} - 1, "现金流量表项序须与 node::Fund::Out 一致");
// 单季同比 / SUE 的项: 与 node::Fund::pl_rev_q_yoy.. / cf_ocf_q_yoy.. 每项 {yoy, sue} 一对同序
constexpr IncomeItem kQInc[] = {inc_rev, inc_op, inc_np_parent};
constexpr CashflowItem kQCf[] = {cf_ocf};
static_assert(node::Fund::pl_npp_q_sue == node::Fund::pl_rev_q_yoy + 2 * std::size(kQInc) - 1, "利润表单季同比项序须与 node::Fund::Out 一致");
static_assert(node::Fund::cf_ocf_q_sue == node::Fund::cf_ocf_q_yoy + 2 * std::size(kQCf) - 1, "现金流量表单季同比项序须与 node::Fund::Out 一致");
static_assert(node::Fund::pl_eps_g5y == node::Fund::pl_rev_g5y + 1, "5 年增长两项 {营收, EPS} 须与 node::Fund::Out 同序");

// 三表取值表 (StmtEv 同形, 一张表一份 add_stmt): 直取项 direct (项 ← 一列) + 分项列 parts (下标 = 槽) → compose 由分项与直取项算合成项.
//   合成: sum_nan0 = 分项缺失视为 0, 全缺 → NaN; first_finite = 首选缺失 → 回退; 直加 = 任一缺 → NaN. 每项恰被写一次 (add_stmt 断言)
struct ItemCol {
  std::size_t k; // 直取: 项; 分项: 槽
  std::string_view col;
};
template <std::size_t N>
struct StmtSrc {
  EvTable t;
  std::span<const ItemCol> direct, parts;
  void (*compose)(const float *p, float *x);
};
template <std::size_t N>
constexpr bool slots_ok(const ItemCol (&parts)[N]) {
  for (std::size_t i = 0; i < N; ++i)
    if (parts[i].k != i)
      return false;
  return true;
}

constexpr ItemCol kBsDirect[] = {
    {bs_ta, "total_assets"}, {bs_tl, "total_liabilities"}, {bs_ncl, "total_noncurr_liabilities"}, {bs_ca, "total_current_assets"}, {bs_cl, "total_current_liabilities"}, {bs_cash, "moneytary_assets"}, {bs_inv, "inventories"}, {bs_ar, "accounts_receivable"}, {bs_ap, "accounts_payable"}, {bs_intang, "intangible_assets"}, {bs_minority, "minority_interests"}, {bs_prepay, "prepayments"}, {bs_ctr_a, "contract_assets"}, {bs_lt_eqi, "longterm_equity_investments"}, {bs_inv_re, "investment_property"}, {bs_gw, "goodwill"}, {bs_dev, "development_costs"}, {bs_rou, "right_of_use_assets"}, {bs_np, "notes_payable"}, {bs_emp, "employee_benefits_payable"}, {bs_tax, "taxes_and_levies_payable"}, {bs_stb, "shortterm_borrowings"}, {bs_ncl1y, "noncurr_liabilities_due_within_1y"}, {bs_ltb, "longterm_borrowings"}, {bs_bond, "bonds_payable"}, {bs_lease, "lease_liabilities"}, {bs_share, "share_capital"}, {bs_capr, "capital_reserves"}, {bs_treas, "treasury_shares"}};
enum BsPart : std::size_t { bp_tep,
                            bp_oei,
                            bp_fa,
                            bp_fa_sum,
                            bp_cip,
                            bp_cip_sum,
                            bp_nr,
                            bp_rf,
                            bp_oar,
                            bp_oar_sum,
                            bp_tfa,
                            bp_afs,
                            bp_htm,
                            bp_dinv,
                            bp_odinv,
                            bp_oeinv,
                            bp_oncfa,
                            bp_adv,
                            bp_ctr_l,
                            bp_oap,
                            bp_oap_sum,
                            bp_sr,
                            bp_up };
constexpr ItemCol kBsParts[] = {
    {bp_tep, "total_equity_to_parent_shareholders"}, {bp_oei, "other_equity_instruments"},
    // 2018 报表格式后 fixed_assets / construction_in_progress 半数为空, 值在 *_sum (固定资产合计 / 在建工程合计); 旧年份反之
    {bp_fa, "fixed_assets"},
    {bp_fa_sum, "fixed_assets_sum"},
    {bp_cip, "construction_in_progress"},
    {bp_cip_sum, "construction_in_progress_sum"},
    {bp_nr, "notes_receivable"},
    {bp_rf, "receivables_financing"},
    {bp_oar, "other_receivables"},
    {bp_oar_sum, "other_receivables_sum"},
    {bp_tfa, "tradable_fin_assets"},
    {bp_afs, "available_for_sale_fin_assets"},
    {bp_htm, "held_to_maturity_invesments"},
    {bp_dinv, "debt_investments"},
    {bp_odinv, "other_debt_investments"},
    {bp_oeinv, "other_equity_investments"},
    {bp_oncfa, "other_noncurr_fin_assets"},
    {bp_adv, "advances"},
    {bp_ctr_l, "contract_liabilities"},
    {bp_oap, "other_payables"},
    {bp_oap_sum, "other_payables_sum"},
    {bp_sr, "surplus_reserve"},
    {bp_up, "undistributed_profit"}};
static_assert(slots_ok(kBsParts) && std::size(kBsDirect) + 9 == kBalanceCount);
constexpr StmtSrc<kBalanceCount> kBalance{e_balance, kBsDirect, kBsParts, [](const float *p, float *x) {
                                            x[bs_ibd] = sum_nan0({x[bs_stb], x[bs_ncl1y], x[bs_ltb], x[bs_bond]});
                                            x[bs_fa_cip] = sum_nan0({first_finite(p[bp_fa_sum], p[bp_fa]), first_finite(p[bp_cip_sum], p[bp_cip])});
                                            x[bs_eq] = p[bp_tep] - first_finite(p[bp_oei], 0.0f);
                                            x[bs_nr] = sum_nan0({p[bp_nr], p[bp_rf]});
                                            x[bs_oar] = first_finite(p[bp_oar_sum], p[bp_oar]);
                                            x[bs_fin_a] = sum_nan0({p[bp_tfa], p[bp_afs], p[bp_htm], p[bp_dinv], p[bp_odinv], p[bp_oeinv], p[bp_oncfa]});
                                            x[bs_adv] = sum_nan0({p[bp_adv], p[bp_ctr_l]});
                                            x[bs_oap] = first_finite(p[bp_oap_sum], p[bp_oap]);
                                            x[bs_re] = sum_nan0({p[bp_sr], p[bp_up]});
                                          }};

constexpr ItemCol kIncDirect[] = {
    {inc_rev, "total_operating_revenue"}, {inc_cogs, "operating_costs"}, {inc_cost, "total_operating_costs"}, {inc_op, "operating_profit"}, {inc_tax, "income_tax_expense"}, {inc_np, "net_profit"}, {inc_np_parent, "net_profit_to_parent_shareholders"}, {inc_eps, "eps_basic"}, {inc_sell, "selling_epense"}, {inc_admin, "administrative_expense"}, {inc_rd, "research_and_development_expense"}, {inc_finexp, "finance_expense"}, {inc_levy, "taxes_and_levies"}, {inc_invest, "invest_income"}, {inc_fv, "fair_value_chg_gain"}, {inc_oinc, "other_income"}};
enum IncPart : std::size_t { ip_tp,
                             ip_fie,
                             ip_ail,
                             ip_cil,
                             ip_noi,
                             ip_noc };
constexpr ItemCol kIncParts[] = {{ip_tp, "total_profit"}, {ip_fie, "fin_interest_expense"}, {ip_ail, "asset_impairment_loss"}, {ip_cil, "credit_impairment_loss"}, {ip_noi, "nonoperating_income"}, {ip_noc, "nonoperating_costs"}};
static_assert(slots_ok(kIncParts) && std::size(kIncDirect) + 4 == kIncomeCount);
constexpr StmtSrc<kIncomeCount> kIncome{e_income, kIncDirect, kIncParts, [](const float *p, float *x) {
                                          x[inc_int] = first_finite(p[ip_fie], x[inc_finexp]);
                                          x[inc_ebit] = p[ip_tp] + x[inc_int];
                                          x[inc_impair] = sum_nan0({p[ip_ail], p[ip_cil]});
                                          x[inc_nonop] = sum_nan0({p[ip_noi], -p[ip_noc]});
                                        }};

constexpr ItemCol kCfDirect[] = {
    {cf_ocf, "net_cffoa"}, {cf_icf, "net_cffia"}, {cf_fin, "net_cfffa"}, {cf_net, "netinc_in_cce"}, {cf_capex, "cash_paid_for_filt_assets"}, {cf_div, "cash_paid_for_dividends_profits_interests"}, {cf_sales, "cash_received_from_sales_and_services"}, {cf_goods, "cash_paid_for_goods_and_services"}, {cf_emp, "cash_paid_for_employees"}, {cf_inv_paid, "cash_paid_for_investments"}, {cf_acq, "cash_paid_by_acquiring_subsidiaries"}, {cf_disp, "net_cash_received_from_disposal_filt_assets"}, {cf_equity, "capital_contributions_received"}, {cf_borrow, "cash_received_from_borrowings"}, {cf_repay, "cash_paid_for_debt_repayment"}};
enum CfPart : std::size_t { cp_dep,
                            cp_am_ia,
                            cp_am_ld };
constexpr ItemCol kCfParts[] = {{cp_dep, "depreciation_of_fa_oga_pba"}, {cp_am_ia, "amorization_of_intangible_assets"}, {cp_am_ld, "amortization_of_longterm_deferred_expenses"}};
static_assert(slots_ok(kCfParts) && std::size(kCfDirect) + 1 == kCashflowCount);
constexpr StmtSrc<kCashflowCount> kCashflow{e_cashflow, kCfDirect, kCfParts, [](const float *p, float *x) {
                                              x[cf_da] = sum_nan0({p[cp_dep], p[cp_am_ia], p[cp_am_ld]});
                                            }};

struct NonrecurEv { // notes_shift 主记录: 非经常性损益 (归母口径) 于报告期 R 的 TTM / 单季 + 公告内上年年报 (R 为年报即 R) 的年度值
  std::int32_t v;
  std::int32_t report_date;
  float nonrecurring_ttm;
  float nonrecurring_q;
  float nonrecurring_lyr;
};
struct CapitalEv { // 股本结构变更: 境外上市股 (H 股等) = 总股本 − A 股 − B 股; 限售合计 / A 股流通 (解禁 = 限售减 ∧ 流通增); 缺 → NaN
  std::int32_t v;
  float foreign;
  float total, float_a, rest;
};
struct DividendEv { // 税前每股现金; build 时按公告日股本 (全史网格) 换成总额, 之后网格切片不再覆盖历史事件
  std::int32_t v;
  std::int32_t report_date;
  float pre;       // 税前 × 股本 (dy / flt_div / dividend_st 的合计); 非 finite / ≤0 → 0
  float bonus;     // 每股送股 + 转增 (缺项按 0)
  std::int32_t ex; // 除权除息日 (0 = 未定)
};
struct ForecastEv { // 业绩预告: 方向 (dir_of) / 归母净利同比 [ratio, 上下限中值] / 归母净利 [元, 上下限中值]; 首亏 / 续亏 (loss) 兼作年报预亏区间
  std::int32_t v;
  std::int32_t end_date;
  std::int8_t dir;
  bool loss;
  float yoy;
  float np;
  float last_parent_net;
};
struct ExpressEv { // 业绩快报: 归母净利同比 [ratio, 对快报所列去年同期] / 归母净利 [元] / 摊薄 ROE [%]
  std::int32_t v;
  float yoy;
  float np;
  float roe;
};
struct AllotEv { // 配股: 每股配股比例 / 除权日 (0 = 未定)
  std::int32_t v;
  float ratio;
  std::int32_t ex;
};
struct DisclosureEv { // 预约披露: 报告期 → 预约日 (同报告期后到的改期盖前)
  std::int32_t v;
  std::int32_t end_date, pre_date;
};
struct IndustryEv {
  std::int32_t v;
  std::uint8_t l1;
};
struct HolderEv { // 股东户数: 截止日 → 户数 (总股本口径; 同截止日后到的更正盖前)
  std::int32_t v;
  std::int32_t end_date;
  float n;
};
struct LhbEv { // 龙虎榜 (一资产一上榜日一行): 席位净买 / 席位成交 占个股成交额 [ratio]
  std::int32_t v;
  float net_ratio, deal_ratio;
};

// 业绩预告类型 → 方向; 未知类型 → assert (新类型须先定方向)
std::int8_t dir_of(std::string_view t) {
  for (const std::string_view s : {"预增", "略增", "扭亏", "减亏", "续盈"})
    if (t == s)
      return 1;
  for (const std::string_view s : {"预减", "略减", "首亏", "续亏", "增亏"})
    if (t == s)
      return -1;
  assert((t == "不确定" || t == "其他") && "业绩预告类型未登记方向");
  return 0;
}

// per-A 事件链: 资产 a 的链 = ev[off[a], off[a+1]); 链内 v 升序, 同 v 保持段序 (与线程调度无关)
template <class Ev>
struct Chains {
  std::vector<std::size_t> off;
  std::vector<Ev> ev;
  std::span<const Ev> operator[](int a) const { return {ev.data() + off[sz(a)], off[sz(a) + 1] - off[sz(a)]}; }
  std::span<Ev> operator[](int a) { return {ev.data() + off[sz(a)], off[sz(a) + 1] - off[sz(a)]}; }
};

struct Events {
  Chains<FinancialTtmEv> ttm;
  Chains<BalanceEv> balance;
  Chains<IncomeEv> income;
  Chains<CashflowEv> cashflow;
  Chains<NonrecurEv> nonrecur;
  Chains<DividendEv> dividend;
  Chains<CapitalEv> capital;
  Chains<ForecastEv> forecast;
  Chains<DisclosureEv> disclosure;
  Chains<IndustryEv> industry; // component (月初快照) + change (月内增量; 同 v 排后覆盖)
  Chains<HolderEv> holder;
  Chains<LhbEv> lhb;
  Chains<ExpressEv> express;
  Chains<AllotEv> allot;
};

// 派生网格项 (行 = 状态日)
//   行情派生: 数据日 T 的值落行 T+1 (同 close 的 cutoff −1), 与 node::Fund::ret_12_1.. 同序直出;
//   另附股本同比: 行 d 的总股本口 (cutoff 0) 对一年前回看, 直出 node::Fund::shares_yoy (逐资产全史回看, 与行情派生同一遍)
enum MarketItem : std::size_t {
  mk_ret_12_1,
  mk_ret_1d,
  mk_ret_5d,
  mk_ret_20d,
  mk_ret_60d,
  mk_ret_120d,
  mk_ret_250d,
  mk_turn_20_250,
  mk_ivol,
  mk_resvol,
  mk_beta,
  mk_trend,
  mk_ind_ret_1d,
  mk_ind_ret_5d,
  mk_ind_ret_20d,
  mk_ind_ret_60d,
  mk_ind_ret_120d,
  mk_ind_ret_250d,
  mk_shares_yoy,
  kMarketCount
};
static_assert(node::Fund::ind_ret_250d == node::Fund::ret_12_1 + std::size_t{mk_ind_ret_250d} && node::Fund::ret_250d == node::Fund::ret_12_1 + std::size_t{mk_ret_250d},
              "行情派生项序须与 node::Fund::Out 一致");
//   估值史七口: 网格 [k] = <口>_pct5y, [kHvCount + k] = <口>_lo_curv, 与 node::Fund::pe_pct5y.. 同序直出; fp16 存 (落盘同精度, 逐位不变)
enum HistVal : std::size_t {
  hv_pe,
  hv_pb,
  hv_ps,
  hv_pcf,
  hv_dy,
  hv_roe, // 质量口起 (键 = 值本身, 最低档不换价格线)
  hv_roa,
  kHvCount
};
static_assert(node::Fund::pe_lo_curv == node::Fund::pe_pct5y + std::size_t{kHvCount} && node::Fund::roa_lo_curv == node::Fund::pe_pct5y + 2 * std::size_t{kHvCount} - 1,
              "估值史七口序须与 node::Fund::Out 一致");

} // namespace

// ============================================================================
// Data: Panel 的全部内容 (只读共享)
// ============================================================================
struct Data {
  Axes axes;
  Meta meta;
  Grid<float, kFCount> f;        // 源浮点网格
  Grid<std::uint8_t, kUCount> u; // 源字节网格 + 资产态
  Events ev;
  Grid<float, kMarketCount> market;  // 行情派生
  Grid<_Float16, 2 * kHvCount> hist; // 估值史
};

namespace {

// ============================================================================
// vd 日 → D 轴 row (网格 / 事件同一入口)
//   Exact: 须是交易日 (网格);  Floor: 落到 ≤ 它的最近交易日 (事件)
//   再按 cutoff 平移 (row = idx − cutoff), 越界 / 缺失 → -1. 行按日成块, 只在换日时查一次.
// ============================================================================
enum class Align { Exact,
                   Floor };

class RowOf {
public:
  RowOf(const Axes &axes, Align align, int cutoff) : axes_(axes), align_(align), cutoff_(cutoff) {}
  int operator()(Ymd d) {
    if (d != last_) {
      last_ = d;
      row_ = resolve(d);
    }
    return row_;
  }

private:
  int resolve(Ymd d) const {
    if (d <= 0)
      return -1;
    const int i = align_ == Align::Exact ? axes_.exact(d) : axes_.upper(d) - 1; // 不晚于 d 的末个交易日 (事件 visible → 上一交易日)
    const int r = i - cutoff_;
    return (i >= 0 && r >= 0 && r < axes_.n_d()) ? r : -1;
  }
  const Axes &axes_;
  Align align_;
  int cutoff_;
  Ymd last_ = -1;
  int row_ = -1;
};

// 网格一行 (一个资产) forward fill: finite 记 last; NaN 用 last 填; +inf 保留标记
void row_ffill(float *row, int n_d) {
  float last = kNaNF;
  for (int d = 0; d < n_d; ++d) {
    const float v = row[d];
    if (std::isfinite(v))
      last = v;
    else if (std::isnan(v) && std::isfinite(last))
      row[d] = last;
  }
}

// ============================================================================
// 源扫描
// ============================================================================
// 网格表: 每张源表一个 fold, 写它名下全部网格列. 同一 (a, row) 只来自唯一一个源日期 (row = idx − cutoff
// 是双射) ⇒ 分片写集不相交, 免锁 (Sink). add 登记, Scan::run 之后 finish 做 ffill.
struct GridScan {
  std::vector<Part<Sink>> parts; // 与 grid_tables() 同序; 登记前定长 (Scan 持其地址)
  void add(data::fundamental::Scan &scan, Data &D);
  void finish(base::exec::ForkJoin &pool, Data &D) const;
};

void GridScan::add(data::fundamental::Scan &scan, Data &D) {
  const Axes &axes = D.axes;
  D.f.alloc(axes.n_a, 0, axes.n_d(), kNaNF);
  D.u.alloc(axes.n_a, 0, axes.n_d(), std::uint8_t{0});
  const auto tables = grid_tables();
  parts.resize(tables.size());
  for (std::size_t t = 0; t < tables.size(); ++t) {
    std::vector<std::size_t> fs, us; // 本表的浮点 / 字节列
    std::vector<std::string> cols;
    const auto need = [&](std::string_view c) {
      if (!c.empty() && std::find(cols.begin(), cols.end(), c) == cols.end())
        cols.emplace_back(c);
    };
    for (std::size_t c = 0; c < kFCount; ++c)
      if (kGridCols[c].table == tables[t].first)
        fs.push_back(c), need(kGridCols[c].col);
    for (std::size_t c = 0; c < kUCount; ++c)
      if (kByteCols[c].table == tables[t].first)
        us.push_back(c), need(kByteCols[c].c0), need(kByteCols[c].c1);
    scan.add(parts[t], data::fundamental::spec(tables[t].first), std::move(cols), Sink{}, [&axes, &D, fs, us](const Rows &r, Sink &) {
      const auto col = [&](std::string_view c) { return c.empty() ? pq::Col{} : r.col(c); };
      const auto i32 = [](const pq::Col &c, std::int64_t i) { return c.valid() ? c.i32(i, 0) : 0; };
      std::vector<pq::Col> fc, c0, c1;
      for (const std::size_t c : fs)
        fc.push_back(col(kGridCols[c].col));
      for (const std::size_t c : us)
        c0.push_back(col(kByteCols[c].c0)), c1.push_back(col(kByteCols[c].c1));
      const std::size_t n_d = sz(axes.n_d());
      RowOf row0(axes, Align::Exact, 0), row1(axes, Align::Exact, -1);
      r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
        const int rows[2] = {row0(d), row1(d)}; // 下标 = −cutoff
        const std::size_t base = a * n_d;
        for (std::size_t k = 0; k < fs.size(); ++k)
          if (const GridCol &g = kGridCols[fs[k]]; rows[-g.cutoff] >= 0)
            D.f.g[fs[k]][base + sz(rows[-g.cutoff])] = clean_cell(g.clean, fc[k].f32(i));
        for (std::size_t k = 0; k < us.size(); ++k)
          if (const ByteCol &b = kByteCols[us[k]]; rows[-b.cutoff] >= 0)
            D.u.g[us[k]][base + sz(rows[-b.cutoff])] = b.of(i32(c0[k], i), i32(c1[k], i));
      });
    });
  }
}

void GridScan::finish(base::exec::ForkJoin &pool, Data &D) const {
  pool.rows(D.axes.n_a, [&](int a0, int a1, int) {
    for (std::size_t c = 0; c < kFCount; ++c)
      if (kGridCols[c].ffill)
        for (int a = a0; a < a1; ++a)
          row_ffill(D.f.row(c, a), D.f.n_g);
  });
}

// 实盘面板的盘前格 (build_live; ffill 之后): 各盘前表 (cutoff=0) 本地末日之后的行承接前一行 —— 前收 = 前一交易日收盘 (同行收盘口),
//   涨跌停随前收同比平移, 复权因子 / 股本 已由 ffill 照抄, ST / 停牌照抄; 无前一行 (行 0) 不补
void fill_live(base::exec::ForkJoin &pool, const data::fundamental::Catalog &cat, Data &D) {
  const auto from = [&](std::string_view t) { // 表 t 盘前格缺的首行
    return std::max(1, D.axes.lower(data::fundamental::covered(data::fundamental::spec(t), cat, true) + 1));
  };
  const int n_d = D.axes.n_d(), r_bar = from(kGridCols[f_pre_close].table), r_lim = from(kGridCols[f_lim_up].table), r_st = from(kByteCols[u_st].table);
  pool.rows(D.axes.n_a, [&](int a0, int a1, int) {
    for (int a = a0; a < a1; ++a) {
      const float *close = D.f.row(f_close, a);
      float *pre = D.f.row(f_pre_close, a), *up = D.f.row(f_lim_up, a), *dn = D.f.row(f_lim_dn, a);
      for (int r = r_bar; r < n_d; ++r)
        if (std::isfinite(close[r]))
          pre[r] = close[r];
      for (int r = r_lim; r < n_d; ++r) {
        const float k = pre[r] / pre[r - 1];
        up[r] = up[r - 1] * k, dn[r] = dn[r - 1] * k;
      }
      for (const std::size_t c : {u_st, u_susp}) {
        std::uint8_t *u = D.u.row(c, a);
        for (int r = r_st; r < n_d; ++r)
          u[r] = u[r - 1];
      }
    }
  });
}

// 事件命中 (资产, 事件); 段序归约后 = (ym, 文件内) 序
template <class Ev>
struct Hit {
  std::uint32_t a;
  Ev ev;
};
template <class Ev>
using Hits = Append<Hit<Ev>>;

// 命中 → per-A 事件链 (v 升序; 同 v 保持段序)
template <class Ev>
Chains<Ev> to_chains(const Hits<Ev> &h, int n_a) {
  Chains<Ev> c;
  c.off.assign(sz(n_a) + 1, 0);
  for (const Hit<Ev> &x : h.v)
    ++c.off[x.a + 1];
  std::partial_sum(c.off.begin(), c.off.end(), c.off.begin());
  c.ev.resize(h.v.size());
  std::vector<std::size_t> at(c.off.begin(), c.off.end() - 1);
  for (const Hit<Ev> &x : h.v)
    c.ev[at[x.a]++] = x.ev;
  for (int a = 0; a < n_a; ++a) {
    const std::span<Ev> s = c[a];
    std::stable_sort(s.begin(), s.end(), [](const Ev &x, const Ev &y) { return x.v < y.v; });
  }
  return c;
}

// 事件表一行 → fn(i, a, d, row): row = 公告日 Floor 到交易日后按 CUTOFF=-1 平移, 越界行跳过
template <class Fn>
void each_event(const Rows &r, const Axes &axes, Fn &&fn) {
  RowOf row_of(axes, Align::Floor, -1);
  r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
    if (const int row = row_of(d); row >= 0)
      fn(i, a, d, row);
  });
}

// 事件表: fold 只产命中 (Hits, 段内追加), Scan::run 之后 finish 按资产成链.
// 零锁, 且同 v 事件的先后确定 (不随线程调度漂移).
struct EventScan {
  Part<Hits<FinancialTtmEv>> ttm;
  Part<Hits<BalanceEv>> balance;
  Part<Hits<IncomeEv>> income;
  Part<Hits<CashflowEv>> cashflow;
  Part<Hits<NonrecurEv>> nonrecur;
  Part<Hits<DividendEv>> dividend;
  Part<Hits<CapitalEv>> capital;
  Part<Hits<ForecastEv>> forecast;
  Part<Hits<DisclosureEv>> disclosure;
  Part<Hits<IndustryEv>> ind_comp, ind_change;
  Part<Hits<HolderEv>> holder;
  Part<Hits<LhbEv>> lhb;
  Part<Hits<ExpressEv>> express;
  Part<Hits<AllotEv>> allot;
  void add(data::fundamental::Scan &scan, const Axes &axes);
  Events finish(base::exec::ForkJoin &pool, int n_a) &&;
};

template <class Ev, class Fold>
void add_event(data::fundamental::Scan &scan, Part<Hits<Ev>> &out, EvTable t, std::vector<std::string> cols, Fold fold) {
  scan.add(out, data::fundamental::spec(kEventTables[t]), std::move(cols), Hits<Ev>{}, fold);
}

// 三表一行 → StmtEv: 直取项照列, 分项进槽后 compose 出合成项
template <std::size_t N>
void add_stmt(data::fundamental::Scan &scan, Part<Hits<StmtEv<N>>> &out, const Axes &axes, const StmtSrc<N> &src) {
  static constexpr std::uint32_t kUnset = 0x7FDEAD00u; // 未写项的 NaN 记号 (每项须恰被写一次)
  std::vector<std::string> cols{"report_date"};
  for (const std::span<const ItemCol> t : {src.direct, src.parts})
    for (const ItemCol &c : t)
      cols.emplace_back(c.col);
  add_event(scan, out, src.t, std::move(cols), [&axes, src](const Rows &r, Hits<StmtEv<N>> &h) {
    const pq::Col rd = r.col("report_date");
    std::vector<pq::Col> dc, pc;
    for (const ItemCol &c : src.direct)
      dc.push_back(r.col(c.col));
    for (const ItemCol &c : src.parts)
      pc.push_back(r.col(c.col));
    std::vector<float> pv(pc.size());
    each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd d, int row) {
      const Ymd p = report_period(rd, i, d);
      if (!p)
        return;
      StmtEv<N> ev;
      ev.v = row;
      ev.report_date = p;
      std::fill_n(ev.x, N, std::bit_cast<float>(kUnset));
      for (std::size_t j = 0; j < dc.size(); ++j)
        ev.x[src.direct[j].k] = dc[j].f32(i);
      for (std::size_t j = 0; j < pc.size(); ++j)
        pv[j] = pc[j].f32(i);
      src.compose(pv.data(), ev.x);
      assert(std::none_of(ev.x, ev.x + N, [](float v) { return std::bit_cast<std::uint32_t>(v) == kUnset; }) && "三表取值表漏项");
      h.push({a, ev});
    });
  });
}

void EventScan::add(data::fundamental::Scan &scan, const Axes &axes) {
  // ---- ttm_shift (主记录 = 一次公告的最新报告期, 配同一公告里去年同期 (报告期 − 1 年) 的经营现金流 TTM) ----
  add_event(scan, ttm, e_ttm,
            {"report_date", "total_operating_revenue_ttm", "net_profit_to_parent_shareholders_ttm", "net_profit_ttm", "net_cffoa_ttm"},
            [&axes](const Rows &r, Hits<FinancialTtmEv> &h) {
              const pq::Col rd = r.col("report_date");
              const pq::Col rev = r.col("total_operating_revenue_ttm");
              const pq::Col np = r.col("net_profit_to_parent_shareholders_ttm");
              const pq::Col npa = r.col("net_profit_ttm");
              const pq::Col cf = r.col("net_cffoa_ttm");
              const Announces an(r, rd);
              std::unordered_map<std::int64_t, float> ly_cf;
              ly_cf.reserve(static_cast<std::size_t>(r.size()) / 32 + 1);
              r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
                const std::int64_t k = Announces::key(d, a);
                if (const Ymd p = report_period(rd, i, d); p && p == an.latest(k) - 10000)
                  ly_cf[k] = cf.f32(i);
              });
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd d, int row) {
                const std::int64_t k = Announces::key(d, a);
                const Ymd p = report_period(rd, i, d);
                if (!p || p != an.latest(k))
                  return;
                const auto it = ly_cf.find(k);
                h.push({a, {row, p, rev.f32(i), np.f32(i), npa.f32(i), cf.f32(i), it != ly_cf.end() ? it->second : kNaNF}});
              });
            });

  // ---- 三表 (全报告期入; 利润表 / 现金流量表为 YTD 链, 利润表年报行兼作会计年度表 / 预亏终止) ----
  add_stmt(scan, balance, axes, kBalance);
  add_stmt(scan, income, axes, kIncome);
  add_stmt(scan, cashflow, axes, kCashflow);

  // ---- notes_shift (主记录 = 一次公告的最新报告期 R: 非经常性损益 TTM / 单季 (_mrq); 配同一公告里 ≤ R 的最近年报的年度值 (_lf = 年初至今)) ----
  //   事件与 ttm_shift 一一对齐, 无附注数据的事件该列为 null: 丢弃, 否则顶掉同报告期的有效值
  add_event(scan, nonrecur, e_nonrecur,
            {"report_date", "nonrecurring_income_to_owner_ttm", "nonrecurring_income_to_owner_mrq", "nonrecurring_income_to_owner_lf"},
            [&axes](const Rows &r, Hits<NonrecurEv> &h) {
              const pq::Col rd = r.col("report_date");
              const pq::Col nr_ttm = r.col("nonrecurring_income_to_owner_ttm"), nr_q = r.col("nonrecurring_income_to_owner_mrq");
              const pq::Col nr_ytd = r.col("nonrecurring_income_to_owner_lf");
              const Announces an(r, rd);
              const auto ann_of = [](Ymd p) { return p % 10000 == 1231 ? p : (year_of(p) - 1) * 10000 + 1231; };
              std::unordered_map<std::int64_t, float> lyr;
              lyr.reserve(static_cast<std::size_t>(r.size()) / 32 + 1);
              r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
                const std::int64_t k = Announces::key(d, a);
                if (const Ymd p = report_period(rd, i, d); p && p == ann_of(an.latest(k)) && !nr_ytd.null(i))
                  lyr[k] = nr_ytd.f32(i);
              });
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd d, int row) {
                const std::int64_t k = Announces::key(d, a);
                const Ymd p = report_period(rd, i, d);
                if (!p || p != an.latest(k) || nr_ttm.null(i))
                  return;
                const auto it = lyr.find(k);
                h.push({a, {row, p, nr_ttm.f32(i), nr_q.null(i) ? kNaNF : nr_q.f32(i), it != lyr.end() ? it->second : kNaNF}});
              });
            });

  // ---- dividend (v ← publish_date = vd): 税前每股现金 + 每股送转 + 除权除息日 ----
  add_event(scan, dividend, e_dividend, {"report_date", "cash_before_tax", "bonus_rate", "conversed_rate", "ex_date"},
            [&axes](const Rows &r, Hits<DividendEv> &h) {
              const pq::Col rd = r.col("report_date"), cash = r.col("cash_before_tax");
              const pq::Col bonus = r.col("bonus_rate"), conv = r.col("conversed_rate"), ex = r.col("ex_date");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                const float b = first_finite(bonus.f32(i), 0.0f) + first_finite(conv.f32(i), 0.0f);
                h.push({a, {row, rd.yyyymmdd(i), cash.f32(i), b, ex.yyyymmdd(i)}});
              });
            });

  // ---- capital (v ← max(公告日, 变更日): 两者都到才可知且已生效) ----
  add_event(scan, capital, e_capital, {"change_date", "total_shares", "shares_a_total", "shares_b_total", "float_a", "rest_total"},
            [&axes](const Rows &r, Hits<CapitalEv> &h) {
              const pq::Col cd = r.col("change_date"), ts = r.col("total_shares");
              const pq::Col sa = r.col("shares_a_total"), sb = r.col("shares_b_total");
              const pq::Col fa = r.col("float_a"), rest = r.col("rest_total");
              RowOf row_of(axes, Align::Floor, -1);
              r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
                const float f = ts.f32(i) - sa.f32(i) - first_finite(sb.f32(i), 0.0f);
                if (const int row = row_of(std::max(d, cd.yyyymmdd(i))); row >= 0)
                  h.push({a, {row, std::isfinite(f) ? std::max(f, 0.0f) : kNaNF, ts.f32(i), fa.f32(i), rest.f32(i)}});
              });
            });

  // ---- forecast (Tushare; vd = ann_date, 键 = ts_code, "YYYYMMDD" string 列): 全部预告, 年报首亏 / 续亏另标 loss ----
  add_event(scan, forecast, e_forecast, {"end_date", "type", "p_change_min", "p_change_max", "net_profit_min", "net_profit_max", "last_parent_net"},
            [&axes](const Rows &r, Hits<ForecastEv> &h) {
              const pq::Col ed = r.col("end_date"), type = r.col("type");
              const pq::Col lo = r.col("p_change_min"), hi = r.col("p_change_max");
              const pq::Col np_lo = r.col("net_profit_min"), np_hi = r.col("net_profit_max");
              const pq::Col lpn = r.col("last_parent_net");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                const std::string_view t = type.str(i);
                if (t.empty())
                  return;
                const float l = lo.f32(i), u = hi.f32(i);
                const float yoy = 0.005f * (first_finite(l, u) + first_finite(u, l)); // 上下限中值, % → ratio; 缺一取另一
                const float nl = np_lo.f32(i), nu = np_hi.f32(i);
                const float np = 5e3f * (first_finite(nl, nu) + first_finite(nu, nl)); // 上下限中值, 万元 → 元; 缺一取另一
                h.push({a, {row, ed.yyyymmdd(i), dir_of(t), t == "首亏" || t == "续亏", yoy, np, lpn.f32(i)}});
              });
            });

  // ---- express (Tushare; vd = ann_date, 键 = ts_code): 归母净利同比 = (本期 − 快报所列去年同期) / |去年同期|, 归母净利 [元], 摊薄 ROE [%] ----
  add_event(scan, express, e_express, {"n_income", "yoy_net_profit", "diluted_roe"},
            [&axes](const Rows &r, Hits<ExpressEv> &h) {
              const pq::Col np = r.col("n_income"), ly = r.col("yoy_net_profit"), roe = r.col("diluted_roe");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                const float n = np.f32(i), l = ly.f32(i);
                h.push({a, {row, l != 0.0f ? (n - l) / std::fabs(l) : kNaNF, n, roe.f32(i)}});
              });
            });

  // ---- disclosure (Tushare; vd = ann_date, 键 = ts_code, "YYYYMMDD" string 列): 报告期 → 预约披露日 ----
  add_event(scan, disclosure, e_disclosure, {"end_date", "pre_date"},
            [&axes](const Rows &r, Hits<DisclosureEv> &h) {
              const pq::Col ed = r.col("end_date"), pd = r.col("pre_date");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                if (const Ymd end = ed.yyyymmdd(i), pre = pd.yyyymmdd(i); end > 0 && pre > 0)
                  h.push({a, {row, end, pre}});
              });
            });

  // ---- industry component / change (sw2021 一级) ----
  add_event(scan, ind_comp, e_ind_comp, {"industry", "industry_level1_name"},
            [&axes](const Rows &r, Hits<IndustryEv> &h) {
              const pq::Col ind = r.col("industry"), l1 = r.col("industry_level1_name");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                if (ind.str(i) == data::fundamental::kSw2021)
                  h.push({a, {row, data::fundamental::sw2021_l1_name_to_id(l1.str(i))}});
              });
            });
  add_event(scan, ind_change, e_ind_change, {"industry", "industry_level", "change_flag", "industry_name"},
            [&axes](const Rows &r, Hits<IndustryEv> &h) {
              const pq::Col ind = r.col("industry"), level = r.col("industry_level");
              const pq::Col flag = r.col("change_flag"), name = r.col("industry_name");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                if (data::fundamental::sw2021_l1_enter(ind.str(i), level.i32(i, 0), flag.i32(i, -1)))
                  h.push({a, {row, data::fundamental::sw2021_l1_name_to_id(name.str(i))}});
              });
            });

  // ---- shareholder (v ← publish_date): 截止日 → 总户数 ----
  add_event(scan, holder, e_holder, {"end_date", "total_shareholder"},
            [&axes](const Rows &r, Hits<HolderEv> &h) {
              const pq::Col ed = r.col("end_date"), n = r.col("total_shareholder");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                if (const Ymd end = ed.yyyymmdd(i); end > 0 && pos(n.f32(i)) > 0.0f)
                  h.push({a, {row, end, n.f32(i)}});
              });
            });

  // ---- dragon_list (v ← date: T 盘后公布): 比率列为 %, 转 ratio ----
  add_event(scan, lhb, e_lhb, {"net_buy_ratio", "deal_amount_ratio"},
            [&axes](const Rows &r, Hits<LhbEv> &h) {
              const pq::Col net = r.col("net_buy_ratio"), deal = r.col("deal_amount_ratio");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                h.push({a, {row, 0.01f * net.f32(i), 0.01f * deal.f32(i)}});
              });
            });

  // ---- allotment (v ← publish_date): 每股配股比例 + 除权日 ----
  add_event(scan, allot, e_allot, {"allotment_rate", "exright_date"},
            [&axes](const Rows &r, Hits<AllotEv> &h) {
              const pq::Col rate = r.col("allotment_rate"), ex = r.col("exright_date");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                h.push({a, {row, rate.f32(i), ex.yyyymmdd(i)}});
              });
            });
}

// 各表互不相干: 一表一任务并行成链
Events EventScan::finish(base::exec::ForkJoin &pool, int n_a) && {
  Events e;
  Hits<IndustryEv> ind = std::move(ind_comp).take();
  ind.merge(std::move(ind_change).take());
  const std::function<void()> jobs[] = {
      [&] { e.ttm = to_chains(std::move(ttm).take(), n_a); },
      [&] { e.balance = to_chains(std::move(balance).take(), n_a); },
      [&] { e.income = to_chains(std::move(income).take(), n_a); },
      [&] { e.cashflow = to_chains(std::move(cashflow).take(), n_a); },
      [&] { e.nonrecur = to_chains(std::move(nonrecur).take(), n_a); },
      [&] { e.dividend = to_chains(std::move(dividend).take(), n_a); },
      [&] { e.capital = to_chains(std::move(capital).take(), n_a); },
      [&] { e.forecast = to_chains(std::move(forecast).take(), n_a); },
      [&] { e.disclosure = to_chains(std::move(disclosure).take(), n_a); },
      [&] { e.industry = to_chains(ind, n_a); },
      [&] { e.holder = to_chains(std::move(holder).take(), n_a); },
      [&] { e.lhb = to_chains(std::move(lhb).take(), n_a); },
      [&] { e.express = to_chains(std::move(express).take(), n_a); },
      [&] { e.allot = to_chains(std::move(allot).take(), n_a); },
  };
  pool.tasks(static_cast<int>(std::size(jobs)), [&](int i, int) { jobs[i](); });
  return e;
}

// ============================================================================
// 状态机件
// ============================================================================
// 事件链游标: to(d, fn) 依次交出 v ≤ d 的新事件; 返回有无新事件
template <class Ev>
struct Feed {
  std::span<const Ev> ev;
  std::size_t p = 0;
  template <class Fn>
  bool to(int d, Fn &&fn) {
    const std::size_t p0 = p;
    for (; p < ev.size() && ev[p].v <= d; ++p)
      fn(ev[p]);
    return p != p0;
  }
};

// 区间并集 ∪ [on, off) 的流式判定 (区间按 on 升序): in(d) ⇔ d < max{off : on ≤ d}
struct Until {
  std::vector<std::pair<int, int>> iv;
  std::size_t p = 0;
  int until = 0;
  void to(int d) {
    for (; p < iv.size() && iv[p].first <= d; ++p)
      until = std::max(until, iv[p].second);
  }
  bool in(int d) const { return d < until; }
};

// 报告期季序 1..4; 非标准季末 → 0
inline int quarter_of(std::int32_t rd) {
  switch (rd % 10000) {
  case 331:
    return 1;
  case 630:
    return 2;
  case 930:
    return 3;
  case 1231:
    return 4;
  default:
    return 0;
  }
}
// 季序号 (年 × 4 + 季 − 1; 相邻季末差 1) ↔ 报告期
inline int quarter_seq(std::int32_t rd) { return year_of(rd) * 4 + quarter_of(rd) - 1; }
inline std::int32_t quarter_end(int s) {
  constexpr std::int32_t kMd[4] = {331, 630, 930, 1231};
  return s / 4 * 10000 + kMd[s % 4];
}
// 上一个季末; 非标准季末 → 0
inline std::int32_t prev_quarter_end(std::int32_t rd) { return quarter_of(rd) ? quarter_end(quarter_seq(rd) - 1) : 0; }

// YTD 链 → 三口径 (差分口径为标准定义):
//   Q   = YTD(R) − YTD(上季末 R)            (Q1 即 YTD)
//   TTM = YTD(R) + YTD(上年年报) − YTD(去年同期 R)  (年报即 YTD)
//   LYR = YTD(≤ R 的最近年报)
// R = 各表各自的最新报告期; 任一所需报告期缺失 → NaN.
// 上市前的披露 (招股书 / 上市前定期报告) 同样入链 ⇒ 次新的上年年报 / 去年同期齐备.
// 每资产只记 R 起往前 kSlots 个季末的 YTD (槽 k = R 前 k 季), 各槽取最新披露:
//   后到行 (源空值行 / 更正 / 下期报告附带的上年同期重述) 逐项覆盖, NaN 不盖有效值
//   ⇒ 去年同期取本期报告里追溯重述后的值 (同一控制下合并 / 反向收购后与本期同口径; 与 ttm_shift 同).
//   各项各口径在 R 上算不出 (该项缺于 R 或所需同期) → 退回 R 的上一季末 (只退一季, 再旧即陈旧 → NaN).
//   单季同比 / SUE 只在 R 上算 (不退季): 槽 k 的单季 = 槽 k 减槽 k + 1 (Q1 即槽 k); 同比 = (Q_0 − Q_4) / |Q_4|,
//   SUE = (Q_0 − Q_4) / 近 kSue 个同比差 Q_k − Q_{k+4} (k < kSue) 的样本标准差; 任一所需单季缺失 → NaN.
template <std::size_t N>
struct YtdState {
  static constexpr int kSue = 8;
  static constexpr int kSlots = kSue + 5; // SUE 末个同比差的去年同季 = R 前 kSue + 3 季, 其单季再减上一季 (退一季后的去年同期 = R 前 5 季亦在内)
  struct Slot {
    bool has = false;
    float x[N];
  };
  Slot slot[kSlots];
  int top = -1;    // R 的季序号 (−1 = 无)
  int last_v = -1; // 上市后最近一个新报告期的首见 row (旧期的重发 / 更正不算)

  void absorb(const StmtEv<N> &e, int list_d) {
    assert(quarter_of(e.report_date) && "利润表 / 现金流量表报告期须为季末");
    const int s = quarter_seq(e.report_date);
    if (s > top) {
      if (e.v >= list_d)
        last_v = e.v;
      const int n = top < 0 ? kSlots : s - top;
      for (int k = kSlots - 1; k >= 0; --k)
        slot[k] = k >= n ? slot[k - n] : Slot{};
      top = s;
    }
    const int k = top - s;
    if (k >= kSlots)
      return;
    Slot &o = slot[k];
    if (!o.has) {
      o.has = true;
      std::copy(std::begin(e.x), std::end(e.x), o.x);
    } else
      for (std::size_t i = 0; i < N; ++i)
        if (std::isfinite(e.x[i]))
          o.x[i] = e.x[i];
  }

  const float *at(int k) const { return k < kSlots && slot[k].has ? slot[k].x : nullptr; }

  // 槽 k 的单季值 (项 i); 缺 → NaN
  float q_at(int k, std::size_t i) const {
    const float *cur = top >= 0 ? at(k) : nullptr;
    if (!cur)
      return kNaNF;
    if ((top - k) % 4 == 0)
      return cur[i];
    const float *prev = at(k + 1);
    return prev ? cur[i] - prev[i] : kNaNF;
  }
  // 项 i 的单季同比
  float q_yoy(std::size_t i) const {
    const float q0 = q_at(0, i), q4 = q_at(4, i);
    return q4 != 0.0f ? (q0 - q4) / std::fabs(q4) : kNaNF;
  }
  // 项 i 的单季 SUE
  float q_sue(std::size_t i) const {
    double d[kSue], m = 0.0;
    for (int k = 0; k < kSue; ++k) {
      d[k] = static_cast<double>(q_at(k, i)) - static_cast<double>(q_at(k + 4, i));
      m += d[k] / kSue;
    }
    double v = 0.0;
    for (const double x : d)
      v += (x - m) * (x - m) / (kSue - 1);
    return v > 0.0 ? static_cast<float>(d[0] / std::sqrt(v)) : kNaNF;
  }

  // 以槽 k 为报告期的差分所需行 (缺 → nullptr)
  struct At {
    std::int32_t R;
    int qi;
    const float *cur, *prev_q, *ly_ann, *ly_same, *lyr_row;
  };
  At base(int k) const {
    const int s = top - k, qi = s % 4 + 1;
    const float *cur = at(k), *ly_ann = at(k + qi);
    // LYR: ≤ R 的最近年报 (R 本身为年报时即 R)
    return {quarter_end(s), qi, cur, (qi == 1) ? nullptr : at(k + 1), ly_ann, at(k + 4), (qi == 4) ? cur : ly_ann};
  }

  // 三口径 → o[3i + {Q, TTM, LYR}] = sat(值 × 单位) (亿元; 项 keep 不换单位); 各项 TTM 原值与其报告期 R 另交出 (rd = 0: 无)
  void put(float *o, std::size_t keep, float (&ttm)[N], std::int32_t (&rd)[N]) const {
    float q[N], lyr[N];
    for (std::size_t i = 0; i < N; ++i)
      q[i] = ttm[i] = lyr[i] = kNaNF, rd[i] = 0;
    if (top >= 0) {
      const At a0 = base(0);
      const At a1 = slot[1].has ? base(1) : a0;
      for (std::size_t i = 0; i < N; ++i)
        for (const At *a : {&a0, &a1}) {
          if (!std::isfinite(q[i])) {
            if (a->qi == 1)
              q[i] = a->cur[i];
            else if (a->prev_q)
              q[i] = a->cur[i] - a->prev_q[i];
          }
          if (!std::isfinite(ttm[i])) {
            if (a->qi == 4)
              ttm[i] = a->cur[i];
            else if (a->ly_ann && a->ly_same)
              ttm[i] = a->cur[i] + a->ly_ann[i] - a->ly_same[i];
            rd[i] = std::isfinite(ttm[i]) ? a->R : 0;
          }
          if (!std::isfinite(lyr[i]) && a->lyr_row)
            lyr[i] = a->lyr_row[i];
        }
    }
    for (std::size_t i = 0; i < N; ++i) {
      const float u = i == keep ? 1.0f : 1e-8f;
      o[3 * i] = sat(q[i] * u);
      o[3 * i + 1] = sat(ttm[i] * u);
      o[3 * i + 2] = sat(lyr[i] * u);
    }
  }
};

// 资产负债表各报告期的最新披露 (报告期 → 事件)
using Mrq = std::map<std::int32_t, const BalanceEv *>;

// TTM 窗口 5 点平均 (anchor + 前 4 季末; 任一缺失 → NaN)
float ttm_window_mean(std::int32_t anchor, const Mrq &mrq, std::size_t k) {
  double sum = 0.0;
  for (std::int32_t rd = anchor, i = 0; i < 5; ++i, rd = prev_quarter_end(rd)) {
    const auto it = mrq.find(rd);
    if (it == mrq.end() || !std::isfinite(it->second->x[k]))
      return kNaNF;
    sum += static_cast<double>(it->second->x[k]);
  }
  return static_cast<float>(sum / 5.0);
}

} // namespace

namespace {

// 行 D (= D+1 盘前态) 要各表本地齐到的数据日: 静态档案 / CUTOFF=-1 网格 = D (盘后); CUTOFF=0 网格 = D+1 (盘前可知; live = 放宽到 D);
//   事件 = D+1 前一日历日 (Floor 到交易日, 停市日可见的事件落 D+1 之前的行). dense 见 fundamental::covered
Ymd end_of(const data::fundamental::Catalog &cat, std::span<const Ymd> cal, bool live) {
  enum class Need : std::uint8_t { Day,
                                   Eve,
                                   Next };
  struct Source {
    std::string_view table;
    bool dense;
    Need need;
  };
  std::vector<Source> src{{kMetaTable, false, Need::Day}};
  for (const auto &[t, cutoff] : grid_tables())
    src.push_back({t, true, cutoff == 0 && !live ? Need::Next : Need::Day});
  for (const std::string_view t : kEventTables)
    src.push_back({t, false, Need::Eve});
  std::vector<Ymd> cov;
  for (const Source &s : src)
    cov.push_back(data::fundamental::covered(data::fundamental::spec(s.table), cat, s.dense));
  for (std::size_t i = cal.size(); i-- > 1;) {
    const Ymd d = cal[i - 1], next = cal[i], eve = base::add_days(next, -1);
    bool ok = true;
    for (std::size_t k = 0; k < src.size(); ++k)
      ok = ok && cov[k] >= (src[k].need == Need::Day ? d : src[k].need == Need::Eve ? eve
                                                                                    : next);
    if (ok)
      return d;
  }
  return 0;
}

} // namespace

Ymd last_day(const data::fundamental::Catalog &cat, std::span<const Ymd> cal) { return end_of(cat, cal, false); }
Ymd live_day(const data::fundamental::Catalog &cat, std::span<const Ymd> cal) { return end_of(cat, cal, true); }

// ============================================================================
// State / Stream: per-A 日频状态机 (批量前扫的逐日形式; 状态只依赖 ≤ d 的事件)
// ============================================================================
constexpr int kLhbWin = 20; // 龙虎榜上榜日数窗 [交易日]

struct State {
  enum FyItem : std::size_t { fy_rev, // 营业总收入
                              fy_eps, // 基本 EPS
                              fy_np,  // 归母净利
                              kFyCount };

  const Data &D;
  const int a;
  int list_d;                                     // 上市日 D 轴 lower_bound; 无 → n_d
  bool mb;                                        // 主板
  float mc_thr;                                   // 低市值阈值 [元]
  int warmup_d;                                   // dividend_st 生效起点 = max(轴起点+3y, 上市+3y)
  float adj0;                                     // 复权比锚 = 网格切片内首个有效 adj_factor (无 → NaN)
  std::chrono::sys_days list_day{}, delist_day{}; // 仅 meta 非 0 时有效
  int cur_d = -1;

  // 事件链游标 (与 Events 同名同序)
  Feed<FinancialTtmEv> ttm;
  Feed<BalanceEv> balance;
  Feed<IncomeEv> income;
  Feed<CashflowEv> cashflow;
  Feed<NonrecurEv> nonrecur;
  Feed<DividendEv> dividend;
  Feed<CapitalEv> capital;
  Feed<ForecastEv> forecast;
  Feed<DisclosureEv> disclosure;
  Feed<IndustryEv> industry;
  Feed<HolderEv> holder;
  Feed<LhbEv> lhb;
  Feed<ExpressEv> express;
  Feed<AllotEv> allot;

  // ttm / nonrecur: latest (上市前事件丢弃); balance: 各报告期最新 (同)
  const FinancialTtmEv *last_ttm = nullptr;
  const NonrecurEv *last_nr = nullptr;
  Mrq mrq;
  // 利润表 / 现金流量表 YTD 链 (三口径 raw)
  YtdState<kIncomeCount> ytd_inc;
  YtdState<kCashflowCount> ytd_cf;
  int ann_y = 0; // 最新已披露年报的会计年度 (0 = 无)
  // 会计年度 → 年报项 FyItem (按报告期归年, 与公告先后无关; 同年后到行 (更正 / 重述 / 重发) 逐项覆盖, NaN 不盖有效值)
  std::map<int, std::array<float, kFyCount>> fy;
  // 股本结构: 最新一次变更的境外上市股 (无变更记录 → NaN); 限售 / 流通齐全的最新变更 last_cap; 最近一次解禁 = 相邻变更对 unlock_from → unlock_to (限售减 ∧ A 股流通增)
  float foreign = kNaNF;
  const CapitalEv *last_cap = nullptr, *unlock_from = nullptr, *unlock_to = nullptr;
  // 业绩预告 / 股东户数 / 龙虎榜: latest (同 ttm); 预约披露 / 股东户数: 各报告期 / 截止日最新 (同 mrq); 龙虎榜近 kLhbWin 日窗 = lhb.ev[lhb_lo, lhb.p)
  const ForecastEv *last_fc = nullptr;
  const ExpressEv *last_ex = nullptr;
  const HolderEv *last_holder = nullptr;
  const LhbEv *last_lhb = nullptr;
  std::map<std::int32_t, const DisclosureEv *> schedule;
  std::map<std::int32_t, const HolderEv *> holders;
  std::size_t lhb_lo = 0;
  // 分红 (按报告期归会计年度): 最新年报年度起近 3 个会计年度 (flt_div / dividend_st) + dy 的分子 (同口径 TTM)
  float div_year[3] = {}; // 年 k = 会计年度 ann_y − k 的税前分红总额
  float dy_div = 0.0f;    // data::fundamental::div_ttm (锚 ann_y)
  // 预亏 / 营收预警 (营收阈值 1 亿 / 3 亿各一)
  Until profit, rev1, rev3;
  // 行业 replay
  std::uint8_t ind = 0;
  // trading_st: 连续 (低价 ∨ 低市值) 日数
  int run = 0;

  State(const Data &data, int asset) : D(data), a(asset) {
    const Axes &axes = D.axes;
    const Ymd list = D.meta.list[sz(a)], delist = D.meta.delist[sz(a)];
    const int n_d = axes.n_d();
    list_d = list ? axes.lower(list) : n_d;
    mb = D.meta.main_board[sz(a)] != 0;
    mc_thr = mb ? 5e8f : 3e8f;
    warmup_d = std::max(axes.warm3y, list ? axes.year0(year_of(list) + 3) : n_d);
    if (list)
      list_day = base::to_days(list);
    if (delist)
      delist_day = base::to_days(delist);

    adj0 = kNaNF;
    for (int d = D.f.g0; d < D.f.g0 + D.f.n_g; ++d)
      if (const float x = D.f(f_adj, a, d); std::isfinite(x) && x > 0.0f) {
        adj0 = x;
        break;
      }

    ttm.ev = D.ev.ttm[a];
    balance.ev = D.ev.balance[a];
    income.ev = D.ev.income[a];
    cashflow.ev = D.ev.cashflow[a];
    nonrecur.ev = D.ev.nonrecur[a];
    dividend.ev = D.ev.dividend[a];
    capital.ev = D.ev.capital[a];
    forecast.ev = D.ev.forecast[a];
    disclosure.ev = D.ev.disclosure[a];
    industry.ev = D.ev.industry[a];
    holder.ev = D.ev.holder[a];
    lhb.ev = D.ev.lhb[a];
    express.ev = D.ev.express[a];
    allot.ev = D.ev.allot[a];

    // 年报预亏区间 [公告行, 终止) (forecast v 升序 → on 升序; 只取年报报告期的首亏 / 续亏); 终止 = min(对应报告期正式年报 PIT 首见 row, 次年 4/30)
    for (const ForecastEv &e : forecast.ev) {
      if (!e.loss || month_of(e.end_date) != 12)
        continue;
      const int end_y = year_of(e.end_date);
      int off = axes.lower((end_y + 1) * 10000 + 430);
      for (const IncomeEv &r : income.ev)
        if (r.report_date == e.end_date) {
          off = std::min(off, r.v);
          break;
        }
      // profit_st: ∧ 上年归母净利 < 0
      if (std::isfinite(e.last_parent_net) && e.last_parent_net < 0.0f)
        profit.iv.push_back({e.v, off});
      // revenue_st: 主板 ∧ 2021 新规后 (报告期年 ≥ 2021, ann_date ≥ 20210101: e.v 是 row D, e.v-1 是 visible_d); 阈值 2024 起 3 亿, 之前 1 亿
      if (mb && end_y >= 2021 && axes.dates[sz(e.v - 1)] >= 20210101)
        (end_y >= 2024 ? rev3 : rev1).iv.push_back({e.v, off});
    }
  }

  // 上市前 0 哨兵
  float close_raw(int d) const { return d < list_d ? 0.0f : D.f(f_close, a, d); }
  // 收盘市值: close / 收盘口股本同为 cutoff −1 (行 d = 前一交易日收盘时点)
  float mcap_raw(int d) const {
    if (d < list_d)
      return 0.0f;
    const float c = D.f(f_close, a, d), s = D.f(f_close_shares, a, d);
    return (std::isfinite(c) && std::isfinite(s)) ? c * s : kNaNF;
  }

  // 年报 → 会计年度表 (5 年增长 / 分红预警)
  void ann(const IncomeEv &e) {
    ann_y = std::max(ann_y, year_of(e.report_date));
    std::array<float, kFyCount> &g = fy.try_emplace(year_of(e.report_date), std::array<float, kFyCount>{kNaNF, kNaNF, kNaNF}).first->second;
    g[fy_rev] = first_finite(e.x[inc_rev], g[fy_rev]);
    g[fy_eps] = first_finite(e.x[inc_eps], g[fy_eps]);
    g[fy_np] = first_finite(e.x[inc_np_parent], g[fy_np]);
  }
  // 会计年度 ann_y − k 的年报项 i (缺 → NaN)
  float fy_at(int k, std::size_t i) const {
    const auto it = fy.find(ann_y - k);
    return it != fy.end() ? it->second[i] : kNaNF;
  }

  // 公告入列 / 年报换年 → 重算. 一笔分红归其报告期所在会计年度 (中期 / 季度 / 年末同归一年, 每笔恰计一次); 锚 = 最新已披露年报年度 ann_y (无 → 全 0)
  void dividends() {
    const std::span<const DividendEv> evs = dividend.ev.first(dividend.p);
    std::fill(std::begin(div_year), std::end(div_year), 0.0f);
    for (const DividendEv &e : evs)
      if (const int k = ann_y - year_of(e.report_date); k >= 0 && k < 3)
        div_year[k] += e.pre;
    dy_div = static_cast<float>(data::fundamental::div_ttm(ann_y, [&](const auto &f) {
      for (const DividendEv &e : evs)
        f(e.report_date, static_cast<double>(e.pre));
    }));
  }

  // 推进一日: 吸收 v ≤ d 的事件, 更新连续计数
  void step(int d) {
    ttm.to(d, [&](const FinancialTtmEv &e) {
      if (e.v >= list_d)
        last_ttm = &e;
    });
    balance.to(d, [&](const BalanceEv &e) {
      if (e.v >= list_d)
        mrq[e.report_date] = &e;
    });
    const int ann_y0 = ann_y;
    income.to(d, [&](const IncomeEv &e) {
      if (e.report_date % 10000 == 1231)
        ann(e);
      ytd_inc.absorb(e, list_d);
    });
    cashflow.to(d, [&](const CashflowEv &e) { ytd_cf.absorb(e, list_d); });
    nonrecur.to(d, [&](const NonrecurEv &e) {
      if (e.v >= list_d)
        last_nr = &e;
    });
    capital.to(d, [&](const CapitalEv &e) {
      if (std::isfinite(e.foreign))
        foreign = e.foreign;
      if (!std::isfinite(e.rest) || !std::isfinite(e.float_a))
        return;
      if (last_cap && e.rest < last_cap->rest && e.float_a > last_cap->float_a)
        unlock_from = last_cap, unlock_to = &e;
      last_cap = &e;
    });
    forecast.to(d, [&](const ForecastEv &e) { last_fc = &e; });
    express.to(d, [&](const ExpressEv &e) { last_ex = &e; });
    allot.to(d, [](const AllotEv &) {});
    disclosure.to(d, [&](const DisclosureEv &e) { schedule[e.end_date] = &e; });
    industry.to(d, [&](const IndustryEv &e) { ind = e.l1; });
    holder.to(d, [&](const HolderEv &e) {
      last_holder = &e;
      holders[e.end_date] = &e;
    });
    lhb.to(d, [&](const LhbEv &e) { last_lhb = &e; });
    while (lhb_lo < lhb.p && lhb.ev[lhb_lo].v <= d - kLhbWin)
      ++lhb_lo;
    if (dividend.to(d, [](const DividendEv &) {}) || ann_y != ann_y0)
      dividends();
    profit.to(d);
    rev1.to(d);
    rev3.to(d);
    // trading_st: 网格切片起点 = 首回测日 − 15, 切片外的 warmup 日不计 (首回测日时已满 15 日)
    if (d >= D.f.g0) {
      const float c = close_raw(d), m = mcap_raw(d);
      const bool lp = std::isfinite(c) && c > 0.0f && c < 1.0f;
      const bool lmc = std::isfinite(m) && m > 0.0f && m < mc_thr;
      run = (lp || lmc) ? run + 1 : 0;
    }
    cur_d = d;
  }

  // 上市龄 / 退市龄 (日历日; 未上市 / 未退市 = NaN)
  float age(Ymd since, std::chrono::sys_days at, int d) const {
    const float x = static_cast<float>((D.axes.days[sz(d)] - at).count());
    return since && x >= 0.0f ? x : kNaNF;
  }
  float list_age(int d) const { return age(D.meta.list[sz(a)], list_day, d); }
  float delist_age(int d) const { return age(D.meta.delist[sz(a)], delist_day, d); }
  // 活跃 = 已上市 ∧ 未退市 ∧ 非停牌 ∧ 申万一级行业已知 (北交所 / 次新照进: 剔不剔归子池板块 / 过滤维)
  bool live(int d) const { return list_age(d) >= 0.0f && !(delist_age(d) >= 0.0f) && D.u(u_susp, a, d) == 0 && ind > 0; }

  // 营收 TTM: 负营收是源脏值: ≤0 → NaN
  float rev_ttm() const {
    const float r = last_ttm ? last_ttm->total_operating_revenue_ttm : kNaNF;
    return (std::isfinite(r) && r > 0.0f) ? r : kNaNF;
  }
  // 分红预警 (主板, 上市规则): 最近一个会计年度归母净利 > 0 ∧ 近 3 个会计年度税前现金分红合计 < 3 年年均归母净利 × 30% ∧ < 5000 万
  //   (三年同 div_year 的锚 ann_y; 任一年归母净利缺 → 不判)
  bool dividend_warn() const {
    const float np0 = fy_at(0, fy_np), np_mean = (np0 + fy_at(1, fy_np) + fy_at(2, fy_np)) / 3.0f;
    const float div = div_year[0] + div_year[1] + div_year[2];
    return np0 > 0.0f && div < 0.30f * np_mean && div < 5e7f;
  }

  // 收盘市值 + 估值分母 + 质量口 raw (emit 与估值史 build_hist 共用; 金额 [元], roe / roa [%], dy [ratio]; 缺失 = NaN)
  struct Base {
    float m, np, eq, rev, cf, roe, roa, dy;
  };
  Base base(int d) const {
    const auto nz = [](float x) { return (std::isfinite(x) && x != 0.0f) ? x : kNaNF; };
    const float m = mcap_raw(d);
    Base b{m, kNaNF, kNaNF, rev_ttm(), kNaNF, kNaNF, kNaNF, kNaNF};
    if (last_ttm) {
      b.np = nz(last_ttm->net_profit_to_parent_shareholders_ttm);
      b.cf = nz(last_ttm->net_cffoa_ttm);
    }
    // -- 权益 MRQ / roe / roa (avg5 分母) --
    if (!mrq.empty()) {
      b.eq = nz(mrq.rbegin()->second->x[bs_eq]);
      if (last_ttm) {
        const float n = last_ttm->net_profit_to_parent_shareholders_ttm, e5 = ttm_window_mean(last_ttm->report_date, mrq, bs_eq);
        b.roe = (std::isfinite(n) && std::isfinite(e5) && e5 > 0.0f) ? (n / e5) * 100.0f : kNaNF;
        const float na = last_ttm->net_profit_ttm, a5 = ttm_window_mean(last_ttm->report_date, mrq, bs_ta);
        b.roa = (std::isfinite(na) && std::isfinite(a5) && a5 > 0.0f) ? (na / a5) * 100.0f : kNaNF;
      }
    }
    // -- dy: 税前分红 TTM (data::fundamental::div_ttm) / 收盘市值 --
    b.dy = (std::isfinite(m) && m > 0.0f) ? std::max(dy_div / m, 0.0f) : kNaNF;
    return b;
  }

  // 当日行 (布局 node::Fund::Out; 亿单位; fp16 饱和: 极值 / +inf 违约束标记 → NaN)
  void emit(int d, float *out) const {
    const Axes &axes = D.axes;
    const auto day = axes.days[sz(d)];

    // ---- 网格直出口 ----
    for (std::size_t c = 0; c < kFCount; ++c)
      if (const GridCol &g = kGridCols[c]; g.out < node::Fund::kCount) {
        const float x = D.f(c, a, d);
        out[g.out] = g.clean == Clean::Pos ? pos(x) * g.unit : sat(x * g.unit);
      }
    for (std::size_t c = 0; c < kUCount; ++c)
      out[kByteCols[c].out] = static_cast<float>(D.u(c, a, d));
    out[node::Fund::adj_ratio] = out[node::Fund::adj_factor] / adj0; // 锚 = 过去的固定日, PIT
    // A+B 股本 = 总股本 − 境外上市股; 无股本结构记录 (多年无变更, A 股早已全流通) → A 股流通股本
    out[node::Fund::ab_shares] = pos(std::isfinite(foreign) ? D.f(f_shares, a, d) - foreign : D.f(f_float, a, d)) * 1e-8f;

    // ---- 资产态口 / 四项预警 / 过滤表 (1 = 滤掉) ----
    const Base b = base(d);
    const float lage = list_age(d);
    const bool profit_st = profit.in(d);
    const bool revenue_st = mb && std::isfinite(b.rev) && ((rev1.in(d) && b.rev < 1e8f) || (rev3.in(d) && b.rev < 3e8f));
    const bool dividend_st = mb && d >= warmup_d && dividend_warn();
    const bool trading_st = run >= 15;
    out[node::Fund::list_age] = lage;
    out[node::Fund::delist_age] = delist_age(d);
    out[node::Fund::board] = static_cast<float>(D.meta.board[sz(a)]);
    out[node::Fund::st_profit] = bit(profit_st);
    out[node::Fund::st_revenue] = bit(revenue_st);
    out[node::Fund::st_dividend] = bit(dividend_st);
    out[node::Fund::st_trading] = bit(trading_st);
    out[node::Fund::flt_new] = bit(lage < kNewListDays);
    out[node::Fund::flt_noind] = bit(ind == 0);
    out[node::Fund::flt_warn] = bit(profit_st || revenue_st || dividend_st || trading_st);
    // 分红不稳: 数据轴满 3 年起才判 (之前分红史不全, 不剔)
    const float lo = std::min({div_year[0], div_year[1], div_year[2]}), hi = std::max({div_year[0], div_year[1], div_year[2]});
    out[node::Fund::flt_div] = bit(d >= axes.warm3y && !(lo > 0.0f && lo >= hi * kDivStable));

    // ---- 估值分母 / 日频因子 raw ----
    float cf_chg = kNaNF, cf_yoy = kNaNF;
    if (last_ttm) {
      const float c0 = last_ttm->net_cffoa_ttm, c4 = last_ttm->net_cffoa_ttm_ly;
      cf_chg = (std::isfinite(b.m) && b.m > 0.0f && std::isfinite(c0) && std::isfinite(c4)) ? std::tanh((c0 - c4) / b.m) : kNaNF;
      cf_yoy = (std::isfinite(c0) && std::isfinite(c4) && c4 != 0.0f) ? (c0 - c4) / std::fabs(c4) : kNaNF;
    }
    out[node::Fund::net_profit_ttm] = sat(b.np * 1e-8f);
    out[node::Fund::equity_mrq] = sat(b.eq * 1e-8f);
    out[node::Fund::revenue_ttm] = sat(b.rev * 1e-8f);
    out[node::Fund::cffoa_ttm] = sat(b.cf * 1e-8f);
    out[node::Fund::roe_ttm] = sat(b.roe);
    out[node::Fund::roa_ttm] = sat(b.roa);
    out[node::Fund::dy_ttm] = sat(b.dy);
    out[node::Fund::cf_ocf_ttm_chg] = sat(cf_chg);
    out[node::Fund::cf_ocf_ttm_yoy] = sat(cf_yoy);
    // 距事件日 [日历日] (事件 row v = 事件可见日 + 1; 无 → NaN): 财报 (利润表链 last_v) / 解禁 / 业绩预告 / 股东户数 / 龙虎榜
    const auto since = [&](int v) { return v >= 1 ? static_cast<float>((day - axes.days[sz(v - 1)]).count()) : kNaNF; };
    const auto v_of = [](const auto *e) { return e ? e->v : -1; };
    out[node::Fund::days_since_report] = since(ytd_inc.last_v);
    // 距下一份未披露定期报告的预约日: 预约表里报告期晚于利润表链最新报告期的最早一期
    const auto due = schedule.upper_bound(ytd_inc.top >= 0 ? quarter_end(ytd_inc.top) : 0);
    out[node::Fund::days_to_report] = due != schedule.end() ? static_cast<float>((base::to_days(due->second->pre_date) - day).count()) : kNaNF;

    // ---- 事件派生 (源表序) ----
    // 股本变更: 限售占比 / 最近一次解禁股数占比 (同以变更后总股本为分母)
    out[node::Fund::rest_ratio] = last_cap ? sat(last_cap->rest / last_cap->total) : kNaNF;
    out[node::Fund::unlock_ratio] = unlock_to ? sat((unlock_from->rest - unlock_to->rest) / unlock_to->total) : kNaNF;
    out[node::Fund::days_since_unlock] = since(v_of(unlock_to));
    // 业绩预告 / 业绩快报
    out[node::Fund::forecast_dir] = last_fc ? static_cast<float>(last_fc->dir) : kNaNF;
    out[node::Fund::forecast_yoy] = last_fc ? sat(last_fc->yoy) : kNaNF;
    out[node::Fund::forecast_np] = last_fc ? sat(last_fc->np * 1e-8f) : kNaNF;
    out[node::Fund::days_since_forecast] = since(v_of(last_fc));
    out[node::Fund::express_yoy] = last_ex ? sat(last_ex->yoy) : kNaNF;
    out[node::Fund::express_np] = last_ex ? sat(last_ex->np * 1e-8f) : kNaNF;
    out[node::Fund::express_roe] = last_ex ? sat(last_ex->roe) : kNaNF;
    out[node::Fund::days_since_express] = since(v_of(last_ex));
    // 股东户数: 最近一期对上一期 (环比) / 对截止日一年前处的最近一期 (同比; 一年前 = 报告期 − 10000, 同 bs_ta_yoy)
    float hn = kNaNF, hc = kNaNF, hy = kNaNF;
    if (!holders.empty()) {
      const HolderEv &h = *holders.rbegin()->second;
      hn = h.n * 1e-4f;
      if (holders.size() >= 2)
        hc = h.n / std::prev(holders.end(), 2)->second->n - 1.0f;
      if (const auto ago = holders.upper_bound(h.end_date - 10000); ago != holders.begin())
        hy = h.n / std::prev(ago)->second->n - 1.0f;
    }
    out[node::Fund::holder_n] = sat(hn);
    out[node::Fund::holder_chg] = sat(hc);
    out[node::Fund::holder_yoy] = sat(hy);
    out[node::Fund::days_since_holder] = since(v_of(last_holder));
    // 龙虎榜: 窗内上榜日数 / 最近一次上榜的席位占比
    out[node::Fund::lhb_n_20d] = static_cast<float>(lhb.p - lhb_lo);
    out[node::Fund::lhb_net_ratio] = last_lhb ? sat(last_lhb->net_ratio) : kNaNF;
    out[node::Fund::lhb_deal_ratio] = last_lhb ? sat(last_lhb->deal_ratio) : kNaNF;
    out[node::Fund::days_since_lhb] = since(v_of(last_lhb));
    // 分红送转 / 配股: 已公告事件按除权日 (日历日) 对本行日 — 未到 (≥ 当日) 的最早一个 / 已到 (≤ 当日) 的最近一个 → 距除权除息; 已到的最近一次送转 / 配股 → 比例 + 距今
    const Ymd today = axes.dates[sz(d)];
    Ymd ex_next = 0, ex_last = 0, bonus_ex = 0, allot_ex = 0;
    float bonus_r = kNaNF, allot_r = kNaNF;
    for (const DividendEv &e : dividend.ev.first(dividend.p)) {
      if (!e.ex)
        continue;
      if (e.ex >= today && (!ex_next || e.ex < ex_next))
        ex_next = e.ex;
      if (e.ex <= today)
        ex_last = std::max(ex_last, e.ex);
      if (e.ex <= today && e.bonus > 0.0f && e.ex >= bonus_ex)
        bonus_ex = e.ex, bonus_r = e.bonus;
    }
    for (const AllotEv &e : allot.ev.first(allot.p))
      if (e.ex && e.ex <= today && e.ex >= allot_ex)
        allot_ex = e.ex, allot_r = e.ratio;
    const auto days_from = [&](Ymd x) { return static_cast<float>((day - base::to_days(x)).count()); };
    out[node::Fund::days_to_exdiv] = ex_next ? static_cast<float>((base::to_days(ex_next) - day).count()) : kNaNF;
    out[node::Fund::days_since_exdiv] = ex_last ? days_from(ex_last) : kNaNF;
    out[node::Fund::bonus_ratio] = bonus_ex ? sat(bonus_r) : kNaNF;
    out[node::Fund::days_since_bonus] = bonus_ex ? days_from(bonus_ex) : kNaNF;
    out[node::Fund::allot_ratio] = allot_ex ? sat(allot_r) : kNaNF;
    out[node::Fund::days_since_allot] = allot_ex ? days_from(allot_ex) : kNaNF;

    // ---- 资产负债表 MRQ (亿元) + 总资产同比 (最近报告期 R 对 R − 1 年, 两端 > 0) + EV 的市值外部分 ----
    const BalanceEv *bs = mrq.empty() ? nullptr : mrq.rbegin()->second;
    for (std::size_t k = 0; k < kBalanceCount; ++k)
      out[node::Fund::bs_ta + k] = bs ? sat(bs->x[k] * 1e-8f) : kNaNF;
    out[node::Fund::net_debt] = bs ? sat(sum_nan0({bs->x[bs_ibd], bs->x[bs_minority], -bs->x[bs_cash]}) * 1e-8f) : kNaNF;
    float ta_y = kNaNF;
    if (bs)
      if (const auto ago = mrq.find(mrq.rbegin()->first - 10000); ago != mrq.end() && bs->x[bs_ta] > 0.0f && ago->second->x[bs_ta] > 0.0f)
        ta_y = bs->x[bs_ta] / ago->second->x[bs_ta] - 1.0f;
    out[node::Fund::bs_ta_yoy] = sat(ta_y);

    // ---- 利润表 / 现金流量表 三口径 (亿元; eps 元) ----
    float ttm_i[kIncomeCount], ttm_c[kCashflowCount];
    std::int32_t rd_i[kIncomeCount], rd_c[kCashflowCount];
    ytd_inc.put(out + node::Fund::pl_rev_q, inc_eps, ttm_i, rd_i);
    ytd_cf.put(out + node::Fund::cf_ocf_q, kCashflowCount, ttm_c, rd_c);
    // 扣非归母 = 归母 (差分口径) − 非经常性损益 (notes 表 latest); 报告期不一致 → NaN:
    //   TTM 对归母 TTM 实际所取的报告期; 单季 / 上年 只在利润表链最新报告期 R 上 (不退季; 上年 = ≤ R 的最近年报, 同 LYR)
    const bool same = last_nr && rd_i[inc_np_parent] != 0 && last_nr->report_date == rd_i[inc_np_parent];
    out[node::Fund::pl_npd_ttm] = sat((same ? ttm_i[inc_np_parent] - last_nr->nonrecurring_ttm : kNaNF) * 1e-8f);
    float npd_q = kNaNF, npd_lyr = kNaNF;
    if (last_nr && ytd_inc.top >= 0 && last_nr->report_date == quarter_end(ytd_inc.top)) {
      npd_q = ytd_inc.q_at(0, inc_np_parent) - last_nr->nonrecurring_q;
      if (const float *lyr = ytd_inc.base(0).lyr_row)
        npd_lyr = lyr[inc_np_parent] - last_nr->nonrecurring_lyr;
    }
    out[node::Fund::pl_npd_q] = sat(npd_q * 1e-8f);
    out[node::Fund::pl_npd_lyr] = sat(npd_lyr * 1e-8f);
    // 单季同比 / SUE (kQInc / kQCf 序, 每项一对)
    for (std::size_t k = 0; k < std::size(kQInc); ++k) {
      out[node::Fund::pl_rev_q_yoy + 2 * k] = sat(ytd_inc.q_yoy(kQInc[k]));
      out[node::Fund::pl_rev_q_yoy + 2 * k + 1] = sat(ytd_inc.q_sue(kQInc[k]));
    }
    for (std::size_t k = 0; k < std::size(kQCf); ++k) {
      out[node::Fund::cf_ocf_q_yoy + 2 * k] = sat(ytd_cf.q_yoy(kQCf[k]));
      out[node::Fund::cf_ocf_q_yoy + 2 * k + 1] = sat(ytd_cf.q_sue(kQCf[k]));
    }
    // 5 年增长: 会计年度 ann_y − 4 .. ann_y 的年报值对 t = 0..4 的 OLS 斜率 / 年报值绝对值均值 (≥ 4 年有值)
    for (const std::size_t k : {fy_rev, fy_eps}) {
      double n = 0.0, st = 0.0, sv = 0.0, stt = 0.0, stv = 0.0, sa = 0.0;
      for (int t = 0; t < 5; ++t)
        if (const double v = fy_at(4 - t, k); std::isfinite(v))
          n += 1.0, st += t, sv += v, stt += t * t, stv += t * v, sa += std::fabs(v);
      const double var = n >= 4.0 ? stt - st * st / n : 0.0, ma = n >= 4.0 ? sa / n : 0.0;
      out[node::Fund::pl_rev_g5y + k] = var > 0.0 && ma > 0.0 ? sat(static_cast<float>((stv - st * sv / n) / var / ma)) : kNaNF;
    }

    // ---- 派生网格: 行情派生 + 股本同比 (全市场预计算) / 估值史 (逐资产全史预计算) ----
    for (std::size_t c = 0; c <= mk_ind_ret_250d; ++c)
      out[node::Fund::ret_12_1 + c] = sat(D.market(c, a, d));
    out[node::Fund::shares_yoy] = sat(D.market(mk_shares_yoy, a, d));
    for (std::size_t c = 0; c < 2 * kHvCount; ++c)
      out[node::Fund::pe_pct5y + c] = static_cast<float>(D.hist(c, a, d));
  }
};

namespace {

// N 路并排的和
template <std::size_t N>
struct Sums {
  double v[N] = {};
  double operator[](std::size_t k) const { return v[k]; }
  double &operator[](std::size_t k) { return v[k]; }
  Sums &operator+=(const Sums &o) {
    for (std::size_t k = 0; k < N; ++k)
      v[k] += o.v[k];
    return *this;
  }
  Sums operator-(const Sums &o) const {
    Sums r;
    for (std::size_t k = 0; k < N; ++k)
      r.v[k] = v[k] - o.v[k];
    return r;
  }
};

// 前缀和: s[i] = Σ_{j<i} x_j; win(i0, i1) = Σ_{i0 ≤ j < i1} (T = 并排和 Sums<N> / 成对矩 math::PairSums)
template <class T>
struct Prefix {
  std::vector<T> s;
  explicit Prefix(int n) : s(sz(n) + 1) {}
  void add(int i, const T &x) { (s[sz(i) + 1] = s[sz(i)]) += x; }
  void add(int i) { s[sz(i) + 1] = s[sz(i)]; }
  T win(int i0, int i1) const { return s[sz(i1)] - s[sz(i0)]; }
};

// 成对样本 (x, y) 一个 (缺对 → 空)
inline math::PairSums pair_of(bool ok, double x, double y) {
  math::PairSums p;
  if (ok)
    p.add(x, y);
  return p;
}

// ============================================================================
// 行情派生 build_market: 全史网格 (切片前, g0 = 0) + 全史资产态 → Market (只留 [g0, n_d)); 数据日 T 的值落行 T+1.
//   截面一律取活跃 (build_hist 的资产态, 与节点侧 Fund live 口 / all 库 cs_valid 同一份): 数据日 T 的成员 = T 日盘前活跃 (当日池),
//   键的截面 (resvol) = T+1 日盘前活跃 (选股表在 T 收盘按次日态取切片)
//   后复权价 P_T = close_T · adj_T (停牌携带), 成交 = volume_T > 0, 日收益 r_T = P_T / P_{T−1} − 1 (T 有成交)
//   市场收益 m_T = 活跃当日有成交者 r 的等权均值 (= 活跃等权指数日收益), 市场累计 I_T = Π (1 + m) (无 m 的日计 0);
//   行业同式: 成员再按 T 日盘前申万一级分槽, 各槽等权日收益累计成行业指数 I^g (与市场同一遍截面累加, 槽 0 = 市场)
//   扩张窗: 各口标称窗 W 取 min(W, 本资产可得史) (首个有价日起; 数据起点 / 新股同一条规则, 数据起点上全市场同窗长),
//           同口的短窗 / 跳过段 / 最少样本按 窗 / W 同比例缩 ⇒ 史满 W 后即标称口径, 之前也一直有值
//   ret_12_1  P_{T−20} / P_{T−250} − 1
//   ret_k     P_T / P_{T−k} − 1, k ∈ kRetLooks (与 ind_ret_k 同窗; 扩张: k 取 min(k, 可得史))
//   turn      换手 20 日均 / 250 日均 (换手 = volume / A 股流通股本, 首个成交日起停牌计 0)
//   ivol      近 250 日 (r, m) 成对 OLS 残差标准差 (≥ 120 对)
//   beta      近 156 周周收益对市场周收益 OLS 斜率 (≥ 52 周): 周收益 = 5 日滚动收益 P_T / P_{T−5} − 1 逐日采样
//             (对 I 同取), 窗 156 × 5 日, 不依赖自然周界; 扩张期周长取 min(5, 可得史)
//   trend     均线信号 A_L(T) = MA_L(P)_T / P_T (L ∈ kTrendLags). 每日截面回归 (T−h 日活跃, T−h 与 T 皆有成交, ≥ 200 只)
//             P_T / P_{T−h} − 1 ~ 1 + A(T−h) 得系数 b_T (h = 20, 数据起点后先按 h ≤ 已过日数 / 2 扩张; 去均值 + 相对岭:
//             史不满时长短均线重合, 协方差奇异); trend = Σ_L b̄_L · A_L(T), b̄ = 近 250 日有效 b_T 均值 (≥ 120 日)
//   resvol    残差波动 (Barra RESVOL 结构, 权重数据驱动). 三项: dastd = 近 250 日日收益标准差 (与 ivol 同窗同对),
//             cmra = 近 12 月 (21 日 / 月) 月末价 (含当前) 对数极差, hsigma = ivol. 键截面上 (≥ 200 只):
//             各项 z (等权均值 / 标准差, 截 ±3) → 合成 c = Σ w z, w = 近 250 日三项相关阵均值的第一主成分 (Σ w = 1)
//             → c 对 1 + beta + log 市值 截面 OLS 取残差 e → resvol = e / σ_e
//   ind_ret_k 所属行业 (行 T + 1 的当日适用行业) 的 I^g_T / I^g_{T−k} − 1, k ∈ kRetLooks
//   shares_yoy 行 d 总股本 / 日历日 −365 的 D 轴 floor 处 (含) 之前最近一个有效总股本 − 1 (行 = 总股本口的行, 逐资产, 无截面)
//   遍: A 固定资产块并行累加截面和 (块序归约, 与线程数无关) → B 串行解市场 / 行业收益与回归系数 → C per-A 并行前缀和出各列
//       → D resvol 三次截面归约 (矩 → 相关阵 → 正交回归) + per-A 写出
// ============================================================================
constexpr int kRet12Skip = 20, kRet12Look = 250;      // ret_12_1
constexpr int kRetLooks[] = {1, 5, 20, 60, 120, 250}; // ret_{1,5,20,60,120,250}d / ind_ret_{1,5,20,60,120,250}d 同窗
static_assert(std::size(kRetLooks) == mk_ret_250d - mk_ret_1d + 1 && std::size(kRetLooks) == mk_ind_ret_250d - mk_ind_ret_1d + 1,
              "个股 / 行业收益回看窗须与 MarketItem 一一对应");
constexpr int kTurnShort = 20, kTurnLong = 250;
constexpr int kIvolWin = 250, kIvolMin = 120, kIvolFloor = 3;                           // 窗 / 最少对数 / 扩张期下限 (残差标准差须 ≥ 3 对)
constexpr int kWeek = 5, kBetaWin = 156 * kWeek, kBetaMin = 52 * kWeek, kBetaFloor = 2; // β: 周长 / 窗 / 最少对数 / 扩张期下限
constexpr int kTrendLags[] = {3, 5, 10, 20, 50, 100, 200, 300, 400};
constexpr int kTrendK = static_cast<int>(std::size(kTrendLags));
constexpr int kTrendZZ = kTrendK * (kTrendK + 1) / 2;           // Σ A Aᵀ 上三角
constexpr int kTrendAcc = 1 + kTrendK + kTrendZZ + 1 + kTrendK; // 每日截面累加: n | Σ A | Σ A Aᵀ | Σ y | Σ A y
constexpr int kTrendH = 20;
constexpr int kTrendMean = 250, kTrendMeanMin = 120;
constexpr double kTrendRidge = 1e-4; // 相对岭: 协方差对角 × (1 + λ)
constexpr int kMonth = 21, kCmraMonths = 12;
constexpr int kResK = 5;                                                   // resvol 暂存项: dastd | cmra | hsigma (= ivol) | beta | log 市值 (非样本格全 NaN)
constexpr int kResMean = 250;                                              // 相关阵平滑窗
constexpr double kResClip = 3.0;                                           // z 截尾
constexpr int kCsMinN = 200;                                               // 截面最少只数 (trend / resvol)
constexpr int kMarketBlocks = 16;                                          // 截面累加的固定资产块数
constexpr int kInds = static_cast<int>(data::fundamental::kSw2021L1Count); // 日收益截面的槽: 0 = 全市场 (活跃成员行业皆已知, 行业 0 空出给市场), 1.. = 申万一级

// 扩张窗内按比例缩的量 k · w / W: 下取整 (跳过段) / 上取整 (短窗 / 最少样本)
constexpr int scale_dn(int k, int w, int W) { return k * w / W; }
constexpr int scale_up(int k, int w, int W) { return (k * w + W - 1) / W; }

// per-A 数据日序列 + 价格前缀和 (线程私有, 逐资产复用)
struct Quote {
  std::vector<double> P; // 后复权价 (无价 NaN)
  std::vector<float> V;  // 成交量 (无行 NaN)
  Prefix<Sums<2>> cs;    // Σ 有价 P | 有价日数
  int first = -1;        // 首个有价日 (−1 = 无)
  explicit Quote(int n_d) : P(sz(n_d)), V(sz(n_d)), cs(n_d) {}

  void load(const Data &D, int a) {
    const int n_d = D.f.n_g;
    const float *close = D.f.row(f_close, a), *adj = D.f.row(f_adj, a), *volume = D.f.row(f_volume, a);
    first = -1;
    for (int T = 0; T < n_d; ++T) {
      const float c = T + 1 < n_d ? close[T + 1] : kNaNF;
      const double v = static_cast<double>(c) * static_cast<double>(adj[T]);
      const bool ok = std::isfinite(v);
      if (ok && first < 0)
        first = T;
      P[sz(T)] = ok ? v : kNaND;
      V[sz(T)] = volume[T];
      cs.add(T, {ok ? v : 0.0, ok ? 1.0 : 0.0});
    }
  }
  bool traded(int T) const { return V[sz(T)] > 0.0f; }
  double price(int T) const { return P[sz(T)]; }
  // T 日可得的日收益数 (首个有价日起; 无价 → −1)
  int hist(int T) const { return first >= 0 && T >= first ? T - first : -1; }
  // A_L(T) = MA_L(P)_T / P_T, L 扩张到 min(L, 可得史); 窗内有缺价 / T 无价 → NaN
  double sig(int T, int L) const {
    const int h = hist(T);
    if (h < 0)
      return kNaND;
    L = std::min(L, h + 1);
    const auto w = cs.win(T + 1 - L, T + 1);
    if (w[1] != L)
      return kNaND;
    return w[0] / L / price(T);
  }
};

// 趋势截面回归 (去均值, 截距不出): 由累加 c (布局 kTrendAcc) 解 (C + λ diag C) b = c_Ay, C = 信号协方差; n 不足 / 非正定 → false
bool solve_trend(const double *c, double (&b)[kTrendK]) {
  const double n = c[0];
  if (n < kCsMinN)
    return false;
  const double *sa = c + 1, *saa = sa + kTrendK, sy = saa[kTrendZZ], *say = saa + kTrendZZ + 1;
  double C[kTrendK * kTrendK];
  for (int i = 0; i < kTrendK; ++i) {
    for (int j = i; j < kTrendK; ++j)
      C[j * kTrendK + i] = saa[lsq::tri_index(i, j, kTrendK)] - sa[i] * sa[j] / n;
    C[i * kTrendK + i] *= 1.0 + kTrendRidge;
    b[i] = say[i] - sa[i] * sy / n;
  }
  if (!lsq::chol(C, kTrendK, 1e-12))
    return false;
  lsq::chol_solve(C, kTrendK, b);
  return true;
}

// 截面归约: 资产按下标模 kMarketBlocks 交错分成固定块并行 (老股全史 / 新股短史混匀, 块块重轻相当),
// put(a, tid, at) 经 at(i) 往第 i 行 [W] 累加 (i ∈ [0, n)), 块序求和 → [n × W] (与线程数无关)
template <class F>
std::vector<double> cross_sum(base::exec::ForkJoin &pool, int n_a, int n, int W, F put) {
  const std::size_t span = sz(n) * sz(W);
  std::vector<double> acc(sz(kMarketBlocks) * span, 0.0);
  pool.tasks(kMarketBlocks, [&](int blk, int tid) {
    double *base = acc.data() + sz(blk) * span;
    const auto at = [base, W](int i) { return base + sz(i) * sz(W); };
    for (int a = blk; a < n_a; a += kMarketBlocks)
      put(a, tid, at);
  });
  std::vector<double> s(span, 0.0);
  for (int blk = 0; blk < kMarketBlocks; ++blk)
    for (std::size_t j = 0; j < span; ++j)
      s[j] += acc[sz(blk) * span + j];
  return s;
}

// 正相关阵 (3×3) 第一主成分: 幂迭代 (起点全 1, 收敛到全正特征向量), 归一到 Σ w = 1
void pc1(const double (&c)[3][3], double (&w)[3]) {
  double v[3] = {1.0, 1.0, 1.0};
  for (int it = 0; it < 64; ++it) {
    double u[3], n = 0.0;
    for (int i = 0; i < 3; ++i) {
      u[i] = c[i][0] * v[0] + c[i][1] * v[1] + c[i][2] * v[2];
      n += u[i] * u[i];
    }
    n = std::sqrt(n);
    for (int i = 0; i < 3; ++i)
      v[i] = u[i] / n;
  }
  const double s = v[0] + v[1] + v[2];
  for (int i = 0; i < 3; ++i)
    w[i] = v[i] / s;
}

void build_market(base::exec::ForkJoin &pool, Data &D, int g0) {
  const Axes &axes = D.axes;
  const int n_a = axes.n_a, n_d = axes.n_d();
  assert(D.f.g0 == 0 && D.f.n_g == n_d && "build_market 须在切片前");
  const auto member = [&](int a, int d) { return D.u(u_live, a, d) != 0; };

  // 数据起点 t0 = 最早有价的活跃日 (趋势回归的扩张基准)
  int t0 = n_d;
  for (int a = 0; a < n_a; ++a) {
    const float *close = D.f.row(f_close, a), *adj = D.f.row(f_adj, a);
    for (int T = 0; T < std::min(t0, n_d - 1); ++T)
      if (member(a, T) && std::isfinite(static_cast<double>(close[T + 1]) * static_cast<double>(adj[T]))) {
        t0 = T;
        break;
      }
  }
  const auto horizon = [t0](int T) { return std::max(1, std::min(kTrendH, (T - t0) / 2)); };

  // ---- A: 固定资产块累加 市场收益和 | 成员数 [T], 趋势截面 [T − t_lo] ----
  const int t_lo = std::max(t0 + 1, g0 - kTrendMean); // b̄ 最早窗的起点
  const int n_t = std::max(0, n_d - t_lo);
  std::vector<double> ms, ts;
  {
    std::vector<Quote> qs(sz(pool.threads()), Quote(n_d));
    ms = cross_sum(pool, n_a, n_d, 2 * kInds, [&](int a, int tid, auto at) {
      Quote &q = qs[sz(tid)];
      q.load(D, a);
      const std::uint8_t *ind = D.u.row(u_ind, a);
      for (int T = 1; T < n_d; ++T) {
        if (!(member(a, T) && q.traded(T)))
          continue;
        const double r = q.price(T) / q.price(T - 1) - 1.0;
        if (!std::isfinite(r))
          continue;
        assert(ind[T] > 0 && "活跃成员的行业已知 (State::live)");
        double *c = at(T);
        c[0] += r;
        c[1] += 1.0;
        c[2 * ind[T]] += r;
        c[2 * ind[T] + 1] += 1.0;
      }
    });
    ts = cross_sum(pool, n_a, n_t, kTrendAcc, [&](int a, int tid, auto at) {
      Quote &q = qs[sz(tid)];
      q.load(D, a);
      for (int T = t_lo; T < n_d; ++T) {
        const int s = T - horizon(T);
        if (!(member(a, s) && q.traded(T) && q.traded(s)))
          continue;
        double z[kTrendK];
        bool ok = true;
        for (int k = 0; k < kTrendK && ok; ++k)
          ok = std::isfinite(z[k] = q.sig(s, kTrendLags[k]));
        const double y = q.price(T) / q.price(s) - 1.0;
        if (!(ok && std::isfinite(y)))
          continue;
        double *c = at(T - t_lo);
        double *sa = c + 1, *saa = sa + kTrendK, *say = saa + kTrendZZ + 1;
        c[0] += 1.0;
        for (int i = 0, o = 0; i < kTrendK; ++i) {
          sa[i] += z[i];
          say[i] += z[i] * y;
          for (int j = i; j < kTrendK; ++j, ++o)
            saa[o] += z[i] * z[j];
        }
        saa[kTrendZZ] += y;
      }
    });
  }

  // ---- B: 市场 / 行业日收益 → 累计指数 (槽 g: [g · n_d + T]; 槽 0 = 市场), 趋势系数前缀和 ----
  std::vector<double> m(sz(n_d), kNaND);
  std::vector<double> I(sz(kInds) * sz(n_d), 1.0);
  for (int g = 0; g < kInds; ++g) {
    double *ig = I.data() + sz(g) * sz(n_d);
    for (int T = 1; T < n_d; ++T) {
      const double *s = ms.data() + sz(T) * sz(2 * kInds) + sz(2 * g);
      const double r = s[1] > 0.0 ? s[0] / s[1] : kNaND;
      if (g == 0)
        m[sz(T)] = r;
      ig[T] = ig[T - 1] * (1.0 + (std::isfinite(r) ? r : 0.0));
    }
  }
  Prefix<Sums<kTrendK + 1>> bs(n_t); // 有效 b_T 之和 | 个数
  for (int i = 0; i < n_t; ++i) {
    double b[kTrendK];
    Sums<kTrendK + 1> x{};
    if (solve_trend(ts.data() + sz(i) * kTrendAcc, b)) {
      std::copy(std::begin(b), std::end(b), x.v);
      x[kTrendK] = 1.0;
    }
    bs.add(i, x);
  }
  std::vector<double>().swap(ts);

  // ---- C: per-A 前缀和出各列 (数据日 T ∈ [T_lo = g0 − 1, n_d − 1) → 行 T + 1); resvol 暂存项从 T_c 起 (相关阵平滑窗); 股本同比逐行 ----
  Grid<float, kMarketCount> &mk = D.market;
  mk.alloc(n_a, g0, n_d - g0, kNaNF);
  std::vector<int> ago(sz(n_d - g0)); // 行 d 的日历日 −365 不晚于的末个 D 轴下标
  for (int d = g0; d < n_d; ++d)
    ago[sz(d - g0)] = axes.upper(base::add_days(axes.dates[sz(d)], -365)) - 1;
  const int T_lo = std::max(0, g0 - 1), T_c = std::max(0, T_lo - kResMean), n_c = n_d - 1 - T_c;
  std::vector<float> res(sz(n_a) * sz(n_c) * sz(kResK), kNaNF);
  const auto res_at = [&](int a, int T) { return res.data() + (sz(a) * sz(n_c) + sz(T - T_c)) * sz(kResK); };
  strips(pool, n_a, [&](int a0, int a1, int) {
    Quote q(n_d);
    Prefix<Sums<2>> to(n_d);                 // 换手之和 | 有效日数
    Prefix<math::PairSums> im(n_d), wk(n_d); // 日 / 周收益对市场的成对样本
    for (int a = a0; a < a1; ++a) {
      const float *close = D.f.row(f_close, a), *sh = D.f.row(f_shares, a), *fl = D.f.row(f_float, a);
      float last = kNaNF;
      for (int d = g0, j = 0; d < n_d; ++d) {
        for (; j <= ago[sz(d - g0)]; ++j)
          if (std::isfinite(sh[j]))
            last = sh[j];
        mk.g[mk_shares_yoy][mk.at(a, d)] = (std::isfinite(sh[d]) && std::isfinite(last)) ? sh[d] / last - 1.0f : kNaNF;
      }
      q.load(D, a);
      if (q.first < 0)
        continue;
      int ft = -1; // 首个成交日
      for (int T = 0; T < n_d; ++T) {
        if (ft < 0 && q.traded(T))
          ft = T;
        const double fs = fl[T];
        const double tv = (ft >= 0 && std::isfinite(fs)) ? (q.traded(T) ? q.V[sz(T)] / fs : 0.0) : kNaND;
        const bool tv_ok = std::isfinite(tv);
        to.add(T, {tv_ok ? tv : 0.0, tv_ok ? 1.0 : 0.0});
        const double r = (T > 0 && q.traded(T)) ? q.price(T) / q.price(T - 1) - 1.0 : kNaND;
        const bool pr = std::isfinite(r) && std::isfinite(m[sz(T)]);
        im.add(T, pair_of(pr, m[sz(T)], r));
        const int k = std::min(kWeek, q.hist(T));
        const double rw = (k > 0 && q.traded(T)) ? q.price(T) / q.price(T - k) - 1.0 : kNaND;
        const bool pw = std::isfinite(rw);
        wk.add(T, pair_of(pw, pw ? I[sz(T)] / I[sz(T - k)] - 1.0 : 0.0, rw));
      }

      for (int T = T_c; T + 1 < n_d; ++T) {
        const int h = q.hist(T);
        if (h < 0)
          continue;
        float v[kMarketCount];
        std::fill(std::begin(v), std::end(v), kNaNF);
        float *r = res_at(a, T);
        // ivol (= hsigma) / dastd
        {
          const int win = std::min(kIvolWin, h);
          const math::PairSums s = im.win(T + 1 - win, T + 1);
          if (s.n >= std::max(kIvolFloor, scale_up(kIvolMin, win, kIvolWin))) {
            const double xx = s.cxx(), yy = s.cyy(), xy = s.cxy();
            r[0] = static_cast<float>(std::sqrt(std::max(0.0, yy / (s.n - 1))));
            if (xx > 0.0)
              r[2] = v[mk_ivol] = static_cast<float>(std::sqrt(std::max(0.0, (yy - xy * xy / xx) / (s.n - 2))));
          }
        }
        // beta
        {
          const int win = std::min(kBetaWin, h);
          const math::PairSums s = wk.win(T + 1 - win, T + 1);
          if (const double xx = s.cxx(); s.n >= std::max(kBetaFloor, scale_up(kBetaMin, win, kBetaWin)) && xx > 0.0)
            r[3] = v[mk_beta] = static_cast<float>(s.cxy() / xx);
        }
        // resvol 暂存: 样本 = 键截面 (T+1 日盘前活跃) ∧ 五项皆有限, 否则整格记无. 只供 resvol 的两项只给键截面算:
        //   cmra = 月末价 P_{T − k·L} (k = 0..K) 的对数极差, 月长 L 随可得史扩张; log 市值 = log(收盘 × 总股本)
        if (member(a, T + 1)) {
          const int L = std::max(1, std::min(kMonth * kCmraMonths, h) / kCmraMonths), K = std::min(kCmraMonths, h / L);
          double hi = q.price(T), lo = hi;
          for (int k = 1; k <= K; ++k) {
            hi = std::max(hi, q.price(T - k * L));
            lo = std::min(lo, q.price(T - k * L));
          }
          r[1] = static_cast<float>(std::log(hi / lo));
          r[4] = static_cast<float>(std::log(static_cast<double>(close[T + 1]) * static_cast<double>(sh[T])));
        }
        if (!std::isfinite(r[0] + r[1] + r[2] + r[3] + r[4]))
          std::fill_n(r, kResK, kNaNF);
        if (T < T_lo)
          continue;
        // ret_12_1 / ret_k
        if (const int look = std::min(kRet12Look, h); look > 0)
          v[mk_ret_12_1] = static_cast<float>(q.price(T - scale_dn(kRet12Skip, look, kRet12Look)) / q.price(T - look) - 1.0);
        for (std::size_t k = 0; k < std::size(kRetLooks); ++k)
          if (const int look = std::min(kRetLooks[k], h); look > 0)
            v[mk_ret_1d + k] = static_cast<float>(q.price(T) / q.price(T - look) - 1.0);
        // turn
        if (ft >= 0 && T >= ft) {
          const int lw = std::min(kTurnLong, T - ft + 1), sw = std::max(1, scale_up(kTurnShort, lw, kTurnLong));
          const auto l = to.win(T + 1 - lw, T + 1), s = to.win(T + 1 - sw, T + 1);
          if (l[1] == lw && s[1] == sw) {
            const double lo = l[0] / lw, sh_ = s[0] / sw;
            if (lo > 0.0)
              v[mk_turn_20_250] = static_cast<float>(sh_ / lo);
          }
        }
        // trend
        if (T >= t_lo) {
          const int bw = std::min(kTrendMean, T - t0);
          const auto w = bs.win(std::max(0, T + 1 - bw - t_lo), T - t_lo + 1);
          const double n = w[kTrendK];
          if (n >= std::max(1, scale_up(kTrendMeanMin, bw, kTrendMean))) {
            double e = 0.0;
            for (int k = 0; k < kTrendK; ++k)
              e += w[sz(k)] / n * q.sig(T, kTrendLags[k]);
            v[mk_trend] = static_cast<float>(e);
          }
        }
        // ind_ret: 行 T + 1 所属行业 (当日适用) 的等权指数在数据日 T 的 k 日收益
        if (const int g = D.u(u_ind, a, T + 1); g > 0) {
          const double *ig = I.data() + sz(g) * sz(n_d);
          for (std::size_t k = 0; k < std::size(kRetLooks); ++k)
            if (T >= kRetLooks[k])
              v[mk_ind_ret_1d + k] = static_cast<float>(ig[T] / ig[T - kRetLooks[k]] - 1.0);
        }
        for (std::size_t c = 0; c <= mk_ind_ret_250d; ++c)
          mk.g[c][mk.at(a, T + 1)] = v[c];
      }
    }
  });

  // ---- D: resvol (样本格 = res 有值格, C 里已判) ----
  // D1 三项截面矩: n | Σ x | Σ x²
  const std::vector<double> moms = cross_sum(pool, n_a, n_c, 7, [&](int a, int, auto at) {
    for (int i = 0; i < n_c; ++i) {
      const float *r = res_at(a, T_c + i);
      if (!std::isfinite(r[0]))
        continue;
      double *acc = at(i);
      acc[0] += 1.0;
      for (int k = 0; k < 3; ++k) {
        acc[1 + k] += r[k];
        acc[4 + k] += static_cast<double>(r[k]) * r[k];
      }
    }
  });
  // 截面 z (截 ±kResClip); 非样本格 / 该日样本不足 / 某项无离散 → 无
  std::vector<double> mu(sz(n_c) * 3, kNaND), sd(sz(n_c) * 3, kNaND);
  for (int i = 0; i < n_c; ++i) {
    const double *s = moms.data() + sz(i) * 7, n = s[0];
    if (n < kCsMinN)
      continue;
    for (int k = 0; k < 3; ++k) {
      const double u = s[1 + k] / n, var = s[4 + k] / n - u * u;
      if (var > 0.0) {
        mu[sz(i) * 3 + sz(k)] = u;
        sd[sz(i) * 3 + sz(k)] = std::sqrt(var);
      }
    }
  }
  const auto zs = [&](int a, int T, double (&z)[3]) {
    const std::size_t i = sz(T - T_c) * 3;
    const float *r = res_at(a, T);
    for (int k = 0; k < 3; ++k)
      z[k] = std::clamp((r[k] - mu[i + sz(k)]) / sd[i + sz(k)], -kResClip, kResClip);
    return std::isfinite(z[0] + z[1] + z[2]);
  };
  // D2 相关阵: Σ z_i z_j (上三角 00 01 02 11 12 22) → 逐日相关阵前缀和
  const std::vector<double> zz = cross_sum(pool, n_a, n_c, 6, [&](int a, int, auto at) {
    for (int t = 0; t < n_c; ++t) {
      double z[3];
      if (!zs(a, T_c + t, z))
        continue;
      double *acc = at(t);
      for (int i = 0, o = 0; i < 3; ++i)
        for (int j = i; j < 3; ++j, ++o)
          acc[o] += z[i] * z[j];
    }
  });
  Prefix<Sums<7>> rho(n_c); // 相关阵上三角之和 | 有效日数
  for (int i = 0; i < n_c; ++i) {
    const double *s = zz.data() + sz(i) * 6;
    const double d0 = std::sqrt(s[0]), d1 = std::sqrt(s[3]), d2 = std::sqrt(s[5]);
    const bool ok = d0 > 0.0 && d1 > 0.0 && d2 > 0.0; // 该日无 z (样本不足 / 无离散) ⇒ 和为 0
    rho.add(i, ok ? Sums<7>{1.0, s[1] / (d0 * d1), s[2] / (d0 * d2), 1.0, s[4] / (d1 * d2), 1.0, 1.0} : Sums<7>{});
  }
  // 合成权重 w_T = 近 kResMean 日相关阵均值的第一主成分 (T ∈ [T_lo, n_d − 1))
  const int n_o = n_d - 1 - T_lo;
  std::vector<double> weight(sz(n_o) * 3, kNaND);
  for (int T = T_lo; T + 1 < n_d; ++T) {
    const auto w = rho.win(std::max(0, T - T_c + 1 - kResMean), T - T_c + 1);
    const double n = w[6];
    if (n == 0)
      continue;
    double s[6];
    for (int k = 0; k < 6; ++k)
      s[k] = w[sz(k)] / n;
    const double c[3][3] = {{s[0], s[1], s[2]}, {s[1], s[3], s[4]}, {s[2], s[4], s[5]}};
    double pw[3];
    pc1(c, pw);
    std::copy(std::begin(pw), std::end(pw), weight.begin() + static_cast<std::ptrdiff_t>(sz(T - T_lo) * 3));
  }
  const auto comp = [&](int a, int T, double &c) {
    double z[3];
    const double *w = weight.data() + sz(T - T_lo) * 3;
    if (!zs(a, T, z))
      return false;
    c = w[0] * z[0] + w[1] * z[1] + w[2] * z[2];
    return std::isfinite(c);
  };
  // D3 正交回归 c ~ 1 + β + s: n | Σβ Σs | Σββ Σβs Σss | Σc Σβc Σsc Σcc
  const std::vector<double> reg = cross_sum(pool, n_a, n_o, 10, [&](int a, int, auto at) {
    for (int i = 0; i < n_o; ++i) {
      double c;
      if (!comp(a, T_lo + i, c))
        continue;
      const float *r = res_at(a, T_lo + i);
      const double b = r[3], s = r[4];
      const double row[10] = {1.0, b, s, b * b, b * s, s * s, c, b * c, s * c, c * c};
      double *acc = at(i);
      for (int k = 0; k < 10; ++k)
        acc[k] += row[k];
    }
  });
  struct Fit {
    double c0, b0, s0, gb, gs, se; // 均值 c̄ β̄ s̄ | 斜率 | 残差标准差
  };
  std::vector<Fit> fit(sz(n_o), Fit{kNaND, kNaND, kNaND, kNaND, kNaND, kNaND});
  for (int i = 0; i < n_o; ++i) {
    const double *s = reg.data() + sz(i) * 10, n = s[0];
    if (n < kCsMinN)
      continue;
    const double bb = s[3] - s[1] * s[1] / n, bs_ = s[4] - s[1] * s[2] / n, ss = s[5] - s[2] * s[2] / n;
    const double bc = s[7] - s[1] * s[6] / n, sc = s[8] - s[2] * s[6] / n, cc = s[9] - s[6] * s[6] / n;
    const double det = bb * ss - bs_ * bs_;
    if (!(det > 1e-12 * bb * ss))
      continue;
    const double gb = (ss * bc - bs_ * sc) / det, gs = (bb * sc - bs_ * bc) / det;
    const double ssr = cc - gb * bc - gs * sc;
    if (ssr > 0.0)
      fit[sz(i)] = {s[6] / n, s[1] / n, s[2] / n, gb, gs, std::sqrt(ssr / n)};
  }
  pool.rows(n_a, [&](int a0, int a1, int) {
    for (int a = a0; a < a1; ++a)
      for (int T = T_lo; T + 1 < n_d; ++T) {
        double c;
        const Fit &f = fit[sz(T - T_lo)];
        const float *r = res_at(a, T);
        if (std::isfinite(f.se) && comp(a, T, c))
          mk.g[mk_resvol][mk.at(a, T + 1)] = static_cast<float>((c - f.c0 - f.gb * (r[3] - f.b0) - f.gs * (r[4] - f.s0)) / f.se);
      }
  });
}

// ============================================================================
// 资产态 + 估值史 build_hist: 全史状态机 + 全史网格 (切片前, g0 = 0); 逐资产沿全 D 轴走一遍, 同一遍出两样, 无截面.
//   资产态 u_live [a · n_d + d] = d 日盘前活跃 (State::live; 全系统唯一一次判定, 状态机只推事件); 行业 u_ind 同遍 replay (行业截面的分组)
//   估值史 → Hist (只留 [g0, n_d)); 只读本资产的资产态行.
//   滚动分位 = rule/ValRoll.hpp (Market VAL 页同一个核), 窗长 5 年; 行 d 的值 = 数据日 d−1 收盘后可知 (同 dy_ttm).
//   七口 v: 估值口 = 收益率 EP / BP / SP / CP = 归母净利 TTM / 归母权益 MRQ / 营收 TTM / 经营现金流 TTM ÷ 收盘总市值, DY = dy_ttm;
//          质量口 = roe_ttm / roa_ttm. 可算点 = 活跃 ∧ v 有限 (收益率 ≤ 0 照排, 在最贵端)
//   键: 估值口 = 贵度 −v (高 = 贵, 即倍数口径的分位), 质量口 = v (高 = 好)
//   <口>_pct5y   = 窗内键 ≤ 当日的权重和 / 权重和 (%; 当日不可算 → NaN)
//   最低档线 L   = 窗内键加权首档 (kBandQs[0]) 分位处的 v (估值口 = 最便宜档, 质量口 = 最差档);
//                 估值口换成价格线 P^adj · v / L (VAL 主图最下一条 band; L ≤ 0 → 无, v ≤ 0 照算 = 价格线落到 ≤ 0), 质量口 = L 本身
//   <口>_lo_curv = (日 − 3 自然年, 日] 内最低档线对时间 t (年) 的 OLS 二次拟合 y = a + b t + c t² 的 2c (年⁻²);
//                 估值口 y 除以窗内 (有线日) 后复权价均值 (价恒正: 线穿 0 照常; 量纲 = 均价的倍数, 跨股可比), 质量口原值 (百分点);
//                 当日无线 / 窗内首点距今不满 1 年 / 点数 < kCurvMin → NaN.
//                 < 0 = 底部拐头向下 (基本面预期转弱), > 0 = 拐头向上
//   遍: per-A 条带动态抢单 (史长不一): 状态机沿全 D 轴出资产态与七口 v → 各口逐日推进滚动窗出分位与最低档线 → 前缀和出各日曲度;
//       一律全史算 (前缀和原点 = 首个有线日, 与切片无关) ⇒ 续算 ≡ 全量
// ============================================================================
constexpr int kHistYears = 5, kCurvYears = 3; // 分位 / 最低档窗, 曲度窗 (自然年)
constexpr int kCurvMin = 120;                 // 曲度最少点数
constexpr int kCurvAcc = 9;                   // 前缀和: n | Σ t | Σ t² | Σ t³ | Σ t⁴ | Σ y | Σ t y | Σ t² y | Σ P^adj (估值口)

void build_hist(base::exec::ForkJoin &pool, Data &D, int g0) {
  const Axes &axes = D.axes;
  const int n_a = axes.n_a, n_d = axes.n_d(), n_g = n_d - g0;
  assert(D.f.g0 == 0 && D.f.n_g == n_d && "build_hist 须在切片前");
  const rule::valroll::Axis ax(axes.dates, kHistYears); // 各资产各口共用: 日历天 / 5 年窗
  const auto ready = [&](int u, int d) { return axes.dates[sz(u)] <= rule::valroll::years_before(axes.dates[sz(d)], rule::valroll::kReady); };
  std::vector<int> lo3(sz(n_d)); // 3 年窗首日
  for (int d = 0; d < n_d; ++d)
    lo3[sz(d)] = axes.upper(rule::valroll::years_before(axes.dates[sz(d)], kCurvYears));

  Grid<_Float16, 2 * kHvCount> &h = D.hist;
  h.alloc(n_a, g0, n_g, static_cast<_Float16>(kNaNF));
  const auto put = [&](std::size_t c, int a, int d, double x) {
    h.g[c][h.at(a, d)] = static_cast<_Float16>(std::isfinite(x) && std::fabs(x) < kFp16Max ? x : kNaND);
  };

  strips(pool, n_a, [&](int a0, int a1, int) {
    std::vector<float> v[kHvCount];
    for (auto &x : v)
      x.resize(sz(n_d));
    std::vector<float> key(sz(n_d));
    std::vector<double> price(sz(n_d)), band(sz(n_d));
    Prefix<Sums<kCurvAcc>> ps(n_d);
    std::vector<int> nx(sz(n_d) + 1);
    rule::valroll::Roll roll(ax);
    for (int a = a0; a < a1; ++a) {
      State s(D, a);
      std::uint8_t *live = D.u.row(u_live, a), *ind = D.u.row(u_ind, a);
      const float *close = D.f.row(f_close, a), *adj = D.f.row(f_adj, a);
      for (int d = 0; d < n_d; ++d) {
        s.step(d);
        live[d] = s.live(d);
        ind[d] = s.ind;
        const State::Base b = s.base(d);
        const bool cap = live[d] && std::isfinite(b.m) && b.m > 0.0f;
        v[hv_pe][sz(d)] = cap ? b.np / b.m : kNaNF;
        v[hv_pb][sz(d)] = cap ? b.eq / b.m : kNaNF;
        v[hv_ps][sz(d)] = cap ? b.rev / b.m : kNaNF;
        v[hv_pcf][sz(d)] = cap ? b.cf / b.m : kNaNF;
        v[hv_dy][sz(d)] = live[d] ? b.dy : kNaNF;
        v[hv_roe][sz(d)] = live[d] ? b.roe : kNaNF;
        v[hv_roa][sz(d)] = live[d] ? b.roa : kNaNF;
        // 后复权收盘 (行 d = 数据日 d−1: close 行 d × adj 行 d−1)
        price[sz(d)] = d > 0 ? static_cast<double>(close[d]) * static_cast<double>(adj[d - 1]) : kNaND;
      }

      for (std::size_t k = 0; k < kHvCount; ++k) {
        const float *x = v[k].data();
        const bool up = k >= hv_roe;
        for (int d = 0; d < n_d; ++d)
          key[sz(d)] = up ? x[d] : -x[d];
        roll.reset(key.data());

        // ---- 滚动窗 → 分位 + 最低档线 ----
        for (int d = 0; d < n_d; ++d) {
          band[sz(d)] = kNaND;
          if (!roll.to(d))
            continue;
          if (roll.ok(d) && d >= g0)
            put(k, a, d, 100.0 * roll.le(key[sz(d)]) / roll.w());
          const double L = x[roll.at(rule::valroll::kBandQs[0])];
          band[sz(d)] = up ? L : (L > 0.0 ? price[sz(d)] * x[d] / L : kNaND);
        }

        // ---- 最低档线前缀和 (t = 距首个有线日的年数) → 各日 3 年窗二次 OLS (按窗内 t 均值中心化) ----
        nx[sz(n_d)] = n_d; // nx[u] = u 起首个有线日
        for (int d = n_d; d-- > 0;)
          nx[sz(d)] = std::isfinite(band[sz(d)]) ? d : nx[sz(d) + 1];
        if (nx[0] == n_d)
          continue;
        const int o = ax.dd[sz(nx[0])];
        for (int d = 0; d < n_d; ++d) {
          const double y = band[sz(d)];
          if (!std::isfinite(y)) {
            ps.add(d);
            continue;
          }
          const double t = (ax.dd[sz(d)] - o) / 365.25, t2 = t * t;
          ps.add(d, {1.0, t, t2, t2 * t, t2 * t2, y, t * y, t2 * y, up ? 0.0 : price[sz(d)]});
        }
        for (int d = g0; d < n_d; ++d) {
          const int l = lo3[sz(d)];
          if (!std::isfinite(band[sz(d)]) || !ready(nx[sz(l)], d))
            continue;
          const auto S = ps.win(l, d + 1);
          const double n = S[0];
          if (n < kCurvMin)
            continue;
          const double c = S[1] / n, c2 = c * c; // 中心
          const double m2 = S[2] - 2.0 * c * S[1] + c2 * n;
          const double m3 = S[3] - 3.0 * c * S[2] + 3.0 * c2 * S[1] - c2 * c * n;
          const double m4 = S[4] - 4.0 * c * S[3] + 6.0 * c2 * S[2] - 4.0 * c2 * c * S[1] + c2 * c2 * n;
          // [n 0 m2; 0 m2 m3; m2 m3 m4] (a, b, c₂) = z (t 按中心平移后的 Σ y / Σ t y / Σ t² y), 取 c₂
          double G[9] = {n, 0.0, 0.0, 0.0, m2, 0.0, m2, m3, m4};
          double z[3] = {S[5], S[6] - c * S[5], S[7] - 2.0 * c * S[6] + c2 * S[5]};
          if (!lsq::chol(G, 3))
            continue;
          lsq::chol_solve(G, 3, z);
          const double q = z[2];
          put(kHvCount + k, a, d, up ? 2.0 * q : 2.0 * q / (S[8] / n));
        }
      }
    }
  });
}

// 网格切片起点 (交易日历 cal 的下标): 首个库日前留 15 日 (trading_st 连续 15 日计数); 库日须全部命中交易日历
int slice_at(std::span<const Ymd> cal, std::span<const Ymd> dates) {
  int first = static_cast<int>(cal.size());
  for (const Ymd s : dates) {
    const std::size_t i = base::index(cal, s);
    assert(i < cal.size() && "回测日不在交易日历里");
    first = std::min(first, static_cast<int>(i));
  }
  return std::max(0, first - 15);
}

} // namespace

// ============================================================================
// Panel
// ============================================================================
Panel::Panel() = default;
Panel::~Panel() = default;

Ymd Panel::origin(std::span<const Ymd> dates) {
  const std::vector<Ymd> cal = data::fundamental::calendar(data::fundamental::Catalog{}, base::today_ymd());
  return cal[sz(slice_at(cal, dates))];
}
Ymd Panel::origin() const { return data().axes.dates[sz(data().f.g0)]; }

int Panel::date_index(Ymd d) const { return data().axes.exact(d); }

void Panel::live(Ymd d, std::span<std::uint8_t> out) const {
  const Data &D = data();
  assert(out.size() == sz(D.axes.n_a) && "活跃位: 输出须覆盖全局 A 轴");
  const int di = D.axes.exact(d);
  assert(di >= 0 && "活跃位: 不是交易日");
  for (int a = 0; a < D.axes.n_a; ++a)
    out[sz(a)] = D.u(u_live, a, di);
}

void Panel::build(const std::vector<Ymd> &dates) { build_(dates, false); }
void Panel::build_live(const std::vector<Ymd> &dates) { build_(dates, true); }

void Panel::build_(const std::vector<Ymd> &dates, bool live) {
  const data::fundamental::AssetAxis &table = data::fundamental::asset_axis();
  assert(!table.empty() && "AssetAxis 为空");
  assert(!dates.empty() && "回测日为空");

  const auto t0 = std::chrono::steady_clock::now();
  auto t_lap = t0;
  const auto lap = [&t_lap] {
    const auto t = std::chrono::steady_clock::now();
    const double s = std::chrono::duration<double>(t - t_lap).count();
    t_lap = t;
    return s;
  };
  auto data = std::make_unique<Data>();
  Data &D = *data;
  Axes &axes = D.axes;
  Meta &meta = D.meta;

  const data::fundamental::Catalog cat;

  // ---- D 轴: all_trading_days (market_code='CN', 截到 today; 同步只拉到 today, 无未来日) ----
  axes.dates = data::fundamental::calendar(cat, base::today_ymd());
  axes.days.reserve(axes.dates.size());
  for (const Ymd d : axes.dates)
    axes.days.push_back(base::to_days(d));
  axes.warm3y = axes.year0(year_of(axes.dates[0]) + 3);

  // ---- A 轴: asset_axis 全轴 ("000001.SZ", 下标 = 全局 id); 月度表里轴外的代码 → kNone 跳过 ----
  data::fundamental::Ids ids(data::fundamental::Ids::Cover::Full);
  for (std::size_t g = 0; g < table.size(); ++g)
    ids.add(table.code(g));
  axes.n_a = static_cast<int>(ids.size());
  const int n_a = axes.n_a;
  const int n_d = axes.n_d();

  // ---- 回测日必须全部命中交易日历, 且不晚于基本面齐备的末日 (含次日在轴内; 实盘 = 临时末日); 首回测日决定网格切片起点 ----
  [[maybe_unused]] const Ymd end = live ? live_day(cat, axes.dates) : last_day(cat, axes.dates);
  assert(std::ranges::all_of(dates, [&](Ymd s) { return s <= end; }) && "库日晚于基本面齐备的末日 (L_1day 行所需的 D 盘后 / D+1 盘前表未入盘)");
  const int g0 = slice_at(axes.dates, dates);

  // ---- 静态 meta: 板块按代码判定; 上市 / 退市 / 主板 ← 静态档案, 随下面同一次 Scan ----
  meta.list.assign(sz(n_a), 0);
  meta.delist.assign(sz(n_a), 0);
  meta.main_board.assign(sz(n_a), 0);
  meta.board.resize(sz(n_a));
  for (int a = 0; a < n_a; ++a)
    meta.board[sz(a)] = rule::board_of(table.code(sz(a)));

  // ---- 源: 静态档案 + 网格表 + 事件表一次 Scan → 全 D 轴网格 + 事件链 ----
  const double s_axes = lap();
  base::exec::ForkJoin pool(base::exec::hw());
  double s_scan = 0.0;
  {
    data::fundamental::Scan scan(cat, ids, sz(base::exec::hw()));
    Part<Sink> meta_p;
    scan.add(meta_p, data::fundamental::spec(kMetaTable), {"list_date", "delist_date", "list_sector"}, Sink{},
             [&meta](const Rows &r, Sink &) {
               const pq::Col ld = r.col("list_date"), dd = r.col("delist_date"), ls = r.col("list_sector");
               r.each([&](std::int64_t i, std::uint32_t a, Ymd) {
                 meta.list[a] = std::max(ld.yyyymmdd(i), 0);
                 meta.delist[a] = std::max(dd.yyyymmdd(i), 0);
                 meta.main_board[a] = (ls.i32(i, 0) == 1) ? 1 : 0;
               });
             });
    GridScan grids;
    EventScan events;
    grids.add(scan, D);
    events.add(scan, axes);
    std::atomic<std::size_t> done{0};
    scan.run(done);
    s_scan = lap();
    grids.finish(pool, D);
    if (live)
      fill_live(pool, cat, D);
    D.ev = std::move(events).finish(pool, n_a);
  }

  // ---- 分红: 每股现金 × 公告日股本 (需全史网格, 在切片之前) → 总额 ----
  pool.rows(n_a, [&](int a0, int a1, int) {
    for (int a = a0; a < a1; ++a)
      for (DividendEv &e : D.ev.dividend[a]) {
        const float sh = D.f(f_shares, a, e.v);
        e.pre = (std::isfinite(e.pre) && e.pre > 0.0f && std::isfinite(sh)) ? e.pre * sh : 0.0f;
      }
  });

  // ---- 派生 (须在切片前): 资产态 + 估值史 → 行情派生 (截面取活跃) ----
  const double s_chain = lap();
  build_hist(pool, D, g0);
  const double s_hist = lap();
  build_market(pool, D, g0);
  std::vector<float>().swap(D.f.g[f_volume]); // 只供行情派生
  const double s_market = lap();

  // ---- 网格切片: 其余历史只在事件链上 ----
  D.f.slice(n_a, g0);
  D.u.slice(n_a, g0);

  d_ = std::move(data);
  pq::release_unused_mem();
  const double s_slice = lap();

  const double sec = std::chrono::duration<double>(t_lap - t0).count();
  std::printf("[fund::Panel] %dx%d grid[%d,%d) %.1fs = 轴%.1f 扫表%.1f 链%.1f 历史%.1f 行情%.1f 切片%.1f\n",
              n_a, n_d, D.f.g0, D.f.g0 + D.f.n_g, sec, s_axes, s_scan, s_chain, s_hist, s_market, s_slice);
}

Stream::Stream(const Panel &panel, std::size_t asset_id)
    : s_(std::make_unique<State>(panel.data(), static_cast<int>(asset_id))) {
  assert(static_cast<int>(asset_id) < panel.data().axes.n_a && "asset_id 越界 (AssetAxis)");
}
Stream::~Stream() = default;

void Stream::advance_to(int d, float *out) {
  assert(d >= 0 && d < s_->D.axes.n_d() && "D 轴越界");
  assert(d >= s_->cur_d && "advance_to 必须单调不减");
  for (int k = s_->cur_d + 1; k <= d; ++k)
    s_->step(k);
  s_->emit(d, out);
}

} // namespace features::fund
