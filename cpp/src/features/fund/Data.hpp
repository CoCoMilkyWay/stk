// fund — Panel 的内部件 (只给 fund/*.cpp): 轴 / 网格 / 列表 / 事件链 / 派生项 + 面板 Data + 源扫描两件 + 两个派生的入口
//   各 TU: Panel.cpp 面板与流 (build / 切片 / Stream) · Scan.cpp 源扫描 · Hist.cpp 资产态 + 估值史 · Market.cpp 行情派生; 状态机在 State.hpp
// 注意: 依赖 NaN 语义, 引用它的 TU 必须在 CMake MATH_PRECISE 列表里 (-fno-fast-math).
#pragma once

#include "features/fund/Panel.hpp"

#include "base/Date.hpp"
#include "base/file/Parquet.hpp"
#include "base/thread/Exec.hpp"
#include "data/fundamental/Axis.hpp"
#include "data/fundamental/Derive.hpp"
#include "data/fundamental/Scan.hpp"
#include "features/node/fund/Fund.hpp" // node::Fund::Out 输出行布局
#include "features/schema/Input.hpp"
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

namespace detail {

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
inline std::vector<std::pair<std::string_view, int>> grid_tables() {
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
inline std::int8_t dir_of(std::string_view t) {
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

// 事件命中 (资产, 事件); 段序归约后 = (ym, 文件内) 序
template <class Ev>
struct Hit {
  std::uint32_t a;
  Ev ev;
};
template <class Ev>
using Hits = Append<Hit<Ev>>;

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

} // namespace detail

using namespace detail;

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

namespace detail {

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

// 实盘面板: 盘前表本地末日之后的格承接前一行 (见 Panel::build_live)
void fill_live(base::exec::ForkJoin &pool, const data::fundamental::Catalog &cat, Data &D);
// 派生 (须在切片前, 先 hist 后 market): 资产态 + 估值史 (Hist.cpp) → 行情派生 (Market.cpp)
void build_hist(base::exec::ForkJoin &pool, Data &D, int g0);
void build_market(base::exec::ForkJoin &pool, Data &D, int g0);

} // namespace detail

} // namespace features::fund
