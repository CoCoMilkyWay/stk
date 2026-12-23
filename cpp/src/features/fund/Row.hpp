// fund::Row — 日频 PIT 当日行的布局 (一处定义): fund::Stream 按 Row::<口> 写 out[Row::kCount], 节点 node::Fund 继承它 = 输出口 (Fund::<口> 即此)
//   单位: 股本 [亿股], 金额 [亿元], 价格 [元] — 与 L_1min 特征输出单位直接对齐 (mcap = close × total_shares 即为亿元). 缺失 = NaN.
//   各口的更新时点 / 与源表的对齐见 node/fund/Fund.hpp
//   三表项真相表 FUND_BS / FUND_PL / FUND_CF (一处定义: 项 × 源列 × 显示), 行形 M(X, CAT1, 项, 源列, 英文名, 中文名, 说明, [单位,] 符号):
//     X / CAT1 原样透传给 M (落盘列展开用); 源列 "" = 合成项 (由分项算, fund/Data.hpp 取值表 compose)
//     资产负债表 = MRQ 直出 Row::bs_<项>; 利润表 / 现金流量表 = 报告期年初至今累计 (YTD), 三口径 Row::{pl,cf}_<项>_{q,ttm,lyr}
//     展开处: Row 的三表口 (本文件) · fund 的三表项与源列 (fund/Data.hpp) · 落盘列 (bar/node/ts/fund/Fund.hpp; 本文件的宏由 CMake 内联进两档 FieldsGenerated)
#pragma once

#include <cstddef>

#define FUND_BS(M, X, CAT1)                                                                                                                         \
  M(X, CAT1, ta, "total_assets", "Total Assets", "总资产", "总资产", R"(TA)")                                                                       \
  M(X, CAT1, tl, "total_liabilities", "Total Liabilities", "总负债", "总负债", R"(TL)")                                                             \
  M(X, CAT1, ncl, "total_noncurr_liabilities", "Noncurrent Liabilities", "非流动负债", "非流动负债", R"(NCL)")                                      \
  M(X, CAT1, ibd, "", "Interest Bearing Debt", "有息负债", "短期借款+一年内到期非流动负债+长期借款+应付债券", R"(IBD)")                             \
  M(X, CAT1, ca, "total_current_assets", "Current Assets", "流动资产", "流动资产", R"(CA)")                                                         \
  M(X, CAT1, cl, "total_current_liabilities", "Current Liabilities", "流动负债", "流动负债", R"(CL)")                                               \
  M(X, CAT1, cash, "moneytary_assets", "Cash", "货币资金", "货币资金", R"(Cash)")                                                                   \
  M(X, CAT1, inv, "inventories", "Inventories", "存货", "存货", R"(Inv)")                                                                           \
  M(X, CAT1, ar, "accounts_receivable", "Accounts Receivable", "应收账款", "应收账款", R"(AR)")                                                     \
  M(X, CAT1, ap, "accounts_payable", "Accounts Payable", "应付账款", "应付账款", R"(AP)")                                                           \
  M(X, CAT1, fa_cip, "", "Fixed Assets + CIP", "固定资产及在建", "固定资产+在建工程", R"(FA{+}CIP)")                                                \
  M(X, CAT1, intang, "intangible_assets", "Intangible Assets", "无形资产", "无形资产", R"(IA)")                                                     \
  M(X, CAT1, eq, "", "Parent Equity", "归母权益", "归母普通股权益 = 归母股东权益-其他权益工具(永续债/优先股)", R"(EQ)")                             \
  M(X, CAT1, minority, "minority_interests", "Minority Interests", "少数股东权益", "少数股东权益", R"(MI)")                                         \
  M(X, CAT1, nr, "", "Notes Receivable", "应收票据", "应收票据+应收款项融资", R"(NR)")                                                              \
  M(X, CAT1, prepay, "prepayments", "Prepayments", "预付款项", "预付款项", R"(Prepay)")                                                             \
  M(X, CAT1, oar, "", "Other Receivables", "其他应收款", "其他应收款(含应收利息/股利)", R"(OAR)")                                                   \
  M(X, CAT1, ctr_a, "contract_assets", "Contract Assets", "合同资产", "合同资产", R"(CtrA)")                                                        \
  M(X, CAT1, fin_a, "", "Financial Investments", "金融投资", "交易性+可供出售+持有至到期+债权+其他债权+其他权益工具+其他非流动金融资产", R"(FinA)") \
  M(X, CAT1, lt_eqi, "longterm_equity_investments", "LT Equity Investments", "长期股权投资", "长期股权投资", R"(LTEI)")                             \
  M(X, CAT1, inv_re, "investment_property", "Investment Property", "投资性房地产", "投资性房地产", R"(InvRE)")                                      \
  M(X, CAT1, gw, "goodwill", "Goodwill", "商誉", "商誉", R"(GW)")                                                                                   \
  M(X, CAT1, dev, "development_costs", "Development Costs", "开发支出", "开发支出(资本化研发)", R"(Dev)")                                           \
  M(X, CAT1, rou, "right_of_use_assets", "Right-of-use Assets", "使用权资产", "使用权资产", R"(ROU)")                                               \
  M(X, CAT1, np, "notes_payable", "Notes Payable", "应付票据", "应付票据", R"(NP^{bill})")                                                          \
  M(X, CAT1, adv, "", "Advances", "预收款项", "预收款项+合同负债", R"(Adv)")                                                                        \
  M(X, CAT1, emp, "employee_benefits_payable", "Employee Payables", "应付职工薪酬", "应付职工薪酬", R"(EmpP)")                                      \
  M(X, CAT1, tax, "taxes_and_levies_payable", "Taxes Payable", "应交税费", "应交税费", R"(TaxP)")                                                   \
  M(X, CAT1, oap, "", "Other Payables", "其他应付款", "其他应付款(含应付利息/股利)", R"(OAP)")                                                      \
  M(X, CAT1, stb, "shortterm_borrowings", "Short-term Borrowings", "短期借款", "短期借款", R"(STB)")                                                \
  M(X, CAT1, ncl1y, "noncurr_liabilities_due_within_1y", "Noncurrent Due 1Y", "一年内到期非流动负债", "一年内到期的非流动负债", R"(NCL_{1y})")      \
  M(X, CAT1, ltb, "longterm_borrowings", "Long-term Borrowings", "长期借款", "长期借款", R"(LTB)")                                                  \
  M(X, CAT1, bond, "bonds_payable", "Bonds Payable", "应付债券", "应付债券", R"(Bond)")                                                             \
  M(X, CAT1, lease, "lease_liabilities", "Lease Liabilities", "租赁负债", "租赁负债", R"(Lease)")                                                   \
  M(X, CAT1, share, "share_capital", "Share Capital", "股本", "股本(实收资本)", R"(ShCap)")                                                         \
  M(X, CAT1, capr, "capital_reserves", "Capital Reserves", "资本公积", "资本公积", R"(CapR)")                                                       \
  M(X, CAT1, re, "", "Retained Earnings", "留存收益", "盈余公积+未分配利润", R"(RE)")                                                               \
  M(X, CAT1, treas, "treasury_shares", "Treasury Shares", "库存股", "库存股", R"(Treas)")
#define FUND_PL(M, X, CAT1)                                                                                                  \
  M(X, CAT1, rev, "total_operating_revenue", "Revenue", "营业总收入", "营业总收入", "亿元", R"(Rev)")                        \
  M(X, CAT1, cogs, "operating_costs", "COGS", "营业成本", "营业成本", "亿元", R"(COGS)")                                     \
  M(X, CAT1, cost, "total_operating_costs", "Total Cost", "营业总成本", "营业总成本", "亿元", R"(Cost)")                     \
  M(X, CAT1, op, "operating_profit", "Operating Profit", "营业利润", "营业利润", "亿元", R"(OP)")                            \
  M(X, CAT1, ebit, "", "EBIT", "息税前利润", "利润总额+利息费用", "亿元", R"(EBIT)")                                         \
  M(X, CAT1, int, "", "Interest Expense", "利息费用", "利息费用(缺→财务费用)", "亿元", R"(Int)")                             \
  M(X, CAT1, tax, "income_tax_expense", "Income Tax", "所得税", "所得税费用", "亿元", R"(Tax)")                              \
  M(X, CAT1, np, "net_profit", "Net Profit", "净利润", "净利润(含少数)", "亿元", R"(NP)")                                    \
  M(X, CAT1, npp, "net_profit_to_parent_shareholders", "Net Profit Parent", "归母净利润", "归母净利润", "亿元", R"(NP^{p})") \
  M(X, CAT1, eps, "eps_basic", "EPS Basic", "基本每股收益", "基本每股收益", "元", R"(EPS)")                                  \
  M(X, CAT1, sell, "selling_epense", "Selling Expense", "销售费用", "销售费用", "亿元", R"(Sell)")                           \
  M(X, CAT1, admin, "administrative_expense", "Admin Expense", "管理费用", "管理费用", "亿元", R"(Admin)")                   \
  M(X, CAT1, rd, "research_and_development_expense", "R&D Expense", "研发费用", "研发费用", "亿元", R"(RD)")                 \
  M(X, CAT1, finexp, "finance_expense", "Finance Expense", "财务费用", "财务费用", "亿元", R"(FinExp)")                      \
  M(X, CAT1, levy, "taxes_and_levies", "Taxes and Levies", "税金及附加", "税金及附加", "亿元", R"(Levy)")                    \
  M(X, CAT1, impair, "", "Impairment Loss", "减值损失", "资产减值损失+信用减值损失(损失为正)", "亿元", R"(Impair)")          \
  M(X, CAT1, invest, "invest_income", "Investment Income", "投资收益", "投资收益", "亿元", R"(InvInc)")                      \
  M(X, CAT1, fv, "fair_value_chg_gain", "Fair Value Change", "公允价值变动", "公允价值变动收益", "亿元", R"(FV)")            \
  M(X, CAT1, oinc, "other_income", "Other Income", "其他收益", "其他收益(政府补助等)", "亿元", R"(OInc)")                    \
  M(X, CAT1, nonop, "", "Non-operating Net", "营业外收支", "营业外收入-营业外支出", "亿元", R"(NonOp)")
#define FUND_CF(M, X, CAT1)                                                                                                                                              \
  M(X, CAT1, ocf, "net_cffoa", "Operating Cash Flow", "经营现金流", "经营活动现金流净额", "亿元", R"(CFO)")                                                              \
  M(X, CAT1, icf, "net_cffia", "Investing Cash Flow", "投资现金流", "投资活动现金流净额", "亿元", R"(CFI)")                                                              \
  M(X, CAT1, fin, "net_cfffa", "Financing Cash Flow", "筹资现金流", "筹资活动现金流净额", "亿元", R"(CFF)")                                                              \
  M(X, CAT1, net, "netinc_in_cce", "Net Cash Change", "现金净增加", "现金及等价物净增加额", "亿元", R"(\Delta Cash)")                                                    \
  M(X, CAT1, capex, "cash_paid_for_filt_assets", "Capex", "资本开支", "购建固定/无形/长期资产支付现金", "亿元", R"(Capex)")                                              \
  M(X, CAT1, div, "cash_paid_for_dividends_profits_interests", "Dividends Paid", "分红付息", "分配股利利润或偿付利息支付现金", "亿元", R"(Div)")                         \
  M(X, CAT1, da, "", "D&A", "折旧摊销", "固定资产折旧+无形资产摊销+长期待摊摊销(间接法附表)", "亿元", R"(DA)")                                                           \
  M(X, CAT1, sales, "cash_received_from_sales_and_services", "Sales Cash", "销售收现", "销售商品提供劳务收到的现金", "亿元", R"(CF^{sales})")                            \
  M(X, CAT1, goods, "cash_paid_for_goods_and_services", "Purchase Cash", "购货付现", "购买商品接受劳务支付的现金", "亿元", R"(CF^{goods})")                              \
  M(X, CAT1, emp, "cash_paid_for_employees", "Employee Cash", "职工付现", "支付给职工以及为职工支付的现金", "亿元", R"(CF^{emp})")                                       \
  M(X, CAT1, inv_paid, "cash_paid_for_investments", "Investment Paid", "投资付现", "投资支付的现金", "亿元", R"(CF^{inv,out})")                                          \
  M(X, CAT1, acq, "cash_paid_by_acquiring_subsidiaries", "Acquisition Cash", "收购付现", "取得子公司及其他营业单位支付的现金净额", "亿元", R"(CF^{acq})")                \
  M(X, CAT1, disp, "net_cash_received_from_disposal_filt_assets", "Asset Disposal Cash", "处置资产收现", "处置固定/无形/长期资产收回的现金净额", "亿元", R"(CF^{disp})") \
  M(X, CAT1, equity, "capital_contributions_received", "Equity Raised", "吸收投资", "吸收投资收到的现金", "亿元", R"(CF^{eq})")                                          \
  M(X, CAT1, borrow, "cash_received_from_borrowings", "Borrowing Cash", "借款收现", "取得借款收到的现金", "亿元", R"(CF^{borrow})")                                      \
  M(X, CAT1, repay, "cash_paid_for_debt_repayment", "Debt Repaid", "偿债付现", "偿还债务支付的现金", "亿元", R"(CF^{repay})")

// 三表项 → Row 的口: 资产负债表一口 / 利润表 · 现金流量表三口
#define FUND_OUT_BS(X, CAT1, item, ...) bs_##item,
#define FUND_OUT_PL(X, CAT1, item, ...) pl_##item##_q, pl_##item##_ttm, pl_##item##_lyr,
#define FUND_OUT_CF(X, CAT1, item, ...) cf_##item##_q, cf_##item##_ttm, cf_##item##_lyr,

namespace features::fund {

struct Row {
  enum Out : size_t {
    // ---- Valuation / Turnover 输入 (分钟实时价 / 日成交量 配这些) ----
    total_shares,   // [亿股]
    float_shares,   // [亿股] A 股流通
    free_shares,    // [亿股] 自由流通 (A 股流通扣大股东 / 战略等锁定持股; Turnover 输入)
    net_profit_ttm, // [亿元] 归母净利 TTM (可负)
    equity_mrq,     // [亿元] 归母普通股权益 MRQ = 归母权益 − 其他权益工具 (可负)
    revenue_ttm,    // [亿元] 营业总收入 TTM (>0; ≤0 为源脏值 → NaN)
    cffoa_ttm,      // [亿元] 经营现金流 TTM (可负)
    net_debt,       // [亿元] EV 的市值外部分 = 有息负债 + 少数股东权益 − 货币资金 (MRQ; 分项缺视为 0, 全缺 → NaN)
    lim_up,         // [元] 次日适用涨停价 (无限制 → NaN; 盘中 back() = 当日适用)
    lim_dn,         // [元] 次日适用跌停价
    // ---- 日频常量列 (Bar 档直接落盘, 与 FIELDS_L_1day_Fund 一一对应) ----
    ind_l1,         // SW2021 一级行业 ID (0=未知, 1..31)
    board,          // 板块 Board (lib/rule/Sec.hpp: 0=未知/1=沪主板/2=深主板/3=科创板/4=创业板/5=北交所)
    list_age,       // [日历日] 未上市 → NaN
    delist_age,     // [日历日] 未退市 → NaN
    is_margin,      // 0/1
    roe_ttm,        // [%]
    roa_ttm,        // [%]
    dy_ttm,         // [ratio] 税前分红 TTM (data::fund::div_ttm) / 本日收盘总市值
    cf_ocf_ttm_chg, // [-1,1]
    cf_ocf_ttm_yoy, // [ratio] 经营现金流 TTM / 4 季前 TTM − 1 (分母取绝对值)
    rz_bal,         // [亿元] 融资余额 (非资产 → NaN)
    rq_bal,         // [亿元] 融券余额
    st_profit,      // 0/1
    st_revenue,     // 0/1
    st_dividend,    // 0/1
    st_trading,     // 0/1
    st_level,       // 0=正常/1=ST/2=*ST/3=退市整理期
    flt_new,        // 0/1 过滤表 (1 = 滤掉): 次新
    flt_susp,       // 0/1 停牌
    flt_noind,      // 0/1 申万一级行业未知
    flt_warn,       // 0/1 风险预警 (st_trading / st_profit / st_revenue / st_dividend 任一)
    flt_div,        // 0/1 分红不稳 (近 3 个会计年度任一无分红, 或最少 / 最多 < kDivStable)
    // ---- 行情日线 / 两融明细 / 公告日 ----
    pre_close,         // [元] 次日除权后前收 (盘中 back() = 当日前收)
    adj_factor,        // 次日复权因子
    adj_ratio,         // 次日复权比 = adj_factor / 本资产网格切片 (首回测日 −15 起) 内首个 adj_factor (后复权首日归一, fp16 存得下; 两档标签 / Bar 档 CloseAdj5min 用)
    rz_buy_amt,        // [亿元] 融资买入额
    rz_repay_amt,      // [亿元] 融资偿还额
    rq_sell_vol,       // [万股] 融券卖出量
    rq_repay_vol,      // [万股] 融券偿还量
    deal_n,            // [万笔] 日成交笔数
    days_since_report, // [日历日] 距最近一个新报告期的首次披露 (旧期重发 / 更正不算; 无财报 → NaN)
    days_to_report,    // [日历日] 距下一份未披露定期报告的预约披露日 (逾期为负; 无预约 → NaN)
    shares_yoy,        // [ratio] 总股本同比 (回看 365 日历日)
    ab_shares,         // [亿股] A+B 股本 = 总股本 − 境外上市股 (H 股等); 规模口径 (池 size 键)
    bs_ta_yoy,         // [ratio] 总资产 MRQ 同比 (对去年同报告期)
    // ---- 事件派生 (源表序: 股本变更 / 业绩预告 / 业绩快报 / 股东户数 / 龙虎榜 / 分红送转 / 配股; 最近一次事件的值 + 距今; 无事件 → NaN) ----
    rest_ratio,          // [ratio] 限售股 / 总股本 (最近一次股本变更)
    unlock_ratio,        // [ratio] 最近一次解禁股数 / 总股本 (解禁 = 相邻两次股本变更限售减 ∧ A 股流通增)
    days_since_unlock,   // [日历日] 距最近一次解禁
    forecast_dir,        // 最近一次业绩预告方向: +1 预增 / 略增 / 扭亏 / 减亏 / 续盈, −1 预减 / 略减 / 首亏 / 续亏 / 增亏, 0 不确定 / 其他
    forecast_yoy,        // [ratio] 最近一次业绩预告的归母净利同比 (上下限中值)
    forecast_np,         // [亿元] 最近一次业绩预告的归母净利 (上下限中值; 报告期累计)
    days_since_forecast, // [日历日] 距最近业绩预告公告日
    express_yoy,         // [ratio] 最近一次业绩快报的归母净利同比 (对快报所列去年同期, 分母取绝对值)
    express_np,          // [亿元] 最近一次业绩快报的归母净利 (报告期累计)
    express_roe,         // [%] 最近一次业绩快报的摊薄 ROE (报告期累计)
    days_since_express,  // [日历日] 距最近业绩快报公告日
    holder_n,            // [万户] 股东户数 (最近一期)
    holder_chg,          // [ratio] 股东户数环比 (对上一期截止日)
    holder_yoy,          // [ratio] 股东户数同比 (对截止日回看 365 日历日处的最近一期)
    days_since_holder,   // [日历日] 距最近户数公告日
    lhb_n_20d,           // [日] 近 20 个交易日上榜日数
    lhb_net_ratio,       // [ratio] 最近一次上榜: 榜单席位净买额 / 个股成交额
    lhb_deal_ratio,      // [ratio] 最近一次上榜: 榜单席位成交额 / 个股成交额
    days_since_lhb,      // [日历日] 距最近上榜日
    days_to_exdiv,       // [日历日] 距下一个已公告的除权除息日 (当日除权 = 0; 无 → NaN)
    days_since_exdiv,    // [日历日] 距最近一次已除权除息日 (当日除权 = 0; 无 → NaN)
    bonus_ratio,         // [股/股] 最近一次已除权送转的每股送股 + 转增
    days_since_bonus,    // [日历日] 距该次送转除权日
    allot_ratio,         // [股/股] 最近一次已除权配股的每股配股比例
    days_since_allot,    // [日历日] 距该次配股除权日
    // ---- 资产态位 (fund::Panel 全史资产态掩码; 不落盘) ----
    live, // 0/1 活跃
    // ---- 行情派生 (全市场预计算, 窗按可得史扩张; 子池库 Panel 无全市场 → NaN) ----
    ret_12_1, // [ratio] 12−1 月动量 P^adj_{D−20} / P^adj_{D−250} − 1
    ret_1d,   // [ratio] N 日收益 P^adj_D / P^adj_{D−N} − 1, N ∈ {1, 5, 20, 60, 120, 250} (与 ind_ret_* 同窗)
    ret_5d,
    ret_20d,
    ret_60d,
    ret_120d,
    ret_250d,
    turn_20_250, // [ratio] 20 日均换手 / 250 日均换手 (换手 = 成交量 / A 股流通股本)
    ivol,        // [日收益] 近 250 日日收益对等权市场收益回归的残差标准差
    resvol,      // [z] 残差波动: dastd / cmra / hsigma 三项 z 按相关阵第一主成分合成, 对 β / log 市值截面正交 (活跃外 NaN)
    beta,        // 近 156 周周收益对等权市场周收益的 β (周收益 = 5 日滚动, 逐日采样)
    trend,       // [20 日收益] 均线截面回归的预期收益 (系数取近 250 日均值)
    ind_ret_1d,  // [ratio] 所属申万一级行业等权指数 N 日收益 (活跃且有成交成分的日收益等权; 窗同 ret_*)
    ind_ret_5d,
    ind_ret_20d,
    ind_ret_60d,
    ind_ret_120d,
    ind_ret_250d,
    // ---- 估值史 (逐资产全史预计算, 口径同 Market VAL 页; 七口序 = fund/Data.hpp HistVal) ----
    pe_pct5y,   // [%] 近 5 年加权分位: EP 的贵度 (高 = 贵, 亏损排最贵端)
    pb_pct5y,   // [%] BP 的贵度
    ps_pct5y,   // [%] SP 的贵度
    pcf_pct5y,  // [%] CP 的贵度
    dy_pct5y,   // [%] DY 的贵度 (高 = 股息率低)
    roe_pct5y,  // [%] ROE 本身 (高 = ROE 高)
    roa_pct5y,  // [%] ROA 本身
    pe_lo_curv, // [年⁻²] 5 年最低档 band 近 3 年二次拟合曲度 (估值口: 价格线 / 窗内后复权价均值; 质量口: 百分点)
    pb_lo_curv,
    ps_lo_curv,
    pcf_lo_curv,
    dy_lo_curv,
    roe_lo_curv,
    roa_lo_curv,
    // ---- 资产负债表 MRQ [亿元] ----
    FUND_BS(FUND_OUT_BS, , )
    // ---- 利润表 × {Q 单季, TTM, LYR} [亿元; eps 元] ----
    FUND_PL(FUND_OUT_PL, , )
    // ---- 扣非归母 × {Q, TTM, LYR} = 归母净利 − 非经常性损益 (notes 表同报告期; 报告期不一致 → NaN) ----
    pl_npd_q,
    pl_npd_ttm,
    pl_npd_lyr,
    // ---- 单季同比 × {营业总收入, 营业利润, 归母净利} (fund/Data.hpp kQInc 序): 同比 [ratio, 分母取绝对值] / SUE [σ, 同比差 ÷ 近 8 季同比差的标准差] ----
    pl_rev_q_yoy,
    pl_rev_q_sue,
    pl_op_q_yoy,
    pl_op_q_sue,
    pl_npp_q_yoy,
    pl_npp_q_sue,
    // ---- 5 年增长 (Barra growth 口径): 近 5 个会计年度年报值对 [0..4] 回归斜率 / 年报值绝对值均值 (年报 < 4 份 → NaN) ----
    pl_rev_g5y, // 营业总收入
    pl_eps_g5y, // 基本 EPS
    // ---- 现金流量表 × {Q 单季, TTM, LYR} [亿元] ----
    FUND_CF(FUND_OUT_CF, , )
    // ---- 单季同比 × {经营现金流} (fund/Data.hpp kQCf 序; 口径同利润表单季同比) ----
    cf_ocf_q_yoy,
    cf_ocf_q_sue,
    kCount
  };
};

} // namespace features::fund
