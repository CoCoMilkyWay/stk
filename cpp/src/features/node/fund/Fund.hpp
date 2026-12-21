#pragma once

// =============================================================================
// Fund - 日频 PIT 基本面 (日频节点: compute=flush=onSettle, 每个交易日收盘后发布一次; 输出口跨天保留)
//        持一个 fund::Stream (per-资产日频状态机), 收盘后沿 D 轴推进到次日 (d+1) 算出全部口 (估值分母 / 因子 raw / filter):
//        L_1day 行 D = 次日盘前态; 下游 (Valuation / Depth / Flow / Book / Auction / Kline / LabelBar) 按口引用,
//        盘中读到的 = 前一交易日 L_1day 行 = 当日适用值; 落盘列直接 TS(Fund, 口). 方法见 fund/Panel.hpp
//        两档共用类; 节点实例 / 落盘列见 {bar,lob}/node/ts/fund/Fund.hpp
// =============================================================================
//   Out = 输出行布局 (一处定义, fund::Stream 按 Fund::<口> 写). 缺失 = NaN.
//   单位: 股本 [亿股], 金额 [亿元], 价格 [元] — 与 L_1min 特征输出单位直接对齐 (mcap = close × total_shares 即为亿元).
//   涨跌停比较容差统一用 kPriceEps (features/schema/Input.hpp).
//
//   逐表对齐 (源表 date = T 的行; Stream 网格行 row = idx − cutoff, 见 fund/Scan.cpp RowOf; L_1day 行 D = Stream 状态 d+1):
//     表 (字段)                                              更新时点               cutoff   L_1day 行 D 含
//     real_bar1d.close                                       T 盘后                 −1       T ≤ D
//     real_bar1d.pre_close / adjust_factor                   T 盘前 (交易所公布)     0       T ≤ D+1 (次日前收 / 除权)
//     shares (total / a_float)                               T 盘前 (生效日记账)     0       T ≤ D+1
//     shares.total 收盘口 (收盘市值分母: dy / 低市值 / cf_ocf_ttm_chg)  T 收盘                 −1       T ≤ D
//     real_bar1d.upper_limit / lower_limit                   T 盘前 (由前收推出)     0       T ≤ D+1 (次日适用涨跌停)
//     status (st / risk_warning / suspended)                 T 盘前                  0       T ≤ D+1 (次日 ST / 停牌)
//     margin_trading_detail (余额 / 流量 / 两融标的)         T 盘后, T+1 盘前公布   −1       T ≤ D
//     financial ttm / balance / income / cashflow / notes    公告日 T 盘后          −1       公告日 ≤ D
//     real_bar1d.deal_number (日成交笔数)                    T 盘后                 −1       T ≤ D
//     dividend / allotment / forecast / express              公告日 T 盘后          −1       公告日 ≤ D
//     capital (股本结构: 境外上市股 / 限售 / 解禁)            max(公告日, 变更日) T  −1       T ≤ D
//     industry component / change                            T 盘后                 −1       T ≤ D
//     shareholder (股东户数) / disclosure (预约披露日)         公告日 T 盘后          −1       公告日 ≤ D
//     dragon_list (龙虎榜)                                   T 盘后                 −1       T ≤ D
//     日历派生 (list_age / delist_age / flt_new / days_since_* / days_to_* / shares_yoy 回看)   按 D+1 的日历日计
//     行情派生 (ret_12_1 / ret_* / turn / ivol / resvol / beta / trend / ind_ret_*; 全市场预计算, 见 fund/Panel.hpp)   T 收盘后  −1   T ≤ D
//     估值史 (<口>_pct5y / <口>_lo_curv; 逐资产全史预计算, 见 fund/Panel.hpp)                              T 收盘后  −1   T ≤ D
//   盘前态全部在 D 收盘后至 D+1 开盘前可知 → L_1day 行 D 在 D+1 全天可 act on (实盘: D+1 盘前表本地未到, 行 D 由临时整日承接补, 见 fund/Panel.hpp build_live).
//   库末日 ≤ fund::last_day: 上表各源本地已齐到行 D 所需的数据日 (D 盘后 / D+1 盘前), D+1 在 D 轴内
//   (Bar 源日历截到此日, fund::Panel::build 断言). 源缺尾日则库停在源齐处, 数据入盘后再追加.
//
// 【fast-math 契约】本文件不做 isnan/isfinite (状态机在 precise-math TU 里), y 只被下游算术消费, NaN 硬件透传.
// =============================================================================

#include "features/fund/Panel.hpp"
#include <cassert>
#include <cstddef>

namespace features::node {

class Fund {
public:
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
    board,          // 板块 Board (rule/Sec.hpp: 0=未知/1=沪主板/2=深主板/3=科创板/4=创业板/5=北交所)
    list_age,       // [日历日] 未上市 → NaN
    delist_age,     // [日历日] 未退市 → NaN
    is_margin,      // 0/1
    roe_ttm,        // [%]
    roa_ttm,        // [%]
    dy_ttm,         // [ratio] 税前分红 TTM (data::fundamental::div_ttm) / 本日收盘总市值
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
    bs_ta,       // 总资产
    bs_tl,       // 总负债
    bs_ncl,      // 非流动负债
    bs_ibd,      // 有息负债 (短借 + 一年内到期非流动 + 长借 + 应付债券)
    bs_ca,       // 流动资产
    bs_cl,       // 流动负债
    bs_cash,     // 货币资金
    bs_inv,      // 存货
    bs_ar,       // 应收账款
    bs_ap,       // 应付账款
    bs_fa_cip,   // 固定资产 + 在建工程
    bs_intang,   // 无形资产
    bs_eq,       // 归母普通股权益 (归母权益 − 其他权益工具: 永续债 / 优先股)
    bs_minority, // 少数股东权益
    bs_nr,       // 应收票据 + 应收款项融资
    bs_prepay,   // 预付款项
    bs_oar,      // 其他应收款 (含应收利息 / 股利)
    bs_ctr_a,    // 合同资产
    bs_fin_a,    // 金融投资 (交易性 + 可供出售 + 持有至到期 + 债权 + 其他债权 + 其他权益工具 + 其他非流动金融资产)
    bs_lt_eqi,   // 长期股权投资
    bs_inv_re,   // 投资性房地产
    bs_gw,       // 商誉
    bs_dev,      // 开发支出
    bs_rou,      // 使用权资产
    bs_np,       // 应付票据
    bs_adv,      // 预收款项 + 合同负债
    bs_emp,      // 应付职工薪酬
    bs_tax,      // 应交税费
    bs_oap,      // 其他应付款 (含应付利息 / 股利)
    bs_stb,      // 短期借款
    bs_ncl1y,    // 一年内到期的非流动负债
    bs_ltb,      // 长期借款
    bs_bond,     // 应付债券
    bs_lease,    // 租赁负债
    bs_share,    // 股本
    bs_capr,     // 资本公积
    bs_re,       // 留存收益 = 盈余公积 + 未分配利润
    bs_treas,    // 库存股
    // ---- 利润表 × {Q 单季, TTM, LYR} [亿元; eps 元] ----
    pl_rev_q,
    pl_rev_ttm,
    pl_rev_lyr, // 营业总收入
    pl_cogs_q,
    pl_cogs_ttm,
    pl_cogs_lyr, // 营业成本
    pl_cost_q,
    pl_cost_ttm,
    pl_cost_lyr, // 营业总成本
    pl_op_q,
    pl_op_ttm,
    pl_op_lyr, // 营业利润
    pl_ebit_q,
    pl_ebit_ttm,
    pl_ebit_lyr, // 利润总额 + 利息费用
    pl_int_q,
    pl_int_ttm,
    pl_int_lyr, // 利息费用 (缺 → 财务费用)
    pl_tax_q,
    pl_tax_ttm,
    pl_tax_lyr, // 所得税
    pl_np_q,
    pl_np_ttm,
    pl_np_lyr, // 净利润 (含少数)
    pl_npp_q,
    pl_npp_ttm,
    pl_npp_lyr, // 归母净利润
    pl_eps_q,
    pl_eps_ttm,
    pl_eps_lyr, // 基本 EPS
    pl_sell_q,
    pl_sell_ttm,
    pl_sell_lyr, // 销售费用
    pl_admin_q,
    pl_admin_ttm,
    pl_admin_lyr, // 管理费用
    pl_rd_q,
    pl_rd_ttm,
    pl_rd_lyr, // 研发费用
    pl_finexp_q,
    pl_finexp_ttm,
    pl_finexp_lyr, // 财务费用
    pl_levy_q,
    pl_levy_ttm,
    pl_levy_lyr, // 税金及附加
    pl_impair_q,
    pl_impair_ttm,
    pl_impair_lyr, // 减值损失 (资产 + 信用; 损失为正)
    pl_invest_q,
    pl_invest_ttm,
    pl_invest_lyr, // 投资收益
    pl_fv_q,
    pl_fv_ttm,
    pl_fv_lyr, // 公允价值变动收益
    pl_oinc_q,
    pl_oinc_ttm,
    pl_oinc_lyr, // 其他收益 (政府补助等)
    pl_nonop_q,
    pl_nonop_ttm,
    pl_nonop_lyr, // 营业外收支净额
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
    cf_ocf_q,
    cf_ocf_ttm,
    cf_ocf_lyr, // 经营
    cf_icf_q,
    cf_icf_ttm,
    cf_icf_lyr, // 投资
    cf_fin_q,
    cf_fin_ttm,
    cf_fin_lyr, // 筹资 (fin = financing; 不叫 fcf, 免与 free cash flow 混淆)
    cf_net_q,
    cf_net_ttm,
    cf_net_lyr, // 现金净增加
    cf_capex_q,
    cf_capex_ttm,
    cf_capex_lyr, // 购建长期资产支付
    cf_div_q,
    cf_div_ttm,
    cf_div_lyr, // 分配股利利息支付
    cf_da_q,
    cf_da_ttm,
    cf_da_lyr, // 折旧摊销
    cf_sales_q,
    cf_sales_ttm,
    cf_sales_lyr, // 销售商品提供劳务收到的现金
    cf_goods_q,
    cf_goods_ttm,
    cf_goods_lyr, // 购买商品接受劳务支付的现金
    cf_emp_q,
    cf_emp_ttm,
    cf_emp_lyr, // 支付给职工的现金
    cf_inv_paid_q,
    cf_inv_paid_ttm,
    cf_inv_paid_lyr, // 投资支付的现金
    cf_acq_q,
    cf_acq_ttm,
    cf_acq_lyr, // 取得子公司及其他营业单位支付的现金净额
    cf_disp_q,
    cf_disp_ttm,
    cf_disp_lyr, // 处置固定 / 无形 / 长期资产收回的现金净额
    cf_equity_q,
    cf_equity_ttm,
    cf_equity_lyr, // 吸收投资收到的现金
    cf_borrow_q,
    cf_borrow_ttm,
    cf_borrow_lyr, // 取得借款收到的现金
    cf_repay_q,
    cf_repay_ttm,
    cf_repay_lyr, // 偿还债务支付的现金
    // ---- 单季同比 × {经营现金流} (fund/Data.hpp kQCf 序; 口径同利润表单季同比) ----
    cf_ocf_q_yoy,
    cf_ocf_q_sue,
    kCount
  };
  float y[kCount] = {};

  // global_id = 全局 A 轴下标 (fund::Panel 的行)
  Fund(const fund::Panel &panel, size_t global_id, const base::Ymd &date)
      : panel_(panel), date_(date), stream_(panel, global_id) {}

  // 资产态 (fund::Panel 全史判定一次, 判据见 fund/State.hpp State::live; 行情派生截面 / all 池成员 (Panel::live) / 选股表切片全读这一份)
  //   活跃 = 在市 (已上市 ∧ 未退市 ∧ 非停牌) ∧ 申万一级行业已知 (含北交所 / 次新)

  // onSettle (收盘后): 状态机推进到次日 d+1, 写 y → 发布 = L_1day 行 D
  void compute() {
    const int d = today();
    stream_.advance_to(d + 1, y);
    at_ = d + 1;
  }

  // 盘前承接: 输出口须是当日盘前态 (状态 d). 前一回测日已推到 d → 无事; 区间首日 / 日期轴跳日 → 推进到 d 补发布一次
  void carry() {
    const int d = today();
    if (at_ == d)
      return;
    stream_.advance_to(d, y);
    at_ = d;
  }

  // 续算点: 只存 at_ (y / 输出口由 Node 存, 次日 carry 照旧无事); stream_ 不存 —— advance_to 按 D 轴日逐步推进, 只依赖日下标,
  // 读回后下一次推进从头重推, 与逐日推进同值
  template <class Ar>
  void snap(Ar &ar) { ar(at_); }

private:
  int today() const {
    const int d = panel_.date_index(date_);
    assert(d >= 0 && "回测日不在基本面交易日历里");
    return d;
  }

  const fund::Panel &panel_; // DAG_Root::fund_panel (只读共享数据源)
  const base::Ymd &date_;    // DAG_Root::date_ (begin_day 设置)
  fund::Stream stream_;      // 本资产的日频状态机
  int at_ = -1;              // y / 输出口对应的 D 轴日
};

} // namespace features::node
