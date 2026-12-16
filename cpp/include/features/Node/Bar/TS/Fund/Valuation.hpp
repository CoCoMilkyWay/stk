#pragma once

// =============================================================================
// Valuation - 实时估值: 5 分钟箱末最新价 (Kline5min.close) × 当日基本面 (Fund 节点输出口, PIT 预计算, 缺失=NaN)
// =============================================================================
//   落 L_5min (不落 L_1min: 逐分钟代价太大); 市值与七估值另落 L_30min / L_1day (同一输出口在 30 分钟箱末 / 收盘节拍的值, 列名带层后缀);
//   触板 / 低价标记只落 L_5min (粗层有 can_buy / can_sell_<层>); 更粗层截面 / 日频节点经 as-of / 输出口读它 (L_1day 读到收盘箱值)
//   mcap    = P_t × S_total   (亿元)       fmcap   = P_t × S_float   (亿元)
//   pe_ttm  = mcap / NP_ttm                pb_mrq  = mcap / EQ_mrq
//   ps_ttm  = mcap / REV_ttm               pcf_ttm = mcap / CF_ttm
//   pe_lyr  = mcap / NP_lyr (静态)         pe_ded_ttm = mcap / NPD_ttm (扣非)
//   ev_ebit_ttm = (mcap + net_debt) / EBIT_ttm,  net_debt = 有息负债 + 少数股东权益 − 货币资金 (Fund MRQ)
//   is_limit_up = 1[P_t ≥ P_up - kPxEps]  is_limit_dn = 1[P_t ≤ P_dn + kPxEps]   (容差见 DataDefine.hpp)
//   is_low_px   = 1[P_t < 1]
//
// 【fast-math 契约】
//   本 TU 走 -ffast-math, 不做 isnan/isfinite: 缺失 (NaN) 靠硬件算术透传
//   (NaN 参与 ± × ÷ 仍是 NaN); 比较遇 NaN 恒 false → 标记列自然落 0
//   (无涨跌停限制 → 未触板).
//   sat: 比率极值 (分母趋零 → 超 fp16 上限) 与 NaN 一样比较 false → NaN.
// =============================================================================

#include "features/DataDefine.hpp"

#include <limits>

class Valuation {
public:
  enum Out : size_t { mcap,
                      fmcap,
                      pe_ttm,
                      pb_mrq,
                      ps_ttm,
                      pcf_ttm,
                      pe_lyr,
                      pe_ded_ttm,
                      ev_ebit_ttm,
                      is_limit_up,
                      is_limit_dn,
                      is_low_px,
                      kCount };
  float y[kCount] = {};

  // 只接用到的 Fund 口: 依赖表按口解析 → 估值列无字段级依赖
  Valuation(const Port &close,
            const Port &total_shares, const Port &float_shares,
            const Port &net_profit_ttm, const Port &equity_mrq,
            const Port &revenue_ttm, const Port &cffoa_ttm,
            const Port &np_lyr, const Port &npd_ttm,
            const Port &net_debt, const Port &ebit_ttm,
            const Port &lim_up, const Port &lim_dn)
      : close_(close),
        total_shares_(total_shares), float_shares_(float_shares),
        net_profit_ttm_(net_profit_ttm), equity_mrq_(equity_mrq),
        revenue_ttm_(revenue_ttm), cffoa_ttm_(cffoa_ttm),
        np_lyr_(np_lyr), npd_ttm_(npd_ttm),
        net_debt_(net_debt), ebit_ttm_(ebit_ttm),
        lim_up_(lim_up), lim_dn_(lim_dn) {}

  void compute() {
    const float close = close_; // [元] Kline5min.close (无成交箱的携带 / 前收兜底在 Kline)

    const float mc = close * total_shares_; // [亿元]
    y[mcap] = sat(mc);
    y[fmcap] = sat(close * float_shares_);
    y[pe_ttm] = sat(mc / net_profit_ttm_);
    y[pb_mrq] = sat(mc / equity_mrq_);
    y[ps_ttm] = sat(mc / revenue_ttm_);
    y[pcf_ttm] = sat(mc / cffoa_ttm_);
    y[pe_lyr] = sat(mc / np_lyr_);
    y[pe_ded_ttm] = sat(mc / npd_ttm_);
    y[ev_ebit_ttm] = sat((mc + net_debt_) / ebit_ttm_);
    y[is_limit_up] = (close >= lim_up_ - kPxEps) ? 1.0f : 0.0f;
    y[is_limit_dn] = (close <= lim_dn_ + kPxEps) ? 1.0f : 0.0f;
    y[is_low_px] = (close < 1.0f) ? 1.0f : 0.0f;
  }

private:
  // Float16 饱和: 存不下的极值 → NaN (NaN 输入同样落到 NaN 分支)
  static float sat(float v) {
    constexpr float kFp16Max = 65504.0f;
    return (v > -kFp16Max && v < kFp16Max)
               ? v
               : std::numeric_limits<float>::quiet_NaN();
  }

  const Port &close_; // Kline5min.close (同域 on5Min, 拓扑序在前, 即本箱值)
  // Fund 节点输出口 (同上)
  const Port &total_shares_, &float_shares_;
  const Port &net_profit_ttm_, &equity_mrq_, &revenue_ttm_, &cffoa_ttm_;
  const Port &np_lyr_, &npd_ttm_, &net_debt_, &ebit_ttm_;
  const Port &lim_up_, &lim_dn_;
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 FeaturesDefine.hpp) ----
#define NODE_Valuation(N) N(Valuation, (Valuation), (Kline5min.out(Kline5min.close), Fund.out(Fund.total_shares), Fund.out(Fund.float_shares), Fund.out(Fund.net_profit_ttm), Fund.out(Fund.equity_mrq), Fund.out(Fund.revenue_ttm), Fund.out(Fund.cffoa_ttm), Fund.out(Fund.pl_npp_lyr), Fund.out(Fund.pl_npd_ttm), Fund.out(Fund.net_debt), Fund.out(Fund.pl_ebit_ttm), Fund.out(Fund.lim_up), Fund.out(Fund.lim_dn)), on5Min)

// 市值与七估值: 原生层 L_5min 列名不带后缀, 粗层带 _30min / _day (同 Kline 的层后缀约定)
#define VAL_ROWS(X, CAT1, sfx, en, cn, at)                                                                                                                                                                              \
  X(mcap##sfx, CAT1, AUTO, "Market Cap RT" en, "实时总市值" cn, at "价×总股本(亿元,不复权真市值)", R"(\frac{P_t \cdot S^{total}_{D}}{10^{8}})", TS(Valuation, mcap, None))                                              \
  X(fmcap##sfx, CAT1, AUTO, "Float Market Cap RT" en, "实时流通市值" cn, at "价×A股流通股本(亿元)", R"(\frac{P_t \cdot S^{float}_{D}}{10^{8}})", TS(Valuation, fmcap, None))                                            \
  X(pe_ttm##sfx, CAT1, AUTO, "PE TTM RT" en, "实时市盈率TTM" cn, at "市值/归母净利TTM(亏损→负PE保留,分母0→NaN)", R"(\frac{P_t S^{total}_{D}}{NP^{TTM}_{D}})", TS(Valuation, pe_ttm, None))                              \
  X(pb_mrq##sfx, CAT1, AUTO, "PB MRQ RT" en, "实时市净率MRQ" cn, at "市值/归母普通股权益MRQ(扣其他权益工具; 负权益→负PB保留,分母0→NaN)", R"(\frac{P_t S^{total}_{D}}{EQ^{MRQ}_{D}})", TS(Valuation, pb_mrq, None))      \
  X(ps_ttm##sfx, CAT1, AUTO, "PS TTM RT" en, "实时市销率TTM" cn, at "市值/营业总收入TTM(营收≤0为脏值→NaN)", R"(\frac{P_t S^{total}_{D}}{REV^{TTM}_{D}})", TS(Valuation, ps_ttm, None))                                  \
  X(pcf_ttm##sfx, CAT1, AUTO, "PCF TTM RT" en, "实时市现率TTM" cn, at "市值/经营现金流TTM(烧钱→负PCF保留,分母0→NaN)", R"(\frac{P_t S^{total}_{D}}{CFO^{TTM}_{D}})", TS(Valuation, pcf_ttm, None))                       \
  X(pe_lyr##sfx, CAT1, AUTO, "PE LYR RT" en, "实时静态市盈率" cn, at "市值/上年年报归母净利(亏损→负PE保留,分母0→NaN)", R"(\frac{P_t S^{total}_{D}}{NP^{LYR}_{D}})", TS(Valuation, pe_lyr, None))                        \
  X(pe_ded_ttm##sfx, CAT1, AUTO, "PE Deducted TTM RT" en, "实时扣非市盈率TTM" cn, at "市值/扣非归母净利TTM(亏损→负PE保留,分母0→NaN)", R"(\frac{P_t S^{total}_{D}}{NP^{ded,TTM}_{D}})", TS(Valuation, pe_ded_ttm, None)) \
  X(ev_ebit_ttm##sfx, CAT1, AUTO, "EV/EBIT TTM RT" en, "实时EV/EBIT" cn, at "(市值+有息负债+少数股东权益-货币资金)/息税前利润TTM(分母0→NaN)", R"(\frac{P_t S^{total}_{D} + ND_{D}}{EBIT^{TTM}_{D}})", TS(Valuation, ev_ebit_ttm, None))

#define FIELDS_L_30min_Valuation(X, CAT1) VAL_ROWS(X, CAT1, _30min, " (30min)", "(30分钟)", "30分钟箱末")
#define FIELDS_L_1day_Valuation(X, CAT1) VAL_ROWS(X, CAT1, _day, " (day)", "(日)", "收盘")

#define FIELDS_L_5min_Valuation(X, CAT1)                                                                                                                                         \
  VAL_ROWS(X, CAT1, , "", "", "5分钟箱末")                                                                                                                                       \
  X(is_limit_up, CAT1, AUTO, "Limit Up RT", "实时涨停标记", "5分钟箱末价触及当日涨停价", R"(\mathbf{1}[P_t \geq P^{up}_{D} - \varepsilon])", TS(Valuation, is_limit_up, None))   \
  X(is_limit_dn, CAT1, AUTO, "Limit Down RT", "实时跌停标记", "5分钟箱末价触及当日跌停价", R"(\mathbf{1}[P_t \leq P^{dn}_{D} + \varepsilon])", TS(Valuation, is_limit_dn, None)) \
  X(is_low_px, CAT1, AUTO, "Low Price RT", "实时低价标记", "5分钟箱末价 < 1元(面值退市风险)", R"(\mathbf{1}[P_t < 1])", TS(Valuation, is_low_px, None))
