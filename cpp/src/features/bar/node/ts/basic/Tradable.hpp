#pragma once

// =============================================================================
// Tradable - 可成交标记 (compute=onMinute; Bar 档 bar1m): 行末那一刻能否买入 / 卖出
// =============================================================================
//   bar1m 无盘口, 封板用整分钟价判: 最近一个有成交分钟 low ≥ P_up − ε → 封涨停, 买不进; high ≤ P_dn + ε → 封跌停, 卖不出.
//   无成交分钟延续上一有成交分钟的状态; 当日首笔成交前 (含全日停牌) 两者皆 0.
//   无涨跌幅限制 (涨跌停价 NaN): 比较恒 false → 可成交.
//   各层行取本层行末分钟的值 (本层节拍取输出口最新值); L_1day 行 = 收盘竞价分钟.
//   LabelBar 的分钟价点直接读本节点 y (标签里的可成交性同源; 开盘 / 收盘价点另按单一价撮合判, 见 LabelHold::auction_price).
// =============================================================================

#include "features/schema/Input.hpp"

namespace features::node {

class Tradable {
public:
  enum Out : size_t { can_buy,
                      can_sell,
                      kCount };
  float y[kCount] = {};

  Tradable(const MinuteData &md, const Port &lim_up, const Port &lim_dn) : md_(md), lim_up_(lim_up), lim_dn_(lim_dn) {}

  inline void compute() {
    if (md_.traded()) {
      y[can_buy] = md_.low >= lim_up_ - kPriceEps ? 0.0f : 1.0f;
      y[can_sell] = md_.high <= lim_dn_ + kPriceEps ? 0.0f : 1.0f;
    }
  }

  inline void reset() {
    for (float &v : y)
      v = 0.0f;
  }

private:
  const MinuteData &md_;
  const Port &lim_up_, &lim_dn_; // Fund 日频口 (盘中 = 当日适用)
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 features/schema/Schema.hpp) ----
#define NODE_Tradable(N) N(Tradable, (Tradable), (minute_data, Fund.out(Fund.lim_up), Fund.out(Fund.lim_dn)), onMinute)

// 列名带层后缀 (_<n>min / _day)
#define BAR_TRADABLE(X, CAT1, sfx, cn)                                                                                                                                                                                                   \
  X(can_buy_##sfx, CAT1, AUTO, "Can Buy (" #sfx ")", cn "可买", "行末可买入=1: 最近有成交分钟未封涨停 (low < 涨停价); 当日尚无成交=0", R"(\mathbf{1}[P^{\mathrm{low}}_{\tau} < P^{up}_{D} - \varepsilon])", TS(Tradable, can_buy, None)) \
  X(can_sell_##sfx, CAT1, AUTO, "Can Sell (" #sfx ")", cn "可卖", "行末可卖出=1: 最近有成交分钟未封跌停 (high > 跌停价); 当日尚无成交=0", R"(\mathbf{1}[P^{\mathrm{high}}_{\tau} > P^{dn}_{D} + \varepsilon])", TS(Tradable, can_sell, None))
#define FIELDS_L_5min_Tradable(X, CAT1) BAR_TRADABLE(X, CAT1, 5min, "5分钟")
#define FIELDS_L_15min_Tradable(X, CAT1) BAR_TRADABLE(X, CAT1, 15min, "15分钟")
#define FIELDS_L_30min_Tradable(X, CAT1) BAR_TRADABLE(X, CAT1, 30min, "30分钟")
#define FIELDS_L_60min_Tradable(X, CAT1) BAR_TRADABLE(X, CAT1, 60min, "60分钟")
#define FIELDS_L_1day_Tradable(X, CAT1) BAR_TRADABLE(X, CAT1, day, "日")

} // namespace features::node
