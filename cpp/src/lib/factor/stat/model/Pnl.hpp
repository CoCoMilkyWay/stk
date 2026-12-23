#pragma once

#include "lib/factor/stat/model/Result.hpp"
#include "lib/rule/Fee.hpp"

namespace factor::stat {

// ---- 派生量 (三级 HoldStat × 一本的已实现量; 流水已实现: 逐日 ÷ h̄ 记建仓日, 与 Realize 同约; 口径段与费率现选) ----
//   本 = 毛 + 流水: 多空本 (毛 ls_period, 流水 = 两端均) ⇄ 缓冲本 (毛 per_period(该本收益和), 流水 = 该本), 账目同一式 pnl
// 已实现的量 x (全期之和) 折成每期 (一批) 均值, 与 ls_period 同分母 n_all
inline double per_period(const HoldStat &s, double x) { return s.n_all > 0 ? x * s.hd().span() / static_cast<double>(s.n_all) : 0.0; }
// 一本的每期账目: 毛 / 成本 (两侧量 × 费率, 口径段 a) / 两侧量 + 每年满仓轮数 ppy (= span_per_year); 年化 = 每期 × ppy (净 ann ⇄ 买量 turn = 年换手)
struct Pnl {
  double gross = 0.0, cost = 0.0, buy = 0.0, sell = 0.0, ppy = 0.0;
  double net() const { return gross - cost; }
  double ann() const { return net() * ppy; }
  double turn() const { return buy * ppy; }
};
inline Pnl pnl(const HoldStat &s, double gross, const rule::TurnFlow &f, rule::AmountId a, const rule::Fee &fee) {
  return {gross, per_period(s, fee.cost(f, a)), per_period(s, f.volume(rule::kBuy)), per_period(s, f.volume(rule::kSell)), span_per_year(s)};
}
// 年化换手 (倍/年, 单边, 每本资金 1; 不涉费率的读者用) = 每期买量 × 每年满仓轮数 (与 Pnl::turn 同式)
inline double turn_ann(const HoldStat &s, const rule::TurnFlow &f) { return per_period(s, f.volume(rule::kBuy)) * span_per_year(s); }

} // namespace factor::stat
