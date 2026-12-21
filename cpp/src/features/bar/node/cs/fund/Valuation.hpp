#pragma once

// =============================================================================
// Valuation (CS) - 实时估值的截面列 (源 = Valuation 节点同层列: L_5min 原生, L_30min / L_1day 为该层节拍取值)
// =============================================================================
//   ep_ttm_cs / bp_mrq_cs / sp_ttm_cs / cp_ttm_cs / ep_lyr_cs / ep_ded_ttm_cs / ebit_ev_ttm_cs
//     = pct_rank(z(neutralize(winsor_q(1/pe|pb|ps|pcf|pe_lyr|pe_ded|ev_ebit))))                       收益率口径 + 行业/市值中性化 (Reciprocal + NeutralRank)
//   mcap_cs / fmcap_cs                            = pct_rank(z(winsor_mad(mcap|fmcap)))                  市值因子 (WinsorRank)
//   命名: <TS 源列去 p→倒数口径>_<期>_cs; 粗层列带 _30min / _day 后缀 (同 TS 源列); 方法见 method/Cs.hpp
// =============================================================================

// ---- 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 features/schema/Schema.hpp) ----
#define CS_VAL_ROWS(X, CAT1, sfx, en, cn, LVL)                                                                                                                                                                                                                \
  X(ep_ttm_cs##sfx, CAT1, AUTO, "Neutral EP TTM" en, "中性EP" cn, "pct_rank(z(neutralize(winsor_q(1/pe_ttm))))", R"(\mathrm{pctl}(z(\mathrm{neu}(1/\mathrm{pe}))))", CS(bar, LVL, pe_ttm##sfx, Reciprocal, NeutralRank))                                      \
  X(bp_mrq_cs##sfx, CAT1, AUTO, "Neutral BP MRQ" en, "中性BP" cn, "pct_rank(z(neutralize(winsor_q(1/pb_mrq))))", R"(\mathrm{pctl}(z(\mathrm{neu}(1/\mathrm{pb}))))", CS(bar, LVL, pb_mrq##sfx, Reciprocal, NeutralRank))                                      \
  X(sp_ttm_cs##sfx, CAT1, AUTO, "Neutral SP TTM" en, "中性SP" cn, "pct_rank(z(neutralize(winsor_q(1/ps_ttm))))", R"(\mathrm{pctl}(z(\mathrm{neu}(1/\mathrm{ps}))))", CS(bar, LVL, ps_ttm##sfx, Reciprocal, NeutralRank))                                      \
  X(cp_ttm_cs##sfx, CAT1, AUTO, "Neutral CP TTM" en, "中性CP" cn, "pct_rank(z(neutralize(winsor_q(1/pcf_ttm))))", R"(\mathrm{pctl}(z(\mathrm{neu}(1/\mathrm{pcf}))))", CS(bar, LVL, pcf_ttm##sfx, Reciprocal, NeutralRank))                                   \
  X(ep_lyr_cs##sfx, CAT1, AUTO, "Neutral EP LYR" en, "中性静态EP" cn, "pct_rank(z(neutralize(winsor_q(1/pe_lyr))))", R"(\mathrm{pctl}(z(\mathrm{neu}(1/\mathrm{pe}^{LYR}))))", CS(bar, LVL, pe_lyr##sfx, Reciprocal, NeutralRank))                            \
  X(ep_ded_ttm_cs##sfx, CAT1, AUTO, "Neutral Deducted EP TTM" en, "中性扣非EP" cn, "pct_rank(z(neutralize(winsor_q(1/pe_ded_ttm))))", R"(\mathrm{pctl}(z(\mathrm{neu}(1/\mathrm{pe}^{ded}))))", CS(bar, LVL, pe_ded_ttm##sfx, Reciprocal, NeutralRank))       \
  X(ebit_ev_ttm_cs##sfx, CAT1, AUTO, "Neutral EBIT/EV TTM" en, "中性EBIT/EV" cn, "pct_rank(z(neutralize(winsor_q(1/ev_ebit_ttm))))", R"(\mathrm{pctl}(z(\mathrm{neu}(\mathrm{EBIT}/\mathrm{EV}))))", CS(bar, LVL, ev_ebit_ttm##sfx, Reciprocal, NeutralRank)) \
  X(mcap_cs##sfx, CAT1, AUTO, "Market Cap Factor" en, "总市值因子" cn, "pct_rank(z(winsor_mad(mcap)))", R"(\mathrm{pctl}(z(\mathrm{w}(\mathrm{mcap}))))", CS(bar, LVL, mcap##sfx, None, WinsorRank))                                                          \
  X(fmcap_cs##sfx, CAT1, AUTO, "Float Market Cap Factor" en, "流通市值因子" cn, "pct_rank(z(winsor_mad(fmcap)))", R"(\mathrm{pctl}(z(\mathrm{w}(\mathrm{fmcap}))))", CS(bar, LVL, fmcap##sfx, None, WinsorRank))

#define FIELDS_L_5min_CsValuation(X, CAT1) CS_VAL_ROWS(X, CAT1, , "", "", L_5min)
#define FIELDS_L_30min_CsValuation(X, CAT1) CS_VAL_ROWS(X, CAT1, _30min, " (30min)", "(30分钟)", L_30min)
#define FIELDS_L_1day_CsValuation(X, CAT1) CS_VAL_ROWS(X, CAT1, _day, " (day)", "(日)", L_1day)
