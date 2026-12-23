#pragma once
#include "data/panel.hpp"

namespace cohorts {
constexpr const char *diffusion[] = {
    "thin40",       "thin70",      "sell2",          "sell4",       "thin_hit",
    "thin_quiet",   "crowd",       "severe",         "entrant",     "cured",
    "contagion",    "survival",    "new_sellers",    "unwind",      "stuck",
    "weak_small50", "weak_middle", "weak_large100",  "size_lead",   "catch_up",
    "sectors_hit",  "sector_max",  "industry_spill", "stress_sd",   "sell_concentration",
    "depleted",     "escaped",     "refill",         "impact_tail", "depth_decay",
    "cascade",      "seller_fade", "broad_loss",     "no_bid"};
constexpr const char *chips[] = {"profit",      "profit3",       "profit10",      "loss5",        "at_cost",
                                 "cost_gap",    "cost_spread",   "fresh",         "profit_fresh", "profit_slow",
                                 "profit_fast", "profit_float",  "retail_up",     "high_turn",    "profit_breadth",
                                 "underwater",  "day_winners",   "high_retrace",  "new_profit",   "new_loss",
                                 "yday_profit", "trapped_above", "support_below", "old_profit"};
constexpr const char *pressure[] = {
    "profit_sold",       "profit3_sold",     "profit10_sold", "loss_sold",     "at_cost_sold",
    "fresh_sold",        "profit_skew",      "panic_skew",    "active_profit", "active_loss",
    "unrealized",        "exhausted",        "profit_thin",   "loss_thin",     "profit_pull",
    "loss_pull",         "profit_defense",   "loss_defense",  "winner_sell",   "winner_fade",
    "stale_exit",        "profit_hit",       "panic_hit",     "retail_exit",   "high_turn_exit",
    "fresh_profit_sold", "breakeven_exit",   "supply_depth",  "profit_slip",   "profit_resist",
    "locked_profit",     "late_exit",        "supply_sold",   "profit_escape", "profit_reserve",
    "prior_winner_sold", "prior_loser_sold", "gain_realized", "loss_realized", "small_profit_sell"};
constexpr int D = std::size(diffusion), C = std::size(chips), P = std::size(pressure);
using Features = std::array<float, D + C + P>;
struct Frame {
  Stamp stamp;
  int coverage[M], matched[M], priced[M];
  Features x[M];
};
inline fs::path path(int date) { return fs::path("cache/cohorts") / (std::to_string(date) + ".bin"); }
} // namespace cohorts
