#pragma once
#include "data/tape.hpp"
#include <cmath>
#include <vector>

inline constexpr const char *names[] = {
    "depth_cap",    "bid_cap",    "ask_cap",        "depth_turn",     "bid_turn",      "ask_turn",   "depth_yuan",
    "stock_cap",    "stock_turn", "spread",         "wide",           "thin_bid",      "thin_ask",   "vacuum",
    "imb",          "imb1",       "slope",          "breadth",        "cash_imb",      "front",      "pressure",
    "tail",         "bid_wall",   "ask_wall",       "locked",         "lock_skew",     "bid_flux",   "ask_flux",
    "refill",       "flow",       "flow_eq",        "flow_breadth",   "add",           "pull",       "supply",
    "cancel_ratio", "buy_drain",  "sell_drain",     "sweep",          "absorb",        "trade_cap",  "cum_cap",
    "active",       "spread_imb", "thin_flow",      "small_large",    "dispersion",    "up",         "ret",
    "day_ret",      "vol",        "bid_qty",        "ask_qty",        "depth_qty",     "basket_cap", "basket_turn",
    "basket_qty",   "basket_imb", "same_stock_qty", "same_stock_bid", "same_stock_ask"};
constexpr int K = std::size(names);
constexpr int hold = 30;
constexpr int min_quotes = 380;
// Same continuous session, with no fill at the 11:30 break.
constexpr bool eligible(int m, int lag) {
  return m + lag + hold < M && clock_min(m + lag + hold) - clock_min(m) == lag + hold && m + lag + hold != 119;
}
struct Label {
  double target{}, gross{}, filled{}, stuckLong{}, stuckShort{};
};
struct Row {
  float x[K];
  int quotes;
  Label y[2];
};
struct Day {
  int date, prev;
  Row row[M];
};
inline fs::path panel_path(int date) { return fs::path("cache") / "panel" / (std::to_string(date) + ".bin"); }
