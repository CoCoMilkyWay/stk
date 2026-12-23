#include "alpha/engine/factors/model/Level.hpp"
#include "lib/base/time/Date.hpp"

namespace alpha::factors {

FactorLevelId factor_level_of(std::string_view name) {
  for (const FactorLevel &l : kFactorLevels)
    if (l.name == name)
      return l.id;
  assert(false && "name 不是因子层");
  __builtin_unreachable();
}

HoldPts hold_pts(rule::HoldId hold, FactorLevelId lv) {
  const FactorLevel &L = factor_level(lv);
  const bool at_close = close_entry(0, L.geo());
  const std::string price = "次分钟VWAP", close_price = "收盘撮合价", open_price = "开盘撮合价";
  const std::string at = at_close ? "C(T)" : "C(" + std::string(features::level_unit(L.level)) + ")";
  const HoldPoint open{at, at_close ? close_price : price};
  if (hold_kind(hold) == rule::HoldKind::Min)
    return {open, {at + "+" + std::to_string(hold_n(hold)) + "m", price}};
  if (hold_kind(hold) == rule::HoldKind::Close)
    return {open, {"C(T)", close_price}};
  const std::string n = std::to_string(hold_days(hold));
  if (hold_kind(hold) == rule::HoldKind::Open)
    return {open, {"O(T+" + n + ")", open_price}};
  return {open, at_close ? HoldPoint{"C(T+" + n + ")", close_price} : HoldPoint{at + "+" + n + "日 (同刻)", price}};
}

std::string hold_desc(rule::HoldId hold, FactorLevelId lv) {
  const HoldPts p = hold_pts(hold, lv);
  return "开仓: " + p.open.at + " @ " + p.open.price + ", 清仓: " + p.close.at + " @ " + p.close.price;
}

std::vector<std::string> row_clocks(FactorLevelId lv) {
  const rule::Geo g = factor_level(lv).geo();
  std::vector<std::string> out;
  for (int k = 0; k < g.S; ++k)
    out.push_back(base::hm(g.end_clock(k) / 60));
  return out;
}

} // namespace alpha::factors
