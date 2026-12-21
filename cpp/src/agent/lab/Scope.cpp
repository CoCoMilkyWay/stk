#include "agent/lab/Scope.hpp"
#include "agent/core/Text.hpp"

#include "alpha/factors/Table.hpp"
#include "lib/factor/expr/Expr.hpp"

#include <algorithm>
#include <cassert>
#include <string_view>
#include <vector>

namespace agent {

static_assert(kEvalYears == alpha::factors::kEvalYears);

namespace fx = factor::expr;

namespace {

alpha::factors::FactorLevelId level_id(int level) {
  assert(level >= 0 && static_cast<size_t>(level) < alpha::factors::kFactorLevelCount);
  return static_cast<alpha::factors::FactorLevelId>(level);
}

} // namespace

// ============================================================================
// Opened: 作用域在该层开放的叶与算子
// ============================================================================
Src src_of(const alpha::factors::FeatureCol &c) { return c.tier == features::TierId::Lob ? Src::Lob : Src::Bar; }

Opened Opened::of(const alpha::factors::FeatureTable &ft, const Scope &sc, bool has_lob) {
  Opened o{.lob_open = sc.lob, .has_lob = has_lob};
  const Open &pick = sc.leaves_of(alpha::factors::factor_level(ft.lv).name);
  o.leaves.assign(ft.x.leaves.size(), 0);
  for (size_t i = 0; i < ft.x.leaves.size(); ++i) {
    const alpha::factors::FeatureCol &l = ft.x.leaves[i];
    if (l.allowed && sc.has(src_of(l)) && (src_of(l) != Src::Lob || has_lob) && pick.has(l.code))
      o.leaves[i] = 1;
  }
  o.ops.assign(std::size(fx::kOps), 0);
  for (size_t i = 0; i < std::size(fx::kOps); ++i)
    o.ops[i] = sc.ops.has(fx::kOps[i].name) && !fx::layer_ok(fx::kOps[i], ft.seg); // 本层退化的算子不开放
  return o;
}

bool Opened::has(const alpha::factors::FeatureTable &ft, const fx::Node &n) const {
  if (n.target)
    return true;
  return n.op >= 0 ? ops[static_cast<size_t>(n.op)] != 0 : leaves[ft.x.index.at(n.feature)] != 0;
}

bool Opened::all_open(const alpha::factors::FeatureTable &ft, const fx::Expr &e) const {
  return std::ranges::all_of(e.nodes, [&](const fx::Node &n) { return has(ft, n); });
}

std::string Opened::closed_err(const alpha::factors::FeatureTable &ft, const fx::Expr &e) const {
  std::vector<std::string_view> seen;
  std::string ls, os;
  for (const fx::Node &x : e.nodes) {
    if (has(ft, x))
      continue;
    const std::string_view name = x.op >= 0 ? std::string_view(fx::kOps[x.op].name) : std::string_view(x.feature);
    if (std::ranges::contains(seen, name))
      continue;
    seen.push_back(name);
    if (x.op >= 0) {
      os += (os.empty() ? "" : ", ") + std::string(name);
    } else {
      const Src s = src_of(*ft.x.find(name));
      const char *why = s != Src::Lob ? "" : !has_lob ? " (lob 特征库在本层未建或无落盘)"
                                         : !lob_open  ? " (lob 来源未开放)"
                                                      : "";
      ls += (ls.empty() ? "" : ", ") + std::string(name) + why;
    }
  }
  if (ls.empty() && os.empty())
    return {};
  return "用了本会话未开放的" + (ls.empty() ? "" : " 叶: " + ls + ";") + (os.empty() ? "" : " 算子: " + os + ";") + " 只能用系统提示特征表与算子表里列的";
}

// ============================================================================
// 层与持有期的成文
// ============================================================================
std::string hold_cell(rule::HoldId h, int seg) {
  switch (hold_kind(h)) {
  case rule::HoldKind::Close:
    return "close (至当日收盘)";
  case rule::HoldKind::Open:
    return hold_name(h) + " (至次日开盘)";
  default:
    return hold_name(h) + " (" + std::to_string(hold_on(h, factor::geo_of(seg)).h) + " 行)";
  }
}

std::string hold_where(rule::HoldId h, int seg) {
  const int r = hold_on(h, factor::geo_of(seg)).h;
  switch (hold_kind(h)) {
  case rule::HoldKind::Close:
    return "close (当日收盘撮合平)";
  case rule::HoldKind::Open:
    return hold_name(h) + " (" + std::to_string(hold_n(h)) + " 日后开盘撮合平)";
  case rule::HoldKind::Same:
    return hold_name(h) + " (" + std::to_string(r) + " 行, " + std::to_string(hold_n(h)) + " 日后同一行平)";
  case rule::HoldKind::Min:
    break;
  }
  return hold_name(h) + " (" + std::to_string(r) + " 行后同价点平)";
}

std::string rows_of(const std::string &level, int seg, int open) {
  return level + " 层, " + (seg == 1 ? std::string("每天 1 行 (收盘)") : "竞价 " + std::to_string(open) + " + 连续 " + std::to_string(seg - open));
}

// ============================================================================
// 作用域的成文与落盘键
// ============================================================================
std::string Scope::label() const { return pool + " / " + alpha::factors::factor_level(level_id(level)).name + " / " + hold_name(hold); }
disk::Key Scope::key(bool test) const {
  return {.pool = pool, .level = alpha::factors::factor_level(level_id(level)).name, .hold = std::string(hold_token(hold)), .test = test};
}

} // namespace agent
