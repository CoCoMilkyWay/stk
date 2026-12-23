#pragma once

#include "alpha/engine/factors/model/Level.hpp"
#include "lib/factor/stat/model/Buffer.hpp"
#include <compare>
#include <cstdint>
#include <string>
#include <vector>

namespace alpha::portfolios {

// ---- 组合文件 (GUI 线程读写) ----
struct PortfolioEntry {
  std::string pool;
  factors::FactorLevelId lv = 0;
  std::string file;
  std::string expr; // 权重的具体规范串 (含方向)
  rule::HoldId hold = rule::kHoldT1;
  factor::stat::BufAt book; // 加入时取热力图的最优格; 组合账与实盘同一本, 不入 key (同一权重)
  std::string key() const { return pool + "|" + factors::factor_level(lv).name + "|" + file + "|" + expr + "|" + std::string(hold_token(hold)); }
  auto operator<=>(const PortfolioEntry &) const = default;
};
std::vector<std::string> list_portfolios();
uint64_t portfolio_gen();
std::vector<PortfolioEntry> load_portfolio(const std::string &name);
void save_portfolio(const std::string &name, const std::vector<PortfolioEntry> &es);
bool rename_portfolio(const std::string &from, const std::string &to);
void delete_portfolio(const std::string &name);

} // namespace alpha::portfolios
