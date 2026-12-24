#pragma once

#include "alpha/engine/factors/model/Level.hpp"
#include "alpha/engine/portfolios/ledger/Ledger.hpp"
#include "market/engine/quote/base/Quote.hpp"
#include <algorithm>
#include <cassert>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace alpha::app {

using factor::stat::LedgerColumn;

// ---- 账与结果 (账列与核 Ledger 见 alpha/engine/portfolios/ledger/Ledger.hpp) ----
struct PortfolioLedger : portfolios::Ledger {
  std::vector<base::Ymd> dates;
  factors::FactorLevelId lv = 0;
  rule::AmountId amount = rule::kAmt5w;
  std::vector<uint32_t> keys;
  std::string error;
  size_t bytes() const { return Ledger::bytes() + dates.size() * sizeof(base::Ymd) + keys.size() * sizeof(uint32_t); }
  size_t lines() const { return keys.size(); }
  size_t line_of(uint32_t key) const {
    const auto it = std::lower_bound(keys.begin(), keys.end(), key);
    return it != keys.end() && *it == key ? static_cast<size_t>(it - keys.begin()) : lines();
  }
  LedgerColumn flow_of(int f, size_t line) const {
    assert(line < lines());
    return flow[f].n ? flow[f].column(line) : LedgerColumn{};
  }
  LedgerColumn val_of(size_t line, int m, bool other = false) const { // other = 另一种权重 (Profile::alt; 只篮子账有)
    const factor::stat::LedgerLines &x = other ? pf.alt[m] : pf.val[m];
    assert(line < lines() && x.n);
    return x.column(line);
  }
  LedgerColumn cap_of(size_t line) const {
    assert(line < lines() && pf.cap.n);
    return pf.cap.column(line);
  }
  LedgerColumn bal_of(size_t line, int j) const { // j = 两融口 − kValRz
    assert(line < lines() && pf.bal[j].n);
    return pf.bal[j].column(line);
  }
};

struct PortfolioResult {
  std::map<std::string, std::shared_ptr<const PortfolioLedger>> factors;
  market::quote::PerMarket<std::shared_ptr<const PortfolioLedger>> quotes;
};

} // namespace alpha::app
