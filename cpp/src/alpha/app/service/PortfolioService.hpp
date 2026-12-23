// PortfolioService — 因子组合回测与行情两侧 (篮子 + 个股) 账本:
//   纯计算核: eval_portfolio_group (同域因子共享森林, 各出条目缓冲本的多头账) ↔ eval_basket_ledgers (all 日层一趟出篮子账 + 个股账)
//   薄线程壳: PortfolioService (FactorWorker<PortfolioService, PortfolioRequest>): 内存留存 (Lru) → 盘上缓存 (run/features/<池>/<档>/cache/ledger/, 戳对得上即读, 见 .cpp) → 余下的才算, 算成即落盘;
//     重开程序 / 进程内重启后 NAV 的账线读盘即得 (库没续算、成本模型没重训时不重算); Recompute (reload) 不读盘
#pragma once

#include "alpha/app/service/FactorWorker.hpp"
#include "alpha/factors/Table.hpp"
#include "alpha/portfolios/Ledger.hpp"
#include "alpha/portfolios/Portfolio.hpp"
#include "lib/base/container/Lru.hpp"
#include "market/quote/base/Quote.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cassert>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace features {
struct Feature;
}
namespace state {
struct SharedData;
}

namespace alpha::app {

struct FactorTask {
  std::string key;
  std::shared_ptr<const factors::FactorScope> scope;
  features::LibMask libs = 0;
  factors::FactorRef f; // 调仓时刻 f.at = 条目 stat 的 (择时口径取 peak 的)
  rule::HoldId hold = rule::kHoldT1;
  factors::BufAt book;
  std::string sig() const {
    return key + (scope->gpu ? "|gpu|" : "|cpu|") + std::to_string(amount_wan(scope->cost.amount)) + "|" + std::to_string(std::bit_cast<uint64_t>(scope->cost.top)) +
           "|m" + std::to_string(book.r) + "n" + std::to_string(book.n) + "@" + std::to_string(f.at.r[hold]);
  }
};
inline constexpr factors::FactorLevelId kBasketLevel = factors::factor_level_of(features::L_1day);
struct BasketTask {
  factors::FactorScope scope;
  std::string sig() const;
};
struct PortfolioRequest {
  std::vector<FactorTask> factors;
  std::optional<BasketTask> baskets;
  bool reload = false;
  std::string sig() const;
};
void make_portfolio_req(const state::SharedData &data, std::vector<portfolios::PortfolioItem> &items, bool reload, bool gpu, PortfolioRequest &req);

// ---- 账与结果 (账列与核 Ledger 见 alpha/portfolios/Ledger.hpp) ----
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
  const float *ret_of(size_t line) const {
    assert(line < lines() && ret.n);
    return ret.at(static_cast<int>(line));
  }
  const float *flow_of(int f, size_t line) const { // 流水字段 f (没装 → nullptr)
    assert(line < lines());
    return flow[f].n ? flow[f].at(static_cast<int>(line)) : nullptr;
  }
  const float *val_of(size_t line, int m, bool other = false) const { // other = 另一种权重 (Profile::alt; 只篮子账有)
    const factors::LedgerLines &x = other ? pf.alt[m] : pf.val[m];
    assert(line < lines() && x.n);
    return x.at(static_cast<int>(line));
  }
  const float *cap_of(size_t line) const {
    assert(line < lines() && pf.cap.n);
    return pf.cap.at(static_cast<int>(line));
  }
  const float *bal_of(size_t line, int j) const { // j = 两融口 − kValRz
    assert(line < lines() && pf.bal[j].n);
    return pf.bal[j].at(static_cast<int>(line));
  }
};

struct PortfolioResult {
  std::map<std::string, std::shared_ptr<const PortfolioLedger>> factors;
  market::quote::PerMarket<std::shared_ptr<const PortfolioLedger>> quotes;
};

// 纯计算核: 同评估域因子共享一张森林 ↔ 行情两侧账一趟算出
factors::Rc eval_portfolio_group(std::span<const FactorTask *const> ts, factors::Lease &F,
                                 const std::function<void(size_t, std::shared_ptr<const PortfolioLedger>)> &on_book);
factors::Rc eval_basket_ledgers(const BasketTask &t, factors::Lease &F, market::quote::PerMarket<std::shared_ptr<const PortfolioLedger>> &out);

class PortfolioService : public FactorWorker<PortfolioService, PortfolioRequest> {
  friend base::Service<PortfolioService, PortfolioRequest>;

public:
  static constexpr const char *kName = "PortfolioWorker";
  PortfolioService() : FactorWorker(factors::Prio::Interactive) { start(); }
  ~PortfolioService() { stop(); }

  PortfolioResult res;
  uint64_t res_gen = 0;
  std::atomic<int> jobs_done{0}, jobs_total{0};

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  bool run(PortfolioRequest &req);
  template <class Set>
  void put(Set &&set);

  base::Lru<std::string, PortfolioLedger> cache_;
  std::string quotes_sig_;
};

} // namespace alpha::app
