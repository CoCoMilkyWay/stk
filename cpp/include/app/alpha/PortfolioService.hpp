// PortfolioService — 因子组合回测与行情两侧 (篮子 + 个股) 账本:
//   纯计算核: EvalPortfolioGroup (同域因子共享森林出 G20 多头账) ↔ EvalBasketLedgers (all 日层一趟出篮子账 + 个股账)
//   薄线程壳: PortfolioService (FactorWorker<PortfolioService, PortfolioRequest>): 内存留存 (Lru) → 盘上缓存 (<库>/cache/ledger/, 戳对得上即读, 见 .cpp) → 余下的才算, 算成即落盘;
//     重开程序 / 进程内重启后 NAV 的账线读盘即得 (库没续算、成本模型没重训时不重算); Recompute (reload) 不读盘
#pragma once

#include "alpha/engine/Ledger.hpp"
#include "alpha/engine/Table.hpp"
#include "app/alpha/Worker.hpp"
#include "base/Lru.hpp"
#include "factor/stat/Book.hpp" // Pnl
#include "factor/stat/Contract.hpp"
#include "market/quote/Quote.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

struct Feature;
namespace state {
struct SharedData;
}

namespace alpha::app {

// ---- 组合文件 (GUI 线程读写) ----
struct PortfolioEntry {
  std::string pool;
  engine::FactorLevelId lv = 0;
  std::string file;
  std::string expr; // 权重的具体规范串 (含方向)
  rule::HoldId hold = rule::kHoldT1;
  int m = 0, n = 0; // 实盘调仓缓冲本 (持仓率行 kBufRatios[m] × 缓冲率档 n): 加入时取该权重缓冲热力图的最优格; 不入 key (同一权重)
  std::string key() const { return pool + "|" + engine::factor_level(lv).name + "|" + file + "|" + expr + "|" + std::string(hold_token(hold)); }
  double in() const { return factor::stat::kBufRatios[m]; }                        // 实盘进线: 池内前 in
  double out() const { return 1 - (1 - in()) * (1 - factor::stat::buf_n(n) / 2); } // 实盘出线: 池内前 out
  auto operator<=>(const PortfolioEntry &) const = default;
};
std::vector<std::string> ListPortfolios();
std::vector<PortfolioEntry> LoadPortfolio(const std::string &name);
void SavePortfolio(const std::string &name, const std::vector<PortfolioEntry> &es);
bool RenamePortfolio(const std::string &from, const std::string &to);
void DeletePortfolio(const std::string &name);

// ---- 解析与请求 ----
struct PortfolioItem {
  PortfolioEntry e;
  std::string name_en, name_cn;
  factor::stat::Frame frame = factor::stat::Frame::CS;
  factor::stat::Ret ret = factor::stat::Ret::Excess; // 因子文件 type
  std::shared_ptr<const engine::EvalStat> stat;      // 该权重 Run 的统计 (有持有期 hold 那份才留; 没 Run = 空; 比较按指针)
  std::string missing;
  engine::FactorRef ref() const { return {e.expr, frame, ret}; }
  // 条目缓冲本 (m, n) 在持有期 hold 下: 容量 = 日均持仓只数 ⇄ 账目 (成本口径段 amt × 费率 fee): turn() = 年换手, ann() = 满仓净年化 (收益口径随 ret); 没统计 = 空
  std::optional<float> cap() const;
  std::optional<factor::stat::Pnl> pnl(const rule::Fee &fee, rule::AmtId amt) const;
  auto operator<=>(const PortfolioItem &) const = default;
};
// 各条目对照其因子文件 (Market 组合 / 实盘因子同一份): missing = 用不了的原因 (文件 / 权重已不在, 持有期不在该层); stat 取该权重 Run 的统计
void ResolvePortfolio(const Feature &feature, const std::vector<PortfolioEntry> &es, std::vector<PortfolioItem> &out);

struct FactorTask {
  std::string key;
  engine::FactorScope scope;
  engine::FactorRef f;
  rule::HoldId hold = rule::kHoldT1;
  std::string sig() const { return key + "|" + std::to_string(amt_wan(scope.cost.amt)) + "|" + std::to_string(scope.cost.top); }
};
inline constexpr engine::FactorLevelId kBasketLevel = engine::factor_level_of(L_1day);
struct BasketTask {
  engine::FactorScope scope;
  std::string sig() const;
};
struct PortfolioRequest {
  std::vector<FactorTask> factors;
  std::optional<BasketTask> baskets;
  bool reload = false;
  std::string sig() const;
};
void MakePortfolioRequest(const state::SharedData &data, std::vector<PortfolioItem> &items, bool reload, bool gpu, PortfolioRequest &req);

// ---- 账与结果 (账列与核 Ledger 见 alpha/engine/Ledger.hpp) ----
struct PortfolioLedger : engine::Ledger {
  std::vector<base::Ymd> dates;
  engine::FactorLevelId lv = 0;
  rule::AmtId amt = rule::kAmt5w;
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
    const engine::LedgerLines &x = other ? pf.alt[m] : pf.val[m];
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
engine::Rc EvalPortfolioGroup(std::span<const FactorTask *const> ts, engine::Lease &F,
                              const std::function<void(size_t, std::shared_ptr<const PortfolioLedger>)> &on_book);
engine::Rc EvalBasketLedgers(const BasketTask &t, engine::Lease &F, market::quote::PerMarket<std::shared_ptr<const PortfolioLedger>> &out);

class PortfolioService : public FactorWorker<PortfolioService, PortfolioRequest> {
  friend base::Service<PortfolioService, PortfolioRequest>;

public:
  static constexpr const char *kName = "PortfolioWorker";
  PortfolioService() : FactorWorker(engine::Prio::Interactive) { Start(); }
  ~PortfolioService() { Stop(); }

  PortfolioResult result;
  uint64_t result_gen = 0;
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
