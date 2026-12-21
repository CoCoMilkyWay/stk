// 因子组合 (Market 组合 / 实盘因子 / 组合账同一份): 盘上件 output/alpha/portfolios/<名>.json 的条目 ⇄ 对照因子文件的解析结果
#pragma once

#include "alpha/factors/Table.hpp"
#include "lib/factor/stat/Book.hpp" // Pnl / kBufRatios
#include "lib/factor/stat/Contract.hpp"

#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace features {
struct Feature;
}

namespace alpha::portfolios {

using namespace factors;

// ---- 组合文件 (GUI 线程读写) ----
struct PortfolioEntry {
  std::string pool;
  FactorLevelId lv = 0;
  std::string file;
  std::string expr; // 权重的具体规范串 (含方向)
  rule::HoldId hold = rule::kHoldT1;
  int m = 0, n = 0; // 调仓缓冲本 (持仓率行 kBufRatios[m] × 缓冲率档 n; 组合账 / 实盘调仓名单同一本): 加入时取该权重缓冲热力图的最优格; 不入 key (同一权重)
  std::string key() const { return pool + "|" + factor_level(lv).name + "|" + file + "|" + expr + "|" + std::string(hold_token(hold)); }
  double in() const { return factor::stat::kBufRatios[m]; }                        // 实盘进线: 池内前 in
  double out() const { return 1 - (1 - in()) * (1 - factor::stat::buf_n(n) / 2); } // 实盘出线: 池内前 out
  auto operator<=>(const PortfolioEntry &) const = default;
};
std::vector<std::string> list_portfolios();
std::vector<PortfolioEntry> load_portfolio(const std::string &name);
void save_portfolio(const std::string &name, const std::vector<PortfolioEntry> &es);
bool rename_portfolio(const std::string &from, const std::string &to);
void delete_portfolio(const std::string &name);

// ---- 解析与请求 ----
struct PortfolioItem {
  PortfolioEntry e;
  std::string name_en, name_cn;
  factor::stat::Frame frame = factor::stat::Frame::Cs;
  factor::stat::Ret ret = factor::stat::Ret::Excess; // 因子文件 type
  std::shared_ptr<const EvalStat> stat;              // 该权重 Run 的统计, 择时口径 (Table.hpp timed) 取 peak (有持有期 hold 那份才留; 没 Run = 空; 比较按指针)
  std::string missing;
  FactorRef ref() const; // 调仓时刻 = stat 里持有期 hold 的 (择时口径 = peak 的调仓时刻; 没 Run = 每行一批)
  // 条目缓冲本 (m, n) 在持有期 hold 下: 容量 = 日均持仓只数 ⇄ 账目 (成本口径段 amount × 费率 fee): turn() = 年换手, ann() = 满仓净年化 (收益口径随 ret); 没统计 = 空
  std::optional<float> cap() const;
  std::optional<factor::stat::Pnl> pnl(const rule::Fee &fee, rule::AmountId amount) const;
  auto operator<=>(const PortfolioItem &) const = default;
};
// 各条目对照其因子文件 (Market 组合 / 实盘因子同一份): missing = 用不了的原因 (文件 / 权重已不在, 持有期不在该层); stat 取该权重 Run 的统计 (择时口径取 peak)
void resolve_portfolio(const features::Feature &feature, const std::vector<PortfolioEntry> &es, std::vector<PortfolioItem> &out);

} // namespace alpha::portfolios
