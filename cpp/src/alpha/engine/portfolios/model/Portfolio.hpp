// 因子组合 (Market 组合 / 实盘因子 / 组合账同一份): 盘上件 output/alpha/portfolios/<名>.json 的条目 ⇄ 对照因子文件的解析结果
#pragma once

#include "alpha/engine/factors/library/File.hpp"
#include "alpha/engine/portfolios/model/Entry.hpp"
#include "lib/factor/stat/model/Mode.hpp"

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

namespace features {
struct Feature;
}

namespace alpha::portfolios {

using namespace factors;

// ---- 解析与请求 ----
struct PortfolioItem {
  PortfolioEntry e;
  std::string name_en, name_cn, note;
  factor::stat::Frame frame = factor::stat::Frame::Cs;
  factor::stat::Ret ret = factor::stat::Ret::Excess; // 因子文件 type
  std::shared_ptr<const HoldEval> stat;              // 展示与回测按调仓口径
  std::optional<double> turn;                        // 实盘年换手按每行一批
  features::LibMask libs = 0;
  std::string live_block; // 仅实盘受限的叶
  std::string missing;
  FactorRef ref() const; // 调仓时刻 = stat 里持有期 hold 的 (择时口径 = peak 的调仓时刻; 没 Run = 每行一批)
  // 条目缓冲本 (m, n) 在持有期 hold 下: 容量 = 日均持仓只数 ⇄ 账目 (成本口径段 amount × 费率 fee): turn() = 年换手, ann() = 满仓净年化 (收益口径随 ret); 没统计 = 空
  std::optional<float> cap() const;
  std::optional<factor::stat::Pnl> pnl(const rule::Fee &fee, rule::AmountId amount) const;
};

// 一批组合共用同一份 (池, 层, 文件)；持久条目、展示统计和执行口径各自独立。
class Resolver {
public:
  explicit Resolver(const features::Feature &feature) : feature_(feature) {}
  PortfolioItem resolve(const PortfolioEntry &entry);
  std::vector<PortfolioItem> resolve(const std::vector<PortfolioEntry> &entries);

private:
  const features::Feature &feature_;
  std::map<std::tuple<std::string, FactorLevelId, std::string>, Factor> loaded_;
};

} // namespace alpha::portfolios
