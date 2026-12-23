#pragma once

#include "alpha/engine/factors/model/Scope.hpp"
#include "alpha/engine/factors/model/Table.hpp"
#include "features/engine/store/read/Plan.hpp"
#include "features/engine/store/read/Scope.hpp"
#include <cstddef>
#include <span>
#include <string>
#include <vector>

namespace alpha::factors {

struct StatScope;

struct Domain {
  features::PoolId pool = features::kAllPool;                       // 因子池
  features::LibMask used = 0;                                       // 所用库: 标签库 ∪ 叶所在库
  features::store::ReadScope rs;                                    // main = 标签库, libs = used 各库清单, axis = A 轴, to = A → 各库轴
  std::vector<base::Ymd> dates;                                     // 装载日 = 预热 [0, warm) + 评估期 [warm, n) (升序; 评估期非空)
  std::vector<features::store::Day> days;                           // [dates] 当日 + 承接日及其落盘位
  size_t warm = 0;                                                  // 预热日数 (只给时序回看, 不计统计)
  std::string key(features::LibId lib, size_t d0, size_t d1) const; // 源库身份与实际读日 (含承接日)
  size_t stat_days() const { return dates.size() - warm; }
  base::Ymd first() const { return dates[warm]; }
  std::vector<base::Ymd> stat_dates() const { return {dates.begin() + static_cast<std::ptrdiff_t>(warm), dates.end()}; }
};
// 叶集 leaves 在作用域 sc 上的评估期 (所用库落盘日交集的最近 years 年 + 预热, 再按 clip 截取; 不定 A 轴) ⇄ 评估域 (评估期 + A 轴); 不成 → false + why
bool span_of(const FeatureTable &ft, const FactorScope &sc, std::span<const LeafId> leaves, Domain &dm, std::string &why);
bool domain_of(const FeatureTable &ft, const FactorScope &sc, std::span<const LeafId> leaves, Domain &dm, std::string &why);
StatScope stat_scope(const FactorScope &sc, const Domain &dm, const char *backend);

} // namespace alpha::factors
