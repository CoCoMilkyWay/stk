#include "alpha/engine/factors/load/Domain.hpp"
#include "alpha/engine/factors/model/Result.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "features/engine/store/read/Request.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/contract/Param.hpp"
#include <algorithm>
#include <cassert>
#include <cmath>

namespace alpha::factors {

namespace {

// 预热: FactorScope::years > 0 时评估期之前另装 max(⌈统计日 · kWarmFrac⌉, warm_days) 日, 只给时序回看, 不计统计 (库首不够则预热至多占一半)
constexpr double kWarmFrac = 0.1;
// 单窗最长回看 kMaxD 行折成的本层日数: 盖住 TS 口径根 TsRankRoll(ts_norm_d) 与任一单层窗, 统计期首行即满窗
constexpr size_t warm_days(int seg) { return static_cast<size_t>((factor::kMaxD + seg - 1) / seg); }

features::LibMask used_libs(const FeatureTable &ft, features::PoolId pool, std::span<const LeafId> leaves) {
  XCols::Use use;
  for (const LeafId id : leaves)
    use.add(ft.x.leaves[id]);
  return use.libs(pool);
}

} // namespace

std::string Domain::key(features::LibId lib, size_t d0, size_t d1) const {
  assert(rs.has(lib) && d0 < d1 && d1 <= days.size());
  const auto &src = rs.libs[lib];
  std::string k = std::to_string(lib) + "|" + src.dir + "#" + std::to_string(src.axis.hash);
  for (size_t i = d0; i < d1; ++i) {
    const auto &d = days[i];
    assert(d.has & features::lib_bit(lib));
    k += "|" + std::to_string(d.date) + ":" + std::to_string(d.has_prev & features::lib_bit(lib) ? d.prev : 0);
  }
  return k;
}

bool span_of(const FeatureTable &ft, const FactorScope &sc, std::span<const LeafId> leaves, Domain &dm, std::string &why) {
  assert(sc.lv == ft.lv && "作用域层与字段表层不符");
  const features::PoolId pool = features::store::pool_id(sc.pool);
  const features::LibId lab = label_lib(pool);
  const auto &libs = sc.libs;
  dm = Domain{};
  dm.pool = pool;
  dm.used = used_libs(ft, pool, leaves);
  for (const features::LibId l : features::lib_ids())
    if (dm.used & features::lib_bit(l)) {
      assert(!libs[l].dir.empty() && "请求没带该库清单");
      if (!libs[l].ready()) {
        why = features::store::lib_name(l) + " 特征库未建 (先算特征)";
        return false;
      }
    }
  dm.days = features::store::common_days(libs, lab, dm.used);
  dm.dates.reserve(dm.days.size());
  for (const auto &d : dm.days)
    dm.dates.push_back(d.date);
  if (dm.dates.empty()) {
    why = "所用特征库无共同落盘日";
    for (const features::LibId l : features::lib_ids())
      if (dm.used & features::lib_bit(l))
        why += " " + features::store::lib_name(l);
    return false;
  }
  const size_t n = dm.dates.size();
  size_t s = n, w = 0;
  if (sc.years > 0) {
    const base::Ymd edge = dm.dates.back() - static_cast<base::Ymd>(sc.years) * 10000;
    s = n - base::upper(dm.dates, edge);
    w = std::max(static_cast<size_t>(std::ceil(static_cast<double>(s) * kWarmFrac)), warm_days(ft.seg));
    if (s + w > n) {
      w = std::min(w, n / 2);
      s = n - w;
    }
  }
  assert(s >= 1 && s + w <= n);
  if (sc.clipped()) {
    const size_t a = std::max(n - s, base::lower(dm.dates, sc.clip0)), b = base::upper(dm.dates, sc.clip1);
    if (a >= b) {
      why = "截取的日段里没有评估期的交易日";
      return false;
    }
    dm.dates.resize(b), dm.days.resize(b);
    s = b - a;
    w = std::min(a, std::max(static_cast<size_t>(std::ceil(static_cast<double>(s) * kWarmFrac)), warm_days(ft.seg)));
    const auto cut = static_cast<std::ptrdiff_t>(a - w);
    dm.dates.erase(dm.dates.begin(), dm.dates.begin() + cut);
    dm.days.erase(dm.days.begin(), dm.days.begin() + cut);
    dm.warm = w;
    return true;
  }
  const auto cut = static_cast<std::ptrdiff_t>(n - s - w);
  dm.dates.erase(dm.dates.begin(), dm.dates.begin() + cut);
  dm.days.erase(dm.days.begin(), dm.days.begin() + cut);
  dm.warm = w;
  return true;
}

bool domain_of(const FeatureTable &ft, const FactorScope &sc, std::span<const LeafId> leaves, Domain &dm, std::string &why) {
  TRACE_N("Domain");
  if (!span_of(ft, sc, leaves, dm, why))
    return false;
  dm.rs.main = label_lib(dm.pool);
  dm.rs.libs = sc.libs.select(dm.used);
  dm.rs.days = dm.used;
  dm.rs.months = base::months_between(dm.dates.front(), dm.dates.back());
  features::store::map_axis(dm.rs, {});
  return true;
}

StatScope stat_scope(const FactorScope &sc, const Domain &dm, const char *backend) {
  StatScope o;
  o.pool = sc.pool;
  o.start_date = dm.first();
  o.end_date = dm.dates.back();
  o.years = sc.years;
  o.days = static_cast<int>(dm.stat_days()), o.T = o.days * sc.ft->seg, o.A = static_cast<int>(dm.rs.axis.size());
  o.cost_top = sc.cost.top;
  o.backend = backend;
  o.time = now_str();
  return o;
}

} // namespace alpha::factors
