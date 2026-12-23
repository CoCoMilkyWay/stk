#include "beta/risk/fit/Common.hpp"
#include "features/store/Lib.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/disk/Disk.hpp"

#include <cassert>
#include <chrono>
#include <cmath>
#include <span>
#include <utility>

namespace beta::risk {

namespace {

using features::PoolId;

MarkPool mark_pool(std::string pool, const Study &st) {
  MarkPool o{.pool = std::move(pool), .conds = std::vector<MarkCond>(kCondCount)};
  for (size_t c = 0; c < kCondCount; ++c) {
    const CondStat &cs = st.conds[c];
    if (cs.market < kMinEvents || cs.strength < kMidStrength)
      continue;
    assert(cs.release >= 0 && std::isfinite(cs.drop));
    o.conds[c] = {.tier = cs.strength, .danger = cs.severe, .drop = cs.drop, .release = cs.release >= kH ? kMaxDays : kTerms[static_cast<size_t>(cs.release)].n};
  }
  return o;
}

using Clock = std::chrono::steady_clock;
double secs(Clock::time_point a, Clock::time_point b) { return std::chrono::duration<double>(b - a).count(); }

} // namespace

std::optional<Model> train(const FitIn &in, const std::atomic<bool> &cancel, base::Progress &prog) {
  const auto cancelled = [&] { return cancel.load(std::memory_order_relaxed); };
  const features::pool::Strip &t = *in.w.strip;
  const std::span<const features::store::PoolDef> pools = features::store::feature_pools();
  const size_t P = pools.size();
  prog.begin(base::Phase::Running, 1 + P * 2 + 2);
  const auto t_all = Clock::now();
  std::string md = detail::report_head(in);
  CrashStat market_crash;
  std::vector<CondStat> market_conds;
  std::vector<MarkPool> cal;
  double study_s = 0, crash_s = 0;
  {
    const CrashIndex index = crash_index(in.cr, in.w);
    crash_s = secs(t_all, Clock::now());
    prog.publish(1);
    for (size_t p = 0; p < P; ++p) {
      if (cancelled())
        return std::nullopt;
      const PoolId pid = static_cast<PoolId>(p);
      const bool market = pid == features::kAllPool;
      const features::pool::Picks *pk = market ? nullptr : in.pk;
      assert(market || pk);
      const auto start = Clock::now();
      Studies st = periods(in.w, in.have && in.have_pool == pid ? *in.have : study(in.w, in.bench(pid), pk, {.pool = pid, .fee = in.fee}));
      cal.push_back(mark_pool(pools[p].name, st[kAll]));
      std::vector<bool> pick(kCondCount);
      for (size_t c = 0; c < kCondCount; ++c) {
        const CondStat &x = st[kIn].conds[c];
        pick[c] = x.events >= kPickMin && x.drop <= kMidDrop;
      }
      const auto mid = Clock::now();
      study_s += secs(start, mid);
      prog.publish(1);
      if (cancelled())
        return std::nullopt;
      CrashReport cr = crash_report(in.cr, in.w, index, st[kAll], pick, pk, pid);
      crash_s += secs(mid, Clock::now());
      detail::report_pool(md, market ? "全市场" : pools[p].name_cn.c_str(), st, cr, pick);
      if (market) {
        market_crash = std::move(cr.by_period[kAll]);
        market_conds = std::move(st[kAll].conds);
      }
      prog.publish(1);
    }
  }
  if (cancelled())
    return std::nullopt;
  md += "\n## 找新条件 (全市场 · 全期)\n";
  const auto t_disc = Clock::now();
  detail::discover(md, in, market_crash, cancel, prog);
  if (cancelled())
    return std::nullopt;
  detail::report_spread(md, market_conds);
  const auto end = Clock::now();
  md += base::strf("\n## 用时\n\n统计 %s · 暴跌与组合 %s · 找新条件 %s (共 %s)\n", base::dur(study_s).c_str(), base::dur(crash_s).c_str(), base::dur(secs(t_disc, end)).c_str(), base::dur(secs(t_all, end)).c_str());
  disk::write(disk::RunRiskReport, {}, md);
  return model(std::move(cal), {.first = t.dates.front(), .last = t.dates.back(), .docs = in.w.events->docs.size(), .events = in.w.events->events.size()});
}

} // namespace beta::risk
