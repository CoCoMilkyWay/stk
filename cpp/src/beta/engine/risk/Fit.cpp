#include "beta/engine/risk/fit/Common.hpp"
#include "features/engine/store/file/Pools.hpp"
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
  std::vector<uint32_t> bare;
  std::vector<CondStat> market_conds;
  std::vector<MarkPool> cal;
  cal.reserve(P);
  StudyTime time;
  double bench_s = 0, crash_s = 0;
  {
    const CrashIndex index = crash_index(in.cr, in.w);
    crash_s = secs(t_all, Clock::now());
    prog.publish(1);
    std::vector<std::string> reports(P);
    for (size_t p = 0; p < P; ++p) {
      if (cancelled())
        return std::nullopt;
      const PoolId pid = static_cast<PoolId>(p);
      const bool market = pid == features::kAllPool;
      md += base::strf("\n## %s\n", market ? "全市场" : pools[p].name_cn.c_str());
      const PoolId source = member_pool(pid);
      if (source != pid) {
        cal.push_back({.pool = pools[p].name, .conds = cal[source].conds});
        md += reports[source];
        prog.publish(2);
        continue;
      }
      const features::pool::Picks *pk = market ? nullptr : in.pk;
      assert(market || pk);
      const auto start = Clock::now();
      const Bench &bm = in.bench(pid);
      bench_s += secs(start, Clock::now());
      Studies st = fit_study(in.w, bm, in.fee, in.have_pool == pid ? in.have : nullptr, in.ex, time);
      cal.push_back(mark_pool(pools[p].name, st.full));
      std::vector<bool> pick(kCondCount);
      for (size_t c = 0; c < kCondCount; ++c) {
        const PeriodStat &x = st.in[c];
        pick[c] = x.events >= kPickMin && x.drop <= kMidDrop;
      }
      prog.publish(1);
      if (cancelled())
        return std::nullopt;
      const auto mid = Clock::now();
      CrashReport cr = crash_report(in.cr, in.w, index, st.full, pick, pk, pid);
      crash_s += secs(mid, Clock::now());
      detail::report_pool(reports[p], st, cr, pick);
      md += reports[p];
      if (market) {
        bare = std::move(cr.bare);
        market_conds = std::move(st.full.conds);
      }
      prog.publish(1);
    }
  }
  if (cancelled())
    return std::nullopt;
  md += "\n## 找新条件 (全市场 · 全期)\n";
  const auto t_disc = Clock::now();
  detail::discover(md, in, bare, cancel, prog);
  if (cancelled())
    return std::nullopt;
  detail::report_spread(md, market_conds);
  const auto end = Clock::now();
  md += base::strf("\n## 用时\n\n基准 %.3fs · 路径 %.3fs · 统计 %.3fs · 暴跌与组合 %.3fs · 找新条件 %.3fs (共 %.3fs)\n", bench_s, time.path, time.stats, crash_s,
                   secs(t_disc, end), secs(t_all, end));
  disk::write(disk::RunRiskReport, {}, md);
  return model(std::move(cal), {.first = t.dates.front(), .last = t.dates.back(), .docs = in.w.events->docs.size(), .events = in.w.events->events.size()});
}

} // namespace beta::risk
