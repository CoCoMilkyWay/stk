#include "beta/engine/risk/Text.hpp"
#include "beta/engine/risk/fit/Common.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/disk/Disk.hpp"

#include <algorithm>
#include <cmath>
#include <utility>

namespace beta::risk::detail {

namespace {

constexpr const char *kPeriods[kPeriodN] = {"全期", "样本内", "样本外"};
constexpr int kTermCols[] = {0, 5, 20, 60}; // 条件表列出的期限 (下标)
constexpr uint32_t kSpreadMin = 50;         // 全文缓存候选: 事件数下限
constexpr size_t kSpreadTop = 20;

std::string ratio(uint64_t a, uint64_t b) { return share(b ? static_cast<double>(a) / static_cast<double>(b) : static_cast<double>(kNaN)); }
// 内外是否同向: 稳 = 两段谷底都 ≤ kMidDrop; 半 = 一段 ≤ kMidDrop 另一段 ≤ −2%; 反 = 有一段谷底 > 0; 少 = 有一段事件 < kPickMin
const char *verdict(const PeriodStat &a, const PeriodStat &b) {
  if (a.events < kPickMin || b.events < kPickMin)
    return "少";
  if (!(a.drop <= 0.0f) || !(b.drop <= 0.0f))
    return "反";
  if (a.drop <= kMidDrop && b.drop <= kMidDrop)
    return "稳";
  if ((a.drop <= kMidDrop && b.drop <= -0.02f) || (b.drop <= kMidDrop && a.drop <= -0.02f))
    return "半";
  return "·";
}

void cond_table(std::string &md, const Studies &st, const CrashReport &cr) {
  std::vector<size_t> order(kCondCount);
  for (size_t c = 0; c < kCondCount; ++c)
    order[c] = c;
  std::ranges::stable_sort(order, [&](size_t a, size_t b) {
    const float x = st.full.conds[a].drop, y = st.full.conds[b].drop;
    return std::isfinite(x) && (!std::isfinite(y) || x < y);
  });
  md += "| 条件 | 组 | 标记日 | 事件 全/内/外 | T+1开 | T+5 | T+20 | T+60 | 谷底 | 内谷底 | 外谷底 | 判 | T+20 数 | T+20 均 | T+20 25% | T+20 负 | 挂牌 | 次日可卖 | 最优卖出 (净) | 暴跌率 | 提升 | 召回 预警/同步/期内 |\n";
  md += "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n";
  const CrashStat &cs = cr.by_period[kAll];
  for (const size_t c : order) {
    const CondStat &a = st.full.conds[c];
    const PeriodStat &i = st.in[c], &x = st.out[c];
    const CondCrash &k = cr.conds[c];
    md += base::strf("| %s | %s | %d | %u/%u/%u |", kConds[c].name, kConds[c].group, kConds[c].hold, a.events, i.events, x.events);
    for (const int h : kTermCols)
      md += " " + pct(a.gross[h].med) + " |";
    md += " " + pct(a.drop) + " @" + term_name(a.trough) + " | " + pct(i.drop) + " | " + pct(x.drop) + " | " + verdict(i, x) + " |";
    const Dist &d = a.gross[20];
    md += base::strf(" %u | %s | %s | %s | %s | %s |", d.n, pct(d.mean).c_str(), pct(d.p25).c_str(), share(d.neg).c_str(),
                     a.strength == kStrong ? "强" : a.strength == kMidStrength ? "中"
                                                                               : "—",
                     share(a.sell1).c_str());
    md += a.best < 0 ? std::string(" — |") : " " + plan_name(a.best) + " " + pct(a.plan[a.best]) + " |";
    const double prec = k.events ? static_cast<double>(k.hit) / k.events : static_cast<double>(kNaN);
    md += " " + share(prec) + " | " + (std::isfinite(prec) && cs.base() > 0.0f ? base::strf("%.1f", prec / cs.base()) : std::string(base::kNa)) + " |";
    md += " " + ratio(k.lead[kLeadWarn], cs.n) + " / " + ratio(k.lead[kLeadSync], cs.n) + " / " + ratio(k.lead[kLeadIn], cs.n) + " |\n";
  }
}

void crash_table(std::string &md, const CrashReport &cr) {
  md += "| 期 | 暴跌 | 连跌停 | 超额跌 | 基率 | 预警 | 同步 | 期内 | 未覆盖 |\n|---|---|---|---|---|---|---|---|---|\n";
  for (int k = 0; k < kPeriodN; ++k) {
    const CrashStat &c = cr.by_period[k];
    md += base::strf("| %s | %u | %u | %u | %s | %s | %s | %s | %s |\n", kPeriods[k], c.n, c.limit, c.drop, share(c.base()).c_str(), ratio(c.cover[kLeadWarn], c.n).c_str(),
                     ratio(c.cover[kLeadSync], c.n).c_str(), ratio(c.cover[kLeadIn], c.n).c_str(), ratio(c.bare(), c.n).c_str());
  }
}

void guard_row(std::string &md, const char *what, const char *period, size_t conds, const Guard &g, uint32_t crashes) {
  md += base::strf("| %s | %s | %zu | %s | %s | %s | %s |\n", what, period, conds, ratio(g.avoid, crashes).c_str(), ratio(g.sync, crashes).c_str(), ratio(g.flagged, g.rows).c_str(),
                   pct(g.fwd_n ? g.fwd / static_cast<double>(g.fwd_n) : static_cast<double>(kNaN)).c_str());
}

} // namespace

std::string report_head(const FitIn &in) {
  const auto &t = *in.w.strip;
  std::string md;
  md += "# 公告风控 · 实验报告\n\n";
  md += base::strf("生成 %s · 库 %s ~ %s · 条件 %zu · 篇 %zu · 事件 %zu · 卖出税佣 %.2f‰\n\n", disk::stamp_now().c_str(), base::dash(t.dates.front()).c_str(), base::dash(t.dates.back()).c_str(), kCondCount,
                   in.w.events->docs.size(), in.w.events->events.size(), 1000.0 * in.fee.tax(rule::kSell));
  md += base::strf("- 期: 全期 / 样本内 (事件日 < %s) / 样本外 (≥ %s)\n", base::dash(kSplit).c_str(), base::dash(kSplit).c_str());
  md += "- 收益一律超额 (同组波动档成员的截面中位), 毛 = 名义价点, 持有视角 (事件前已持有); 谷底 = 毛的中位曲线 (平滑) 的最低点; 口径同 Beta → Risk 页\n";
  md += base::strf("- 异动组合 / 减持组合: 本池 T+20 有效样本 ≥ %u、均值 < 0、负占比 ≥ %.0f%% 时按 T+20 中位定档 (≤ %s 强、≤ %s 中), 反应日起标记 %d 日。内外谷底及组合回测只作对照。\n",
                   kMinEvents, 100.0 * kJointNeg, pct(kStrongDrop).c_str(), pct(kMidDrop).c_str(), kJointHold);
  md += base::strf("- 判: 稳 = 内外谷底都 ≤ %s · 半 = 一段 ≤ %s 另一段 ≤ −2%% · 反 = 有一段谷底 > 0 · 少 = 有一段事件 < %u\n",
                   pct(kMidDrop).c_str(), pct(kMidDrop).c_str(), kPickMin);
  md += base::strf("- 暴跌: 连续 2 日收盘封跌停, 或 %d 日超额跌 ≤ %.0f%%; 同股 %d 日内不另起. 暴跌率 = 事件后 %d 日内起跌的占比, 提升 = 暴跌率 / 基率;\n", kDropDays, 100.0 * kDropExcess, kDedupDays, kAhead);
  md += base::strf("  召回 = 暴跌里有本条件事件的占比: 预警 (起跌前 %d ~ 2 日的基准行) / 同步 (反应日即起跌日) / 期内 (起跌后 %d 日内)\n", kLead, kDropDays);
  md += base::strf("- 组合: 各条件的事件起其标记日数 (条件表 hold 列) 标为回避; 回避 = 起跌前 hold ~ 2 日内有组内事件的暴跌占比, 被标行 = 池内行被标的占比, 前瞻超额 = 被标行其后 %d 日收益 − 同行池内均值的平均\n", kAhead);

  return md;
}

void report_pool(std::string &md, const Studies &st, const CrashReport &cr, const std::vector<bool> &pick) {
  md += "\n### 条件 (按全期谷底升序)\n\n";
  cond_table(md, st, cr);
  md += "\n### 暴跌\n\n";
  crash_table(md, cr);
  std::string names;
  size_t n_pick = 0;
  for (size_t c = 0; c < kCondCount; ++c)
    if (pick[c])
      ++n_pick, names += (names.empty() ? "" : " · ") + std::string(kConds[c].name);
  md += base::strf("\n### 组合\n\n样本内选出 (事件 ≥ %u ∧ 谷底 ≤ %.0f%%): %s\n\n", kPickMin, 100.0 * kMidDrop, names.empty() ? base::kNa : names.c_str());
  md += "| 组合 | 期 | 条件数 | 暴跌回避 | 同步 | 被标行 | 被标行前瞻超额 |\n|---|---|---|---|---|---|---|\n";
  for (PeriodId k : {kIn, kOut})
    guard_row(md, "样本内选", kPeriods[k], n_pick, cr.by_period[k].selected, cr.by_period[k].n);
  for (PeriodId k : {kOut, kAll})
    guard_row(md, "全部", kPeriods[k], kCondCount, cr.by_period[k].every, cr.by_period[k].n);
}

void report_spread(std::string &md, const std::vector<CondStat> &conds) {
  md += base::strf("\n## 全文缓存候选 (全市场 · 全期 · 标题条件 · 事件 ≥ %u): T+20 毛超额 中位 − 25%% 分位 最大的 %zu 个\n\n", kSpreadMin, kSpreadTop);
  md += "| 条件 | 事件 | T+20 中位 | 25% | 5% | 负占比 | 分歧 |\n|---|---|---|---|---|---|---|\n";
  std::vector<std::pair<float, size_t>> spread;
  for (size_t c = 0; c < kCondCount; ++c)
    if (const CondStat &x = conds[c]; kConds[c].fact == Fact::Title && x.events >= kSpreadMin && std::isfinite(x.gross[20].p25))
      spread.push_back({x.gross[20].med - x.gross[20].p25, c});
  std::ranges::sort(spread, [](const auto &a, const auto &b) { return a.first > b.first; });
  for (size_t i = 0; i < std::min(kSpreadTop, spread.size()); ++i) {
    const size_t c = spread[i].second;
    const Dist &d = conds[c].gross[20];
    md += base::strf("| %s | %u | %s | %s | %s | %s | %s |\n", kConds[c].name, d.n, pct(d.med).c_str(), pct(d.p25).c_str(), pct(d.p5).c_str(), share(d.neg).c_str(), pct(spread[i].first).c_str());
  }
}

} // namespace beta::risk::detail
