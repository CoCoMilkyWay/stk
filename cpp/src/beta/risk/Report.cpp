#include "beta/risk/Report.hpp"

#include "data/asset/Notice.hpp"
#include "data/fund/Axis.hpp"
#include "features/store/Lib.hpp" // feature_pools
#include "lib/base/text/Format.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/disk/Disk.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <iterator>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>

namespace beta::risk {

namespace {

using features::PoolId;

struct Period {
  const char *name;
  base::Ymd lo, hi;
};
constexpr Period kPeriods[] = {{"全期", 0, 0}, {"样本内", 0, kSplit - 1}, {"样本外", kSplit, 0}};
constexpr int kPeriodN = static_cast<int>(std::size(kPeriods));
enum PeriodId : int { kAll,
                      kIn,
                      kOut };
constexpr int kTermCols[] = {0, 5, 20, 60}; // 条件表列出的期限 (下标)
constexpr size_t kTmplTop = 100;            // 模板表列几行
constexpr uint32_t kTmplMin = 5;            // 模板入表: 暴跌数下限
constexpr size_t kDeep = 60;                // 最深的未覆盖暴跌列几个
constexpr size_t kDeepTitles = 8;           // 每个列几篇
constexpr uint32_t kSpreadMin = 50;         // 全文缓存候选: 事件数下限
constexpr size_t kSpreadTop = 20;

std::string pc(float x) { return std::isfinite(x) ? base::strf("%+.1f%%", 100.0 * x) : std::string(base::kNa); }
std::string share(double x) { return std::isfinite(x) ? base::strf("%.0f%%", 100.0 * x) : std::string(base::kNa); }
std::string ratio(uint64_t a, uint64_t b) { return b ? share(static_cast<double>(a) / static_cast<double>(b)) : std::string(base::kNa); }
std::string term(int h) { return h < 0 ? std::string(base::kNa) : h == 0 ? std::string("T+1开")
                                                                         : "T+" + std::to_string(kTerms[static_cast<size_t>(h)].n); }
std::string cell(std::string s) {
  std::ranges::replace(s, '|', '/');
  return s;
}
std::string code_of(uint32_t id) {
  const data::fund::AssetAxis &axis = data::fund::asset_axis();
  return id < axis.size() ? axis.code(id) : std::string(base::kNa);
}
std::string name_of(const Facts &f, uint32_t id) { return id < f.names.size() ? f.names[id] : std::string(); }
const char *kind_name(uint8_t k) { return k == (kCrashLimit | kCrashDrop) ? "连跌停+超额跌" : k & kCrashLimit ? "连跌停"
                                                                                                              : "超额跌"; }

// 内外是否同向: 稳 = 两段谷底都 ≤ kMidDrop; 半 = 一段 ≤ kMidDrop 另一段 ≤ −2%; 反 = 有一段谷底 > 0; 少 = 有一段事件 < kPickMin
const char *verdict(const CondStat &a, const CondStat &b) {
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

// 标题模板: 去 "关于" 之前的公司名前缀, 数字串 (半角 / 全角) → #
std::string tmpl(std::string_view s) {
  if (const size_t k = s.find("关于"); k != std::string_view::npos)
    s = s.substr(k);
  std::string o;
  for (size_t i = 0; i < s.size();) {
    const uint8_t c = static_cast<uint8_t>(s[i]);
    size_t n = c >= '0' && c <= '9' ? 1 : 0;
    if (!n && c == 0xEF && i + 2 < s.size() && static_cast<uint8_t>(s[i + 1]) == 0xBC && static_cast<uint8_t>(s[i + 2]) >= 0x90 && static_cast<uint8_t>(s[i + 2]) <= 0x99)
      n = 3;
    if (n) {
      if (o.empty() || o.back() != '#')
        o += '#';
      i += n;
    } else
      o += s[i++];
  }
  return o;
}

using Clock = std::chrono::steady_clock;
double secs(Clock::time_point a, Clock::time_point b) { return std::chrono::duration<double>(b - a).count(); }
// 报告末尾的各段用时
enum Took : int { kTookStudy,    // 统计 (基准 + 路径 + 分布; 各期共用路径)
                  kTookCrash,    // 暴跌的覆盖 / 召回 / 精度
                  kTookGuard,    // 组合的回避
                  kTookDiscover, // 找新条件 (公告月件两遍)
                  kTooks };
constexpr const char *kTookNames[kTooks] = {"统计", "暴跌", "组合", "找新条件"};

struct PoolOut {
  Study st[kPeriodN];
  CrashStat cs[kPeriodN];
};

void cond_table(std::string &md, const PoolOut &o) {
  std::vector<size_t> order(kCondCount);
  for (size_t c = 0; c < kCondCount; ++c)
    order[c] = c;
  std::ranges::stable_sort(order, [&](size_t a, size_t b) {
    const float x = o.st[kAll].conds[a].drop, y = o.st[kAll].conds[b].drop;
    return std::isfinite(x) && (!std::isfinite(y) || x < y);
  });
  md += "| 条件 | 组 | 标记日 | 事件 全/内/外 | T+1开 | T+5 | T+20 | T+60 | 谷底 | 内谷底 | 外谷底 | 判 | T+20 25% | T+20 负 | 次日可卖 | 最优卖出 (净) | 暴跌率 | 提升 | 召回 预警/同步/期内 |\n";
  md += "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n";
  const CrashStat &cs = o.cs[kAll];
  for (const size_t c : order) {
    const CondStat &a = o.st[kAll].conds[c], &i = o.st[kIn].conds[c], &x = o.st[kOut].conds[c];
    const CondCrash &k = cs.conds[c];
    md += base::strf("| %s | %s | %d | %u/%u/%u |", kConds[c].name, kConds[c].group, kConds[c].hold, a.events, i.events, x.events);
    for (const int h : kTermCols)
      md += " " + pc(a.d[kGross][h].med) + " |";
    md += " " + pc(a.drop) + " @" + term(a.trough) + " | " + pc(i.drop) + " | " + pc(x.drop) + " | " + verdict(i, x) + " |";
    md += " " + pc(a.d[kGross][20].p25) + " | " + share(a.d[kGross][20].neg) + " | " + share(a.sell1) + " |";
    md += a.best < 0 ? std::string(" — |") : base::strf(" T+%d%s %s |", plan_day(a.best), plan_open(a.best) ? "开" : "收", pc(a.plan[a.best]).c_str());
    const double prec = k.events ? static_cast<double>(k.hit) / k.events : static_cast<double>(kNaN);
    md += " " + share(prec) + " | " + (std::isfinite(prec) && cs.base() > 0.0f ? base::strf("%.1f", prec / cs.base()) : std::string(base::kNa)) + " |";
    md += " " + ratio(k.lead[kLeadWarn], cs.n) + " / " + ratio(k.lead[kLeadSync], cs.n) + " / " + ratio(k.lead[kLeadIn], cs.n) + " |\n";
  }
}

void crash_table(std::string &md, const PoolOut &o) {
  md += "| 期 | 暴跌 | 连跌停 | 超额跌 | 基率 | 预警 | 同步 | 期内 | 未覆盖 |\n|---|---|---|---|---|---|---|---|---|\n";
  for (int k = 0; k < kPeriodN; ++k) {
    const CrashStat &c = o.cs[k];
    md += base::strf("| %s | %u | %u | %u | %s | %s | %s | %s | %s |\n", kPeriods[k].name, c.n, c.limit, c.drop, share(c.base()).c_str(), ratio(c.cover[kLeadWarn], c.n).c_str(),
                     ratio(c.cover[kLeadSync], c.n).c_str(), ratio(c.cover[kLeadIn], c.n).c_str(), ratio(c.bare.size(), c.n).c_str());
  }
}

void guard_row(std::string &md, const char *what, const char *period, size_t conds, const Guard &g, uint32_t crashes) {
  md += base::strf("| %s | %s | %zu | %s | %s | %s | %s |\n", what, period, conds, ratio(g.avoid, crashes).c_str(), ratio(g.sync, crashes).c_str(), ratio(g.flagged, g.rows).c_str(),
                   g.fwd_n ? pc(static_cast<float>(g.fwd / static_cast<double>(g.fwd_n))).c_str() : base::kNa);
}

// 找新条件: 两张模板表 (未覆盖暴跌的窗 ⇄ 全部暴跌的预警窗) + 最深的未覆盖暴跌的窗内标题
struct Rec {
  uint8_t table;
  uint32_t crash;
  std::string key, title;
  base::Ymd d;
  uint32_t id;
};
void discover(std::string &md, const ReportIn &in, const CrashStat &all, const features::pool::Cancel *cancel, const std::function<void()> &step) {
  const features::pool::Strip &t = *in.w.strip;
  const size_t R = t.days(), A = t.A();
  const auto day = [&](int r) { return t.dates[static_cast<size_t>(std::clamp(r, 0, static_cast<int>(R) - 1))]; };
  struct Win {
    base::Ymd lo, hi;
    uint32_t crash;
    uint8_t table;
  };
  std::vector<std::vector<Win>> wins(A);
  for (const uint32_t i : all.bare) {
    const Crash &c = in.cr.list[i];
    wins[c.a].push_back({day(c.s - 20), day(c.s + kDropDays - 1), i, 0});
  }
  uint32_t n_crash[2] = {static_cast<uint32_t>(all.bare.size()), 0};
  for (uint32_t i = 0; i < in.cr.list.size(); ++i) {
    const Crash &c = in.cr.list[i];
    if (t.cls[static_cast<size_t>(c.s - 1) * A + c.a] != features::pool::kOut)
      wins[c.a].push_back({day(c.s - kLead), day(c.s - 2), i, 1}), ++n_crash[1];
  }
  const std::unordered_set<uint32_t> deep(all.bare.begin(), all.bare.begin() + static_cast<std::ptrdiff_t>(std::min(kDeep, all.bare.size())));
  const std::vector<base::Ymd> months = data::asset::notice_months();
  const data::fund::AssetAxis &axis = data::fund::asset_axis();
  const auto cancelled = [&] { return cancel && cancel->load(std::memory_order_relaxed); };

  // 一遍: 窗内各篇的模板
  std::vector<std::vector<Rec>> part(months.size());
  base::exec::ForkJoin ex(base::exec::fit(months.size()));
  ex.tasks(static_cast<int>(months.size()), [&](int m, int) {
    if (cancelled())
      return;
    const data::asset::MonthNotices mn = data::asset::month_notices(months[static_cast<size_t>(m)]);
    for (size_t g = 0; g < mn.codes.size(); ++g) {
      const size_t id = axis.find(mn.codes[g]);
      const size_t a = id == axis.size() ? A : t.axis.sub_of(static_cast<uint32_t>(id));
      if (a == A || wins[a].empty())
        continue;
      for (const data::asset::Notice &n : mn.of[g]) {
        if (n.cat == data::asset::NoticeCat::Rel)
          continue;
        for (const Win &w : wins[a])
          if (n.d >= w.lo && n.d <= w.hi)
            part[static_cast<size_t>(m)].push_back({w.table, w.crash, tmpl(n.title), n.title, n.d, static_cast<uint32_t>(id)});
      }
    }
  });
  if (cancelled())
    return;
  step();
  std::vector<Rec> recs;
  for (std::vector<Rec> &p : part)
    recs.insert(recs.end(), std::make_move_iterator(p.begin()), std::make_move_iterator(p.end()));
  std::ranges::sort(recs, [](const Rec &x, const Rec &y) { return std::tie(x.table, x.key, x.crash, x.d) < std::tie(y.table, y.key, y.crash, y.d); });
  std::unordered_map<uint32_t, std::vector<const Rec *>> deep_titles; // 指向排好的 recs (其后不再动)
  for (const Rec &r : recs)
    if (r.table == 0 && deep.contains(r.crash))
      deep_titles[r.crash].push_back(&r);
  struct Tm {
    uint32_t crash = 0, all = 0;
    const Rec *eg = nullptr;
  };
  std::unordered_map<std::string, Tm> tm[2];
  uint64_t n_pairs[2] = {};
  for (size_t k = 0; k < recs.size(); ++k) {
    const Rec &r = recs[k];
    if (k && recs[k - 1].table == r.table && recs[k - 1].key == r.key && recs[k - 1].crash == r.crash)
      continue;
    Tm &x = tm[r.table][r.key];
    ++x.crash, ++n_pairs[r.table];
    if (!x.eg)
      x.eg = &r;
  }

  // 二遍: 全体公告里的模板数
  std::unordered_set<std::string> keys;
  for (const auto &m : tm)
    for (const auto &[k, x] : m)
      if (x.crash >= kTmplMin)
        keys.insert(k);
  std::vector<std::unordered_map<std::string, uint32_t>> cnt(months.size());
  std::vector<uint64_t> tot(months.size(), 0);
  ex.tasks(static_cast<int>(months.size()), [&](int m, int) {
    if (cancelled())
      return;
    const data::asset::MonthNotices mn = data::asset::month_notices(months[static_cast<size_t>(m)]);
    for (size_t g = 0; g < mn.codes.size(); ++g)
      for (const data::asset::Notice &n : mn.of[g]) {
        if (n.cat == data::asset::NoticeCat::Rel)
          continue;
        ++tot[static_cast<size_t>(m)];
        if (std::string k = tmpl(n.title); keys.contains(k))
          ++cnt[static_cast<size_t>(m)][std::move(k)];
      }
  });
  if (cancelled())
    return;
  step();
  uint64_t n_all = 0;
  for (size_t m = 0; m < months.size(); ++m) {
    n_all += tot[m];
    for (const auto &[k, n] : cnt[m])
      for (auto &x : tm)
        if (const auto it = x.find(k); it != x.end())
          it->second.all += n;
  }

  constexpr const char *kTables[] = {"未覆盖暴跌的窗 [s − 20, s + 4] (起因多在其中)", "全部暴跌的预警窗 [s − 60, s − 2] (反应日在起跌之前, 可提前回避)"};
  for (int k = 0; k < 2; ++k) {
    md += base::strf("\n### %s\n\n暴跌 %u 段, (暴跌, 模板) 对 %llu; 全体公告 %llu 篇. 提升 = (含模板的暴跌数 / 对数) ÷ (模板篇数 / 全体篇数); 只列暴跌数 ≥ %u 的, 按提升降序\n\n", kTables[k], n_crash[k],
                     static_cast<unsigned long long>(n_pairs[k]), static_cast<unsigned long long>(n_all), kTmplMin);
    std::vector<std::pair<double, const std::pair<const std::string, Tm> *>> rows;
    for (const auto &kv : tm[k])
      if (kv.second.crash >= kTmplMin && kv.second.all > 0)
        rows.push_back({(static_cast<double>(kv.second.crash) / static_cast<double>(n_pairs[k])) / (static_cast<double>(kv.second.all) / static_cast<double>(n_all)), &kv});
    std::ranges::sort(rows, [](const auto &x, const auto &y) { return x.first > y.first; });
    md += "| 模板 | 暴跌数 | 全体篇数 | 提升 | 例 |\n|---|---|---|---|---|\n";
    for (size_t i = 0; i < std::min(kTmplTop, rows.size()); ++i) {
      const auto &[key, x] = *rows[i].second;
      md += base::strf("| %s | %u | %u | %.1f | %s %s %s |\n", cell(key).c_str(), x.crash, x.all, rows[i].first, base::dash(x.eg->d).c_str(), code_of(x.eg->id).c_str(),
                       name_of(in.facts, x.eg->id).c_str());
    }
  }

  md += base::strf("\n### 最深的未覆盖暴跌 (前 %zu; 窗 [s − 20, s + 4] 内的标题, 至多 %zu 篇)\n\n", kDeep, kDeepTitles);
  for (size_t i = 0; i < std::min(kDeep, all.bare.size()); ++i) {
    const Crash &c = in.cr.list[all.bare[i]];
    const uint32_t id = t.axis.global(c.a);
    md += base::strf("- **%s %s** 起跌 %s · %s · 深度 %s\n", code_of(id).c_str(), name_of(in.facts, id).c_str(), base::dash(t.dates[static_cast<size_t>(c.s)]).c_str(), kind_name(c.kind),
                     pc(c.depth).c_str());
    std::vector<const Rec *> &ts = deep_titles[all.bare[i]];
    std::ranges::sort(ts, {}, [](const Rec *r) { return r->d; });
    for (size_t j = 0; j < std::min(kDeepTitles, ts.size()); ++j)
      md += base::strf("  - %s %s\n", base::dash(ts[j]->d).c_str(), ts[j]->title.c_str());
    if (ts.empty())
      md += "  - (窗内无公告)\n";
  }
}

} // namespace

bool report(const ReportIn &in, const features::pool::Cancel *cancel, const features::pool::Tick &tick) {
  const auto cancelled = [&] { return cancel && cancel->load(std::memory_order_relaxed); };
  const features::pool::Strip &t = *in.w.strip;
  const std::span<const features::store::PoolDef> pools = features::store::feature_pools();
  const size_t P = pools.size();
  if (tick.begin)
    tick.begin(P * (2 * kPeriodN + 4) + 2);
  const auto step = [&] {
    if (tick.step)
      tick.step();
  };

  const auto t_all = Clock::now();
  double took[kTooks] = {};
  const AssetEvents evs = asset_events(in.w); // 各池各期的暴跌 / 组合共用
  std::string md;
  md += "# 公告风控 · 实验报告\n\n";
  md += base::strf("生成 %s · 库 %s ~ %s · 条件 %zu · 篇 %zu · 事件 %zu · 卖出税佣 %.2f‰\n\n", disk::stamp_now().c_str(), base::dash(t.dates.front()).c_str(), base::dash(t.dates.back()).c_str(), kCondCount,
                   in.w.events->docs.size(), in.w.events->events.size(), 1000.0 * in.fee.tax(rule::kSell));
  md += base::strf("- 期: 全期 / 样本内 (事件日 < %s) / 样本外 (≥ %s)\n", base::dash(kSplit).c_str(), base::dash(kSplit).c_str());
  md += "- 收益一律超额 (同组波动档成员的截面中位), 毛 = 名义价点, 持有视角 (事件前已持有); 谷底 = 毛的中位曲线 (平滑) 的最低点; 口径同 Beta → Risk 页\n";
  md += "- 判: 稳 = 内外谷底都 ≤ −5% · 半 = 一段 ≤ −5% 另一段 ≤ −2% · 反 = 有一段谷底 > 0 · 少 = 有一段事件 < 30\n";
  md += base::strf("- 暴跌: 连续 2 日收盘封跌停, 或 %d 日超额跌 ≤ %.0f%%; 同股 %d 日内不另起. 暴跌率 = 事件后 %d 日内起跌的占比, 提升 = 暴跌率 / 基率;\n", kDropDays, 100.0 * kDropExcess, kDedupDays, kAhead);
  md += base::strf("  召回 = 暴跌里有本条件事件的占比: 预警 (起跌前 %d ~ 2 日的基准行) / 同步 (反应日即起跌日) / 期内 (起跌后 %d 日内)\n", kLead, kDropDays);
  md += base::strf("- 组合: 各条件的事件起其标记日数 (条件表 hold 列) 标为回避; 回避 = 起跌前 hold ~ 2 日内有组内事件的暴跌占比, 被标行 = 池内行被标的占比, 前瞻超额 = 被标行其后 %d 日收益 − 同行池内均值的平均\n", kAhead);

  PoolOut all_market;
  for (size_t p = 0; p < P; ++p) {
    const PoolId pid = static_cast<PoolId>(p);
    const features::pool::Picks *pk = pid == features::kAllPool ? nullptr : in.pk;
    PoolOut o;
    for (int k = 0; k < kPeriodN; ++k) {
      if (cancelled())
        return false;
      const auto t0 = Clock::now();
      o.st[k] = k == kAll ? study(in.w, in.bench(pid), pk, {.pool = pid, .fee = in.fee}) : restrict(in.w, o.st[kAll], kPeriods[k].lo, kPeriods[k].hi); // 各期共用全期的路径
      const auto t1 = Clock::now();
      step();
      o.cs[k] = crash_stat(in.cr, in.w, evs, o.st[k], pk, pid, kPeriods[k].lo, kPeriods[k].hi);
      took[kTookStudy] += secs(t0, t1), took[kTookCrash] += secs(t1, Clock::now());
      step();
    }
    md += base::strf("\n## %s\n\n### 条件 (按全期谷底升序)\n\n", pid == features::kAllPool ? "全市场" : pools[p].name_cn.c_str());
    cond_table(md, o);
    md += "\n### 暴跌\n\n";
    crash_table(md, o);
    // 组合: 样本内选 (本池) ⇄ 全部
    std::vector<bool> pick(kCondCount), every(kCondCount, true);
    std::string names;
    size_t n_pick = 0;
    for (size_t c = 0; c < kCondCount; ++c)
      if (const CondStat &x = o.st[kIn].conds[c]; x.events >= kPickMin && x.drop <= kMidDrop)
        pick[c] = true, ++n_pick, names += (names.empty() ? "" : " · ") + std::string(kConds[c].name);
    md += base::strf("\n### 组合\n\n样本内选出 (事件 ≥ %u ∧ 谷底 ≤ %.0f%%): %s\n\n", kPickMin, 100.0 * kMidDrop, names.empty() ? base::kNa : names.c_str());
    md += "| 组合 | 期 | 条件数 | 暴跌回避 | 同步 | 被标行 | 被标行前瞻超额 |\n|---|---|---|---|---|---|---|\n";
    const auto run = [&](const char *what, const std::vector<bool> &set, size_t n, int k) {
      if (cancelled())
        return;
      const auto t0 = Clock::now();
      guard_row(md, what, kPeriods[k].name, n, guard(in.cr, in.w, evs, set, pk, pid, kPeriods[k].lo, kPeriods[k].hi), o.cs[k].n);
      took[kTookGuard] += secs(t0, Clock::now());
      step();
    };
    run("样本内选", pick, n_pick, kIn);
    run("样本内选", pick, n_pick, kOut);
    run("全部", every, kCondCount, kOut);
    run("全部", every, kCondCount, kAll);
    if (cancelled())
      return false;
    if (pid == features::kAllPool)
      all_market = std::move(o);
  }

  md += "\n## 找新条件 (全市场 · 全期)\n";
  const auto t_disc = Clock::now();
  discover(md, in, all_market.cs[kAll], cancel, step);
  took[kTookDiscover] = secs(t_disc, Clock::now());
  if (cancelled())
    return false;

  md += base::strf("\n## 全文缓存候选 (全市场 · 全期 · 标题条件 · 事件 ≥ %u): T+20 毛超额 中位 − 25%% 分位 最大的 %zu 个\n\n", kSpreadMin, kSpreadTop);
  md += "| 条件 | 事件 | T+20 中位 | 25% | 5% | 负占比 | 分歧 |\n|---|---|---|---|---|---|---|\n";
  std::vector<std::pair<float, size_t>> spread;
  for (size_t c = 0; c < kCondCount; ++c)
    if (const CondStat &x = all_market.st[kAll].conds[c]; kConds[c].fact == Fact::Title && x.events >= kSpreadMin && std::isfinite(x.d[kGross][20].p25))
      spread.push_back({x.d[kGross][20].med - x.d[kGross][20].p25, c});
  std::ranges::sort(spread, [](const auto &a, const auto &b) { return a.first > b.first; });
  for (size_t i = 0; i < std::min(kSpreadTop, spread.size()); ++i) {
    const size_t c = spread[i].second;
    const Dist &d = all_market.st[kAll].conds[c].d[kGross][20];
    md += base::strf("| %s | %u | %s | %s | %s | %s | %s |\n", kConds[c].name, d.n, pc(d.med).c_str(), pc(d.p25).c_str(), pc(d.p5).c_str(), share(d.neg).c_str(), pc(spread[i].first).c_str());
  }
  md += "\n## 用时\n\n";
  for (int k = 0; k < kTooks; ++k)
    md += base::strf("%s%s %s", k ? " · " : "", kTookNames[k], base::dur(took[k]).c_str());
  md += base::strf(" (共 %s)\n", base::dur(secs(t_all, Clock::now())).c_str());
  disk::write(disk::RunRiskReport, {}, md);
  return true;
}

} // namespace beta::risk
