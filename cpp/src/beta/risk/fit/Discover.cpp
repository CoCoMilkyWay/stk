#include "beta/risk/fit/Common.hpp"
#include "beta/risk/Text.hpp"

#include "data/asset/Notice.hpp"
#include "data/fund/Axis.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/disk/Disk.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cmath>
#include <iterator>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace beta::risk::detail {

namespace {

constexpr size_t kTmplTop = 100;            // 模板表列几行
constexpr uint32_t kTmplMin = 5;            // 模板入表: 暴跌数下限
constexpr size_t kDeep = 60;                // 最深的未覆盖暴跌列几个
constexpr size_t kDeepTitles = 8;           // 每个列几篇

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

// 找新条件: 两张模板表 (未覆盖暴跌的窗 ⇄ 全部暴跌的预警窗) + 最深的未覆盖暴跌的窗内标题
struct Rec {
  uint8_t table;
  uint32_t crash;
  std::string key, title;
  base::Ymd d;
  uint32_t id;
};

} // namespace

void discover(std::string &md, const FitIn &in, const CrashStat &all, const std::atomic<bool> &cancel, base::Progress &prog) {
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
    if (member(t, nullptr, features::kAllPool, static_cast<size_t>(c.s - 1), c.a))
      wins[c.a].push_back({day(c.s - kLead), day(c.s - 2), i, 1}), ++n_crash[1];
  }
  const std::unordered_set<uint32_t> deep(all.bare.begin(), all.bare.begin() + static_cast<std::ptrdiff_t>(std::min(kDeep, all.bare.size())));
  const std::vector<base::Ymd> months = data::asset::notice_months();
  const data::fund::AssetAxis &axis = data::fund::asset_axis();
  const auto cancelled = [&] { return cancel.load(std::memory_order_relaxed); };

  // 一遍: 全体公告的模板数 (按模板串的指纹计) + 暴跌窗内各篇的模板
  std::vector<std::vector<Rec>> part(months.size());
  std::vector<std::unordered_map<uint64_t, uint32_t>> cnt(months.size());
  std::vector<uint64_t> tot(months.size(), 0);
  base::exec::ForkJoin ex(base::exec::fit(months.size()));
  ex.tasks(static_cast<int>(months.size()), [&](int m, int) {
    if (cancelled())
      return;
    const size_t mi = static_cast<size_t>(m);
    const data::asset::MonthNotices mn = data::asset::month_notices(months[mi]);
    for (size_t g = 0; g < mn.codes.size(); ++g) {
      const size_t id = axis.find(mn.codes[g]);
      const size_t a = id == axis.size() ? A : t.axis.sub_of(static_cast<uint32_t>(id));
      for (const data::asset::Notice &n : mn.of[g]) {
        if (n.cat == data::asset::NoticeCat::Rel)
          continue;
        std::string key = tmpl(n.title);
        ++tot[mi], ++cnt[mi][base::hash::fnv(base::hash::kFnv, key)];
        if (a == A)
          continue;
        for (const Win &w : wins[a])
          if (n.d >= w.lo && n.d <= w.hi)
            part[mi].push_back({w.table, w.crash, key, n.title, n.d, static_cast<uint32_t>(id)});
      }
    }
  });
  if (cancelled())
    return;
  prog.publish(1);
  std::unordered_map<uint64_t, uint32_t> all_cnt;
  uint64_t n_all = 0;
  for (size_t m = 0; m < months.size(); ++m) {
    n_all += tot[m];
    for (const auto &[h, n] : cnt[m])
      all_cnt[h] += n;
  }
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
    if (!x.eg)
      x.eg = &r, x.all = all_cnt[base::hash::fnv(base::hash::kFnv, r.key)];
    ++x.crash, ++n_pairs[r.table];
  }
  prog.publish(1);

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
                     pct(c.depth).c_str());
    std::vector<const Rec *> &ts = deep_titles[all.bare[i]];
    std::ranges::sort(ts, {}, [](const Rec *r) { return r->d; });
    for (size_t j = 0; j < std::min(kDeepTitles, ts.size()); ++j)
      md += base::strf("  - %s %s\n", base::dash(ts[j]->d).c_str(), ts[j]->title.c_str());
    if (ts.empty())
      md += "  - (窗内无公告)\n";
  }
}

} // namespace beta::risk::detail
