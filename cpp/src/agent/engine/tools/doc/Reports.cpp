// doc.reports — 查研报: query / n / skip → 版图 (阶段 → 流派 · 机构 · 年份 · 价值) + 研报表 → 列表版式
#include "agent/engine/rig/Feed.hpp"
#include "agent/engine/rig/List.hpp"
#include "agent/engine/tools/doc/Corpus.hpp"
#include "lib/base/text/Str.hpp"

#include <algorithm>

namespace agent {

using namespace corpus;

ResPtr run_doc_reports(const Call &c, Bay &) {
  const Lib &L = lib();
  List ls(c, Mode::DocReports, "篇", L.docs);
  std::vector<size_t> hit = ls.mt.hits;
  if (hit.empty())
    return ls.nothing("研报库是空的");
  ResPtr res = ls.found(hit.size(), {.where = "研报库", .order = "按价值再按年份"});
  Res &R = *res;

  Count st, apn, broker, year, value;
  for (const size_t i : hit) {
    const Doc &d = L.docs[i];
    for (const std::string &s : d.stages)
      ++st[s];
    for (const std::string &a : d.approaches)
      ++apn[a];
    ++broker[d.broker], ++year[std::to_string(d.year)], ++value[value_cn(d.value)];
  }
  Tab tree{{"阶段", "篇数", "流派 (篇数)"}, {}};
  for (const corpus::Stage &s : L.stages) {
    if (!st.count(s.code))
      continue;
    Count sub;
    for (const std::string &a : s.approaches)
      if (apn.count(a))
        sub[L.cn.at(a)] = apn[a];
    tree.rows.push_back({s.code, std::to_string(st[s.code]), ranked_text(ranked(sub), kTop)});
  }
  std::string ys;
  for (const auto &[y, k] : year)
    ys += (ys.empty() ? "" : " · ") + y + " " + std::to_string(k);
  std::string vs;
  for (const char *v : {"高", "中", "低"})
    if (value.count(v))
      vs += (vs.empty() ? "" : " · ") + std::string(v) + " " + std::to_string(value[v]);
  R.pg.h3("版图").h4("阶段 → 流派").bullets({how_of({"篇数; 一篇可落多处"})}).table(std::move(tree));
  R.pg.h4("分布").table({{"维度", "分布"}, {{"机构", ranked_text(ranked(broker), 3)}, {"年份", ys}, {"价值", vs}}});

  std::stable_sort(hit.begin(), hit.end(), [&](size_t a, size_t b) {
    const Doc &x = L.docs[a], &y = L.docs[b];
    if (value_rank(x.value) != value_rank(y.value))
      return value_rank(x.value) < value_rank(y.value);
    return x.id > y.id;
  });
  Tab t{{"研报", "价值", "主阶段", "流派", "因子数", "结论"}, {}};
  for (const size_t i : ls.page(hit)) {
    const Doc &d = L.docs[i];
    std::vector<std::string> aps;
    for (const std::string &a : d.approaches)
      if (std::ranges::find(aps, L.cn.at(a)) == aps.end())
        aps.push_back(L.cn.at(a));
    t.rows.push_back({"`" + d.id + "`", value_cn(d.value), d.primary, base::str::join(aps, " · "), std::to_string(d.factors.size()),
                      d.findings.empty() ? "—" : base::str::head(base::str::flat(d.findings[0]), kBrief)});
  }
  ls.table(R, "研报", {"结论是标注卡的第一条"}, std::move(t));
  return res;
}

template <>
Draw sample<Mode::DocReports>(Feed &p) {
  static const char *kWords[] = {"订单流", "反转", "动量", "流动性", "高频", "分钟", "撤单"};
  return {.tool = Tool::DocReports, .args = {{"query", kWords[p.below(7)]}, {"n", 3 + p.below(5)}}};
}

// 各条件都不在研报里 (放宽也零命中)
template <>
Draw sample<Mode::DocNone>(Feed &) { return {.tool = Tool::DocReports, .args = {{"query", "生存分析 寿命 量子退火"}}}; }

} // namespace agent
