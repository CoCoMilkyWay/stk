// doc.reports — 查研报: query / n / skip → 版图 (阶段 → 流派 · 机构 · 年份 · 价值) + 研报表 → 列表版式
#include "gui/task_agent/Docs.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Bay.hpp"
#include "gui/task_agent/tools/Feed.hpp"

#include <algorithm>

namespace GUI::Agent {

using namespace docs;
using json = nlohmann::ordered_json;

namespace {

// 计数降序的前 top 项, 其余并成 "其他"
std::string top_text(const Ranks &v, size_t top) {
  std::string s;
  int rest = 0;
  for (size_t i = 0; i < v.size(); ++i) {
    if (i < top)
      s += (s.empty() ? "" : " · ") + v[i].first + " " + std::to_string(v[i].second);
    else
      rest += v[i].second;
  }
  return rest ? s + " · 其他 " + std::to_string(rest) : s;
}

} // namespace

ToolOut DocReports(const Call &c, Bay &) {
  const Lib &L = lib();
  const std::string query = c.str("query");
  const int skip = c.num("skip"), n = c.num("n");
  const text::Match mt = text::match(query, L.docs.size(), [&](size_t i) -> const std::string & { return L.docs[i].hay; });
  std::vector<size_t> hit = mt.hits;
  auto res = std::make_shared<Res>();
  Res &R = *res;
  if (hit.empty()) {
    R.none(), R.pg.line(mt.none_line());
    return Done(std::move(res));
  }
  const int H = static_cast<int>(hit.size());
  R.list("命中 " + std::to_string(H) + " 篇");
  R.pg.h3("命中").bullets({mt.loose_note() + "命中 " + std::to_string(H) + " 篇" +
                           (query.empty() ? " (全库)" : " · query " + query)});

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
  for (const docs::Stage &s : L.stages) {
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
  R.pg.h3("版图").h4("阶段 → 流派").bullets({"口径: 篇数; 一篇可落多处"}).table(std::move(tree));
  R.pg.h4("分布").table({{"维度", "分布"}, {{"机构", top_text(ranked(broker), 3)}, {"年份", ys}, {"价值", vs}}});

  std::stable_sort(hit.begin(), hit.end(), [&](size_t a, size_t b) {
    const Doc &x = L.docs[a], &y = L.docs[b];
    if (value_rank(x.value) != value_rank(y.value))
      return value_rank(x.value) < value_rank(y.value);
    return x.id > y.id;
  });
  Tab t{{"研报", "价值", "主阶段", "流派", "因子数", "结论"}, {}};
  for (int r = skip; r < H && r < skip + n; ++r) {
    const Doc &d = L.docs[hit[static_cast<size_t>(r)]];
    std::vector<std::string> aps;
    for (const std::string &a : d.approaches)
      if (std::ranges::find(aps, L.cn.at(a)) == aps.end())
        aps.push_back(L.cn.at(a));
    t.rows.push_back({"`" + d.id + "`", value_cn(d.value), d.primary, text::join(aps, " · "), std::to_string(d.factors.size()),
                      d.findings.empty() ? "—" : text::head(text::flat(d.findings[0]), kBrief)});
  }
  const int listed = static_cast<int>(t.rows.size());
  R.pg.h3("列表").h4("研报").bullets({"口径: 按价值再按年份; 结论是标注卡的第一条"}).table(std::move(t));
  if (const std::string tl = text::tail("篇", H, skip, listed); !tl.empty())
    R.pg.bullets({tl});
  return Done(std::move(res));
}

Draw SampleDocReports(Feed &p) {
  static const char *kWords[] = {"订单流", "反转", "动量", "流动性", "高频", "分钟", "撤单"};
  return {.tool = Tool::DocReports, .args = {{"query", kWords[p.below(7)]}, {"n", 3 + p.below(5)}}};
}

// 各条件都不在研报里 (放宽也零命中)
Draw SampleDocNone(Feed &) { return {.tool = Tool::DocReports, .args = {{"query", "生存分析 寿命 量子退火"}}}; }

} // namespace GUI::Agent
