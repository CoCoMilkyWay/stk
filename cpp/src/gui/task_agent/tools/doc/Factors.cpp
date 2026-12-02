// doc.factors — 查研报因子: query / n / skip → 版图 (类别 · 出处流派 · 数据周期 × 预测期) + 因子表 → 列表版式
#include "gui/task_agent/Docs.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Bay.hpp"
#include "gui/task_agent/tools/Feed.hpp"

#include <algorithm>
#include <cmath>

namespace GUI::Agent {

using namespace docs;
using json = nlohmann::ordered_json;

namespace {

std::string direction_cn(const std::string &d) { return d == "positive" || d == "+" ? "正" : d == "negative" || d == "-" ? "负"
                                                                                                                         : d; }

} // namespace

ToolOut DocFactors(const Call &c, Bay &) {
  const Lib &L = lib();
  const std::string query = c.str("query");
  const std::vector<std::string> ws = text::words(query);
  const int skip = c.num("skip"), n = c.num("n");
  text::Filter f;
  f.add(ws, "", [&](size_t i) -> const std::string & { return L.factors[i].hay; });
  bool loose = false;
  std::vector<size_t> hit = f.hits(L.factors.size(), loose);
  auto res = std::make_shared<FactorsRes>();
  ListRes &R = *res;
  if (hit.empty()) {
    R.none = true, R.gist = "无命中";
    R.pg.line("各条件单独命中: " + f.alone(L.factors.size()) + "; 去掉命中少的条件或换个词再查");
    return Done(std::move(res));
  }
  Count docs_n, family_n, ap_n;
  for (const size_t i : hit) {
    const docs::Factor &fa = L.factors[i];
    ++docs_n[L.docs[fa.doc].id], ++family_n[fa.family];
    for (const std::string &a : L.docs[fa.doc].l1)
      ++ap_n[L.cn.at(a)];
  }
  const int H = static_cast<int>(hit.size());
  R.gist = "命中 " + std::to_string(H) + " 个因子 (" + std::to_string(docs_n.size()) + " 篇)";
  R.pg.h3("命中").bullets({(loose ? "没有同时含全部词的, 放宽为含任一词 (各条件单独命中: " + f.alone(L.factors.size()) + "); " : std::string()) + "命中 " + std::to_string(H) + " 个因子 (出自 " +
                           std::to_string(docs_n.size()) + " 篇)" + (query.empty() ? " (全库)" : " · query " + query)});
  R.pg.h3("版图").h4("类别与流派").table({{"维度", "分布"}, {{"类别", ranked_text(ranked(family_n), kTop)}, {"出处流派", ranked_text(ranked(ap_n), kTop)}}});

  const Choices ps = periods();
  const size_t P = ps.size();
  std::vector<int> m(P * P, 0);
  std::vector<bool> row(P, false), col(P, false);
  for (const size_t i : hit) {
    const docs::Factor &fa = L.factors[i];
    const size_t h = period_ix(fa.horizon);
    for (const std::string &p : fa.period) {
      const size_t r = period_ix(p);
      ++m[r * P + h], row[r] = col[h] = true;
    }
  }
  Tab grid{{"数据周期 \\ 预测期"}, {}};
  for (size_t h = 0; h < P; ++h)
    if (col[h])
      grid.head.push_back(period_cn(std::string(ps[h])));
  for (size_t r = 0; r < P; ++r) {
    if (!row[r])
      continue;
    std::vector<Cell> v{period_cn(std::string(ps[r]))};
    for (size_t h = 0; h < P; ++h)
      if (col[h])
        v.emplace_back(m[r * P + h] ? std::to_string(m[r * P + h]) : std::string("·"));
    grid.rows.push_back(std::move(v));
  }
  R.pg.h4("数据周期 × 预测期").bullets({"口径: 因子数; · = 没有"}).table(std::move(grid));

  const auto key = [](const docs::Factor &fa) { return std::fabs(std::isfinite(fa.stats[1]) ? fa.stats[1] : fa.stats[0]); };
  std::stable_sort(hit.begin(), hit.end(), [&](size_t a, size_t b) {
    const double ka = key(L.factors[a]), kb = key(L.factors[b]);
    if (std::isfinite(ka) != std::isfinite(kb))
      return std::isfinite(ka);
    if (std::isfinite(ka) && ka != kb)
      return ka > kb;
    return L.docs[L.factors[a].doc].id > L.docs[L.factors[b].doc].id;
  });
  Tab t{{"因子", "方向", "数据周期 → 预测期", "原文统计", "出处", "公式"}, {}};
  for (int r = skip; r < H && r < skip + n; ++r) {
    const docs::Factor &fa = L.factors[hit[static_cast<size_t>(r)]];
    std::vector<std::string> pc;
    for (const std::string &p : fa.period)
      pc.push_back(period_cn(p));
    t.rows.push_back({fa.name, direction_cn(fa.direction), text::join(pc, " + ") + " → " + period_cn(fa.horizon), stats_of(fa.stats), "`" + L.docs[fa.doc].id + "`",
                      "$" + text::head(text::flat(fa.formula), kBrief * 2) + "$"});
  }
  const int listed = static_cast<int>(t.rows.size());
  R.pg.h3("列表").h4("因子").bullets({"口径: 统计是原文在其股票池与预测期上的数, 只看机制"}).table(std::move(t));
  if (skip + listed < H)
    R.pg.bullets({"没列完: 共 " + std::to_string(H) + " 个, 接着看 skip=" + std::to_string(skip + listed)});
  return Done(std::move(res));
}

std::string HeadDocFactors(const Call &c) { return c.text(); }

Draw SampleDocFactors(Feed &p) {
  static const char *kWords[] = {"主动买", "反转", "动量", "流动性", "大单", "波动"};
  return {.tool = Tool::DocFactors, .args = {{"query", kWords[p.below(6)]}, {"n", 3 + p.below(5)}}};
}

} // namespace GUI::Agent
