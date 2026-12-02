// find.library — 列正式库: query / n / skip → 同评估期、命中 query、本持有期有统计的正式因子 (中位 mono 降序) → 列表版式
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/find/Find.hpp"

namespace GUI::Agent {

using json = nlohmann::ordered_json;

ToolOut FindLibrary(const Call &c, Seat &s) {
  const std::string query = c.str("query");
  const int n = c.num("n"), skip = c.num("skip");
  std::vector<const Result *> vis;
  std::vector<std::string> hays;
  for (const Result &r : s.desk.ctx().library)
    if (r.visible)
      vis.push_back(&r), hays.push_back(HayOf(r));
  const text::Match mt = text::match(query, vis.size(), [&](size_t i) -> const std::string & { return hays[i]; });
  std::vector<const Result *> rows;
  int all = 0, none = 0; // 有统计的命中 / 本持有期无统计的命中
  for (const size_t i : mt.hits) {
    if (!vis[i]->best()) {
      ++none;
      continue;
    }
    if (all++ >= skip && static_cast<int>(rows.size()) < n)
      rows.push_back(vis[i]);
  }
  auto res = std::make_shared<Res>();
  Res &R = *res;
  if (!all) {
    if (query.empty() || !mt.hits.empty())
      R.list("共 0 个"), R.pg.line("正式库里" + std::string(query.empty() ? "" : "命中的") + "没有本持有期有统计的因子" + (none ? " (" + std::to_string(none) + " 个在本持有期无统计)" : ""));
    else
      R.none(), R.pg.line(mt.none_line());
    return Done(std::move(res));
  }
  Tab t{{"因子", "中文名", "最佳具体式", "中位 mono", "全期 mono", "rIC", "每期净多空", "模板", "思路"}, {}};
  for (const Result *r : rows) {
    const Weight &w = *r->best();
    t.rows.push_back({r->name, r->name_cn, find::formula(w), Cell(text::r3(w.score), w.score), Cell(text::r3(w.mono), w.mono), Cell(text::r4(w.ric), w.ric),
                      Cell(text::bp2(w.net) + "bp", w.net), "`" + r->tmpl + "`", r->note});
  }
  R.list("共 " + std::to_string(all) + " 个, 首个 " + rows.front()->name + " 中位 mono " + text::r3(rows.front()->best()->score));
  R.pg.h3("命中").bullets({mt.loose_note() + "正式库共 " + std::to_string(all) + " 个" + (query.empty() ? "" : "命中 \"" + query + "\"") + (none ? "; 另有 " + std::to_string(none) + " 个在本持有期无统计, 不列" : "") +
                           "; 按中位 mono 降序列" + (skip ? "第 " + std::to_string(skip + 1) + " 个起的 " : "前 ") + std::to_string(rows.size()) + " 个"});
  R.pg.h3("列表").h4("因子").bullets({"口径: 同一评估期、超额口径、算子不超上限、本持有期有统计; 可作起点接着做"}).table(std::move(t));
  if (const std::string tl = text::tail("个", all, skip, static_cast<int>(rows.size())); !tl.empty())
    R.pg.bullets({tl});
  return Done(std::move(res));
}

Draw SampleFindLibrary(Feed &p) { return {.tool = Tool::FindLibrary, .args = {{"n", 2 + p.below(8)}}}; }

} // namespace GUI::Agent
