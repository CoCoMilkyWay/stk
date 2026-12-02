// find.tried — 列已试: query / n / skip → 本作用域可见、命中 query 的已评候选 (中位 mono 降序) → 列表版式
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/find/Find.hpp"

namespace GUI::Agent {

using json = nlohmann::ordered_json;

ToolOut FindTried(const Call &c, Seat &s) {
  const std::string query = c.str("query");
  const int n = c.num("n"), skip = c.num("skip");
  std::vector<const Result *> vis;
  std::vector<std::string> hays;
  for (const Result &r : s.desk.results())
    if (r.visible)
      vis.push_back(&r), hays.push_back(HayOf(r));
  const text::Match mt = text::match(query, vis.size(), [&](size_t i) -> const std::string & { return hays[i]; });
  const int all = static_cast<int>(mt.hits.size());
  std::vector<const Result *> rows;
  for (int i = skip; i < all && static_cast<int>(rows.size()) < n; ++i)
    rows.push_back(vis[mt.hits[static_cast<size_t>(i)]]);
  auto res = std::make_shared<Res>();
  Res &R = *res;
  const std::string gate = text::num(s.gate.min);
  Tab t{{"候选", "中文名", "结局", "最佳具体式", "中位 mono", "全期 mono", "门槛", "模板", "思路"}, {}};
  for (const Result *r : rows) {
    const Weight *w = r->best();
    const bool pass = w && GateMiss(s.gate, *r).empty();
    t.rows.push_back({r->name, r->name_cn, find::verdict_cn(*r), w ? find::formula(*w) : "—", w ? Cell(text::r3(w->score), w->score) : Cell("—"),
                      w ? Cell(text::r3(w->mono), w->mono) : Cell("—"), w ? std::string(pass ? "达 (≥ " : "未达 (< ") + gate + ")" : "—", "`" + r->tmpl + "`", r->note});
  }
  const std::string head = query.empty() ? "本作用域共 " + std::to_string(all) + " 个候选" : "本作用域 " + std::to_string(all) + " 个候选命中 \"" + query + "\"";
  if (!all) {
    if (query.empty())
      R.list("共 0 个"), R.pg.line("本作用域还没有试过的候选");
    else
      R.none(), R.pg.line(mt.none_line());
    return Done(std::move(res));
  }
  R.list("共 " + std::to_string(all) + " 个" + (rows.empty() ? "" : ", 首个 " + rows.front()->name + (rows.front()->best() ? " 中位 mono " + text::r3(rows.front()->best()->score) : " " + find::verdict_cn(*rows.front()))));
  R.pg.h3("命中").bullets({mt.loose_note() + head + "; 按中位 mono 降序列" + (skip ? "第 " + std::to_string(skip + 1) + " 个起的 " : "前 ") + std::to_string(rows.size()) + " 个"});
  R.pg.h3("列表").h4("候选").bullets({"口径: 结局 = 有权重 / 无权重 / 没做成; 门槛 = 全期 mono 对入库门槛 " + gate + "; 只有 \"有权重\" 才有具体式与 mono"}).table(std::move(t));
  if (const std::string tl = text::tail("个", all, skip, static_cast<int>(rows.size())); !tl.empty())
    R.pg.bullets({tl});
  return Done(std::move(res));
}

Draw SampleFindTried(Feed &p) { return {.tool = Tool::FindTried, .args = {{"n", 3 + p.below(8)}}}; }

} // namespace GUI::Agent
