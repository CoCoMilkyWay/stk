// find.tried — 列已试: query / n / skip → 本作用域可见、命中 query 的已评候选 (中位 mono 降序) → 列表版式
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/find/Find.hpp"

namespace GUI::Agent {

using json = nlohmann::ordered_json;

ToolOut FindTried(const Call &c, Seat &s) {
  const std::string query = c.str("query");
  const int n = c.num("n"), skip = c.num("skip");
  const std::vector<std::string> ws = text::words(query);
  std::vector<const Result *> rows;
  int all = 0;
  for (const Result &r : s.desk.results())
    if (r.visible && Hits(r, ws) && all++ >= skip && static_cast<int>(rows.size()) < n)
      rows.push_back(&r);
  auto res = std::make_shared<TriedRes>();
  ListRes &R = *res;
  const std::string gate = text::num(s.gate.min);
  Tab t{{"候选", "中文名", "结局", "最佳具体式", "中位 mono", "全期 mono", "门槛", "模板", "思路"}, {}};
  for (const Result *r : rows) {
    const Weight *w = r->best();
    const bool pass = w && GateMiss(s.gate, *r).empty();
    t.rows.push_back({r->name, r->name_cn, find::verdict_cn(*r), w ? find::formula(*w) : "—", w ? Cell(text::r3(w->score), w->score) : Cell("—"),
                      w ? Cell(text::r3(w->mono), w->mono) : Cell("—"), w ? std::string(pass ? "达 (≥ " : "未达 (< ") + gate + ")" : "—", "`" + r->tmpl + "`", r->note});
  }
  const std::string head = query.empty() ? "本作用域共 " + std::to_string(all) + " 个候选" : "本作用域 " + std::to_string(all) + " 个候选命中 \"" + query + "\"";
  R.gist = "共 " + std::to_string(all) + " 个" + (rows.empty() ? "" : ", 首个 " + rows.front()->name + (rows.front()->best() ? " 中位 mono " + text::r3(rows.front()->best()->score) : " " + find::verdict_cn(*rows.front())));
  if (!all) {
    R.none = !query.empty();
    R.gist = R.none ? "无命中" : "共 0 个";
    R.pg.line(R.none ? "没有命中 \"" + query + "\" 的候选; 去掉一个词或不给 query 再看" : "本作用域还没有试过的候选");
    return Done(std::move(res));
  }
  R.pg.h3("命中").bullets({head + "; 按中位 mono 降序列" + (skip ? "第 " + std::to_string(skip + 1) + " 个起的 " : "前 ") + std::to_string(rows.size()) + " 个"});
  R.pg.h3("列表").h4("候选").bullets({"口径: 结局 = 有权重 / 无权重 / 没做成; 门槛 = 全期 mono 对入库门槛 " + gate + "; 只有 \"有权重\" 才有具体式与 mono"}).table(std::move(t));
  if (const std::string tl = find::tail("个", all, skip, static_cast<int>(rows.size())); !tl.empty())
    R.pg.bullets({tl});
  return Done(std::move(res));
}

std::string HeadFindTried(const Call &c) { return c.text(); }

Draw SampleFindTried(Feed &p) { return {.tool = Tool::FindTried, .args = {{"n", 3 + p.below(8)}}}; }

} // namespace GUI::Agent
