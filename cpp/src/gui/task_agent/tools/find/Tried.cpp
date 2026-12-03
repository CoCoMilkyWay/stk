// find.tried — 列已试: query / n / skip → 本作用域可见、命中 query 的已评候选 (中位 mono 降序) → 列表版式
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/List.hpp"

namespace GUI::Agent {

ResPtr FindTried(const Call &c, Seat &s) {
  std::vector<const Result *> vis;
  std::vector<std::string> hays;
  for (const Result &r : s.desk.results())
    if (r.visible)
      vis.push_back(&r), hays.push_back(HayOf(r));
  List ls(c, "个", vis.size(), [&](size_t i) -> const std::string & { return hays[i]; });
  std::vector<const Result *> rows; // 命中的 (已按 score 降序)
  for (const size_t i : ls.mt.hits)
    rows.push_back(vis[i]);
  if (rows.empty())
    return ls.nothing("本作用域还没有试过的候选");
  const Result &top = *rows.front();
  ResPtr res = ls.found(rows.size(), {.where = "本作用域", .noun = "候选", .order = "按中位 mono 降序", .top = ", 首个 " + top.name + (top.best() ? " 中位 mono " + text::r3(top.best()->score) : " " + std::string(def(top.verdict).out))});
  const std::string gate = text::num(s.gate.min);
  Tab t{{"候选", "中文名", "结局", "最佳具体式", "中位 mono", "全期 mono", "门槛", "模板", "思路"}, {}};
  for (const Result *x : ls.page(rows)) {
    const Result &r = *x;
    const Weight *w = r.best();
    const bool pass = w && GateMiss(s.gate, r).empty();
    t.rows.push_back({r.name, r.name_cn, def(r.verdict).out, w ? "`" + Formula(*w) + "`" : "—", w ? Cell(text::r3(w->score), w->score) : Cell("—"),
                      w ? Cell(text::r3(w->mono), w->mono) : Cell("—"), w ? std::string(pass ? "达 (≥ " : "未达 (< ") + gate + ")" : "—", "`" + r.tmpl + "`", r.note});
  }
  ls.table(*res, "候选", "结局 = 有权重 / 无权重 / 没做成; 门槛 = 全期 mono 对入库门槛 " + gate + "; 只有 \"有权重\" 才有具体式与 mono", std::move(t));
  return res;
}

Draw SampleFindTried(Feed &p) { return {.tool = Tool::FindTried, .args = {{"n", 3 + p.below(8)}}}; }

} // namespace GUI::Agent
