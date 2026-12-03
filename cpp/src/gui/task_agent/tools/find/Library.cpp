// find.library — 列正式库: query / n / skip → 同评估期、命中 query、本持有期有统计的正式因子 (中位 mono 降序) → 列表版式
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/List.hpp"

namespace GUI::Agent {

ResPtr FindLibrary(const Call &c, Seat &s) {
  std::vector<const Result *> vis;
  std::vector<std::string> hays;
  for (const Result &r : s.desk.ctx().library)
    if (r.visible)
      vis.push_back(&r), hays.push_back(HayOf(r));
  List ls(c, "个", vis.size(), [&](size_t i) -> const std::string & { return hays[i]; });
  std::vector<const Result *> rows; // 命中里本持有期有统计的
  for (const size_t i : ls.mt.hits)
    if (vis[i]->best())
      rows.push_back(vis[i]);
  const int none = static_cast<int>(ls.mt.hits.size() - rows.size()); // 命中里本持有期无统计的
  const std::string more = none ? "; 另有 " + std::to_string(none) + " 个在本持有期无统计, 不列" : "";
  ls.all = static_cast<int>(rows.size());
  if (!ls.all)
    return ls.nothing("正式库里" + std::string(ls.query.empty() ? "" : "命中的") + "没有本持有期有统计的因子" + more);
  Tab t{{"因子", "中文名", "最佳具体式", "中位 mono", "全期 mono", "rIC", "每期净多空", "模板", "思路"}, {}};
  for (int i = ls.skip; i < ls.end(); ++i) {
    const Result &r = *rows[static_cast<size_t>(i)];
    const Weight &w = *r.best();
    t.rows.push_back({r.name, r.name_cn, "`" + Formula(w) + "`", Cell(text::r3(w.score), w.score), Cell(text::r3(w.mono), w.mono), Cell(text::r4(w.ric), w.ric),
                      Cell(text::bp2(w.net) + "bp", w.net), "`" + r.tmpl + "`", r.note});
  }
  const Result &top = *rows.front();
  ResPtr res = ls.found(ls.count("") + ", 首个 " + top.name + " 中位 mono " + text::r3(top.best()->score), ls.count("正式库", "因子") + more + "; 按中位 mono 降序" + ls.window());
  ls.table(*res, "因子", "同一评估期、超额口径、算子不超上限、本持有期有统计; 可作起点接着做", std::move(t));
  return res;
}

Draw SampleFindLibrary(Feed &p) { return {.tool = Tool::FindLibrary, .args = {{"n", 2 + p.below(8)}}}; }

} // namespace GUI::Agent
