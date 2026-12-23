// find.tried — 列已试: query / n / skip → 本作用域可见、命中 query 的已评候选 (中位 mono 降序) → 列表版式
#include "agent/engine/lab/Desk.hpp"
#include "agent/engine/rig/Feed.hpp"
#include "agent/engine/rig/List.hpp"
#include "lib/base/text/Str.hpp"

namespace agent {

ResPtr run_find_tried(const Call &c, Seat &s) {
  std::vector<const Result *> vis;
  for (const Result &r : s.desk.results())
    if (r.visible)
      vis.push_back(&r);
  List ls(c, Mode::FindTried, "个", vis);
  std::vector<const Result *> rows; // 命中的 (已按 score 降序)
  for (const size_t i : ls.mt.hits)
    rows.push_back(vis[i]);
  if (rows.empty())
    return ls.nothing("本作用域还没有试过的候选");
  const Result &top = *rows.front();
  ResPtr res = ls.found(rows.size(), {.where = "本作用域", .noun = "候选", .order = "按中位 mono 降序", .top = ", 首个 " + top.name + (top.best() ? " 中位 mono " + text::r3(top.best()->score) : " " + std::string(def(top.verdict).out))});
  const std::vector<Result> &lib = s.desk.library();
  Tab t{{"候选", "中文名", "结局", "最佳具体式", "中位 mono", "全期 mono", "年换手", "门槛", "入库", "模板", "思路"}, {}};
  for (const Result *x : ls.page(rows)) {
    const Result &r = *x;
    const Weight *w = r.best();
    const Weight *g = gate_weight(s.gate, r);
    std::vector<std::string> miss;
    if (g && g->mono < s.gate.min)
      miss.emplace_back("全期 mono");
    if (g && g->turn >= s.gate.turn)
      miss.emplace_back("年换手");
    const bool shelved = std::ranges::any_of(lib, [&](const Result &l) { return l.file == r.file; });
    t.rows.push_back({r.name, r.name_cn, def(r.verdict).out, w ? "`" + w->expr + "`" : "—", w ? Cell(text::r3(w->score), w->score) : Cell("—"),
                      w ? Cell(text::r3(w->mono), w->mono) : Cell("—"), w ? Cell(text::fmt("%.0f", w->turn), w->turn) : Cell("—"),
                      !g ? std::string("—") : miss.empty() ? std::string("达")
                                                           : "未达 (" + base::str::join(miss, " · ") + ")",
                      shelved ? "已在库" : "—", "`" + r.tmpl + "`", r.note});
  }
  ls.table(*res, "候选",
           {"结局 = 有权重 / 无权重 / 未评完 / 没做成; 只有 \"有权重\" 才有具体式与 mono", "年换手 = 两端单边换手的年化倍数 (最佳权重)",
            "门槛 = 同一权重全期 mono ≥ " + text::num(s.gate.min) + " 且年换手 < " + text::num(s.gate.turn) + " 倍; 未达写差在哪条", "入库 = 已在正式库 (前次会话入的, finish 不再收)"},
           std::move(t));
  return res;
}

template <>
Draw sample<Mode::FindTried>(Feed &p) { return {.tool = Tool::FindTried, .args = {{"n", 3 + p.below(8)}}}; }

} // namespace agent
