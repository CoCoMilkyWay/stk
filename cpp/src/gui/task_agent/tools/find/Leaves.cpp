// find.leaves — 查特征叶: query / n / skip → 命中的组行 (同族只差计量 / 侧 / 阈值的叶合成一行) → 列表版式
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/List.hpp"

#include <string_view>
#include <unordered_map>

namespace GUI::Agent {

ResPtr FindLeaves(const Call &c, Seat &s) {
  const std::vector<Leaf> &leaves = s.desk.ctx().leaves;
  List ls(c, "组", leaves.size(), [&](size_t i) -> const std::string & { return leaves[i].hay; });
  std::vector<const Leaf *> hits, all;
  for (const size_t i : ls.mt.hits)
    hits.push_back(&leaves[i]);
  for (const Leaf &l : leaves)
    all.push_back(&l);
  const std::vector<std::vector<const Leaf *>> gs = KinGroups(hits);
  ls.all = static_cast<int>(gs.size());
  if (!ls.all)
    return ls.nothing("没有开放的叶", " (缺这类叶就用 note.feature 申请)");
  std::unordered_map<std::string_view, std::vector<const Leaf *>> kins;
  for (const std::vector<const Leaf *> &g : KinGroups(all))
    kins.emplace(g.front()->kin, g);
  Tab t{{"叶", "中文名", "英文名", "TS / CS", "Cat2", "落盘值", "公式", "说明"}, {}};
  for (int i = ls.skip; i < ls.end(); ++i) {
    const Leaf &l = *gs[static_cast<size_t>(i)].front();
    const std::vector<const Leaf *> &kin = kins.at(l.kin);
    const std::string name = kin.size() == 1 ? "`" + l.code + "`" : "`" + LeafWords(l.code).first + "." + KinName(kin) + "` (" + std::to_string(kin.size()) + " 个)";
    t.rows.push_back({name, l.name_cn, l.name_en, l.kind, l.cat2.empty() ? "AUTO (view 里按数据定)" : l.cat2, l.tf.empty() ? "x" : "[" + l.tf + "]", "$" + l.formula + "$", l.desc});
  }
  const std::string n = text::thou(static_cast<double>(hits.size())) + " 个叶";
  ResPtr r = ls.found(ls.count("开放的叶") + " (" + n + ")", ls.count("开放的叶") + " (" + n + "); " + ls.window());
  ls.table(*r, "叶", "同族只差计量 / 侧的叶合成一行, 列写花括号式; 落盘值 x = 原量, 否则写落盘变换; 公式是原量的", std::move(t));
  return r;
}

Draw SampleFindLeaves(Feed &p) {
  std::vector<std::string> ws = {"close"};
  if (!p.ctx.leaves.empty())
    ws = LeafWords(p.leaf()).second;
  std::string q = p.one(ws);
  if (ws.size() > 1 && p.coin(0.5))
    q += " " + p.one(ws);
  return {.tool = Tool::FindLeaves, .args = {{"query", q}, {"n", 3 + p.below(8)}}};
}

// 各词都不在叶里 (放宽也零命中)
Draw SampleFindNone(Feed &) { return {.tool = Tool::FindLeaves, .args = {{"query", "生存分析 寿命 量子退火"}}}; }

} // namespace GUI::Agent
