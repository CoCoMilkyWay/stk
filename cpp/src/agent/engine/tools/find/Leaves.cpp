// find.leaves — 查特征叶: query / n / skip → 命中的组行 (同族只差计量 / 侧 / 阈值的叶合成一行) → 列表版式
#include "agent/engine/lab/Desk.hpp"
#include "agent/engine/rig/Feed.hpp"
#include "agent/engine/rig/List.hpp"

#include <string_view>
#include <unordered_map>

namespace agent {

ResPtr run_find_leaves(const Call &c, Seat &s) {
  const std::vector<Leaf> &leaves = s.desk.ctx()->leaves;
  List ls(c, Mode::FindLeaves, "组", leaves);
  std::vector<const Leaf *> hits, all;
  for (const size_t i : ls.mt.hits)
    hits.push_back(&leaves[i]);
  for (const Leaf &l : leaves)
    all.push_back(&l);
  const std::vector<std::vector<const Leaf *>> gs = kin_groups(hits);
  if (gs.empty())
    return ls.nothing("没有开放的叶", " (缺这类叶就用 note.feature 申请)");
  std::unordered_map<std::string_view, std::vector<const Leaf *>> kins;
  for (const std::vector<const Leaf *> &g : kin_groups(all))
    kins.emplace(g.front()->kin, g);
  ResPtr r = ls.found(gs.size(), {.where = "开放的叶", .aside = " (" + base::thou(static_cast<double>(hits.size())) + " 个叶)"});
  Tab t{{"叶", "中文名", "英文名", "TS / CS", "Cat2", "落盘值", "公式", "说明"}, {}};
  for (const std::vector<const Leaf *> &g : ls.page(gs)) {
    const Leaf &l = *g.front();
    const std::vector<const Leaf *> &kin = kins.at(l.kin);
    const std::string name = kin.size() == 1 ? "`" + l.code + "`" : "`" + leaf_words(l.code).first + "." + kin_name(kin) + "` (" + std::to_string(kin.size()) + " 个)";
    t.rows.push_back({name, l.name_cn, l.name_en, l.kind, l.cat2.empty() ? "— (按数据定: view 的分布 · 叶)" : l.cat2, l.tf.empty() ? "x" : "[" + l.tf + "]", "$" + l.formula + "$", l.desc});
  }
  ls.table(*r, "叶", {"同族只差计量 / 侧的叶合成一行, 列写花括号式", "落盘值 x = 原量, 否则写落盘变换; 公式是原量的"}, std::move(t));
  return r;
}

template <>
Draw sample<Mode::FindLeaves>(Feed &p) {
  std::vector<std::string> ws = {"close"};
  if (!p.ctx.leaves.empty())
    ws = leaf_words(p.leaf()).second;
  std::string q = p.one(ws);
  if (ws.size() > 1 && p.coin(0.5))
    q += " " + p.one(ws);
  return {.tool = Tool::FindLeaves, .args = {{"query", q}, {"n", 3 + p.below(8)}}};
}

// 各词都不在叶里 (放宽也零命中)
template <>
Draw sample<Mode::FindNone>(Feed &) { return {.tool = Tool::FindLeaves, .args = {{"query", "生存分析 寿命 量子退火"}}}; }

} // namespace agent
