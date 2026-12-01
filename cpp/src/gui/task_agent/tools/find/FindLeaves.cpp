// find.leaves — 查特征叶: 输入 query / n / skip → LeavesRes (命中的组行) → 原文; 展示见 ui/find/FindLeaves.cpp
#include "gui/task_agent/Prompt.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/Find.hpp"

#include <string_view>
#include <unordered_map>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

std::string LeavesRes::text() const {
  if (!hit)
    return "(无命中; 各词单独命中: " + alone + "; 换个写法或少给几个词)\n";
  text::Table tbl({"叶", "中文名", "公式 (原量 x)", "说明", "落盘值"});
  for (const Row &r : rows)
    tbl.add({r.leaf, r.name_cn, r.formula, r.desc, r.value});
  return (loose ? "没有同时含全部词的叶, 下列含其中任一词 (各词单独命中: " + alone + "). " : std::string()) + "命中 " + std::to_string(hit) + " 个叶, 在 " +
         std::to_string(groups) + " 组里\n\n" + tbl.str() + ListTail(groups, skip, static_cast<int>(rows.size()));
}

std::string LeavesRes::title() const {
  return "`" + query + "` · " + (!hit ? std::string("无命中") : std::string(loose ? "放宽后" : "") + "命中 " + std::to_string(hit) + " 个叶 (" + std::to_string(groups) + " 组)");
}

ToolOut FindLeaves(const Call &c, Seat &s) {
  const std::vector<Leaf> &leaves = s.desk.ctx().leaves;
  const std::string query = c.str("query");
  const int n = c.num("n");
  text::Filter f;
  f.add(text::words(query), "", [&](size_t i) -> const std::string & { return leaves[i].hay; });
  bool loose = false;
  std::vector<const Leaf *> hits, all;
  for (const size_t i : f.hits(leaves.size(), loose))
    hits.push_back(&leaves[i]);
  for (const Leaf &l : leaves)
    all.push_back(&l);
  auto res = std::make_shared<LeavesRes>();
  LeavesRes &R = *res;
  R.query = query, R.skip = c.num("skip"), R.hit = hits.size(), R.loose = loose;
  if (loose || hits.empty())
    R.alone = f.alone(leaves.size());
  if (hits.empty())
    return Done(std::move(res));
  const std::vector<std::vector<const Leaf *>> gs = KinGroups(hits);
  std::unordered_map<std::string_view, std::vector<const Leaf *>> kins;
  for (const std::vector<const Leaf *> &g : KinGroups(all))
    kins.emplace(g.front()->kin, g);
  R.groups = static_cast<int>(gs.size());
  for (size_t i = static_cast<size_t>(R.skip); i < gs.size() && R.rows.size() < static_cast<size_t>(n); ++i) {
    const Leaf &l = *gs[i].front();
    const std::vector<const Leaf *> &kin = kins.at(l.kin);
    const std::string name = kin.size() == 1 ? l.code : LeafWords(l.code).first + "." + KinName(kin) + " (" + std::to_string(kin.size()) + " 个; 下列按 " + LeafCol(l.code) + ")";
    R.rows.push_back({name, l.name_cn, l.formula, l.desc, l.tf.empty() ? "x" : l.tf_def});
  }
  return Done(std::move(res));
}

json SampleFindLeaves(Feed &p) {
  std::string q = "close";
  if (!p.ctx.leaves.empty()) {
    const std::vector<std::string> ws = LeafWords(p.leaf()).second;
    q = p.one(ws);
  }
  return {{"query", q}, {"n", 10 + p.below(21)}};
}

} // namespace GUI::Agent
