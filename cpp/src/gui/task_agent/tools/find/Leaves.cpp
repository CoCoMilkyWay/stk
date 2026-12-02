// find.leaves — 查特征叶: query / n / skip → 命中的组行 (同族只差计量 / 侧 / 阈值的叶合成一行) → 列表版式; 另含 find 组公共件
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/find/Find.hpp"

#include <string_view>
#include <unordered_map>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace find {

std::string tail(const char *unit, int all, int skip, int n) {
  if (skip + n >= all)
    return {};
  return "没列完: 共 " + text::thou(all) + " " + unit + ", 接着看 skip=" + std::to_string(skip + n);
}

std::string verdict_cn(const Result &r) {
  switch (r.verdict) {
  case Verdict::Weights:
    return "有权重";
  case Verdict::Null:
    return "无权重";
  case Verdict::Pending:
    return "未评完";
  case Verdict::Unstaged:
  case Verdict::Broken:
    break;
  }
  return "没做成";
}

std::string formula(const Weight &w) { return "`" + std::string(w.sign < 0 ? "-" : "") + w.expr + "`"; }

} // namespace find

ToolOut FindLeaves(const Call &c, Seat &s) {
  const std::vector<Leaf> &leaves = s.desk.ctx().leaves;
  const std::string query = c.str("query");
  const int n = c.num("n"), skip = c.num("skip");
  text::Filter f;
  f.add(text::words(query), "", [&](size_t i) -> const std::string & { return leaves[i].hay; });
  bool loose = false;
  std::vector<const Leaf *> hits, all;
  for (const size_t i : f.hits(leaves.size(), loose))
    hits.push_back(&leaves[i]);
  for (const Leaf &l : leaves)
    all.push_back(&l);
  auto res = std::make_shared<LeavesRes>();
  ListRes &R = *res;
  if (hits.empty()) {
    R.none = true, R.gist = "无命中";
    R.pg.line("各词单独命中: " + f.alone(leaves.size()) + "; 去掉命中 0 的词或换个写法再查 (缺这类叶就用 note.feature 申请)");
    return Done(std::move(res));
  }
  const std::vector<std::vector<const Leaf *>> gs = KinGroups(hits);
  std::unordered_map<std::string_view, std::vector<const Leaf *>> kins;
  for (const std::vector<const Leaf *> &g : KinGroups(all))
    kins.emplace(g.front()->kin, g);
  const int G = static_cast<int>(gs.size());
  Tab t{{"叶", "中文名", "英文名", "TS / CS", "Cat2", "落盘值", "公式", "说明"}, {}};
  for (int i = skip; i < G && static_cast<int>(t.rows.size()) < n; ++i) {
    const Leaf &l = *gs[static_cast<size_t>(i)].front();
    const std::vector<const Leaf *> &kin = kins.at(l.kin);
    const std::string name = kin.size() == 1 ? "`" + l.code + "`" : "`" + LeafWords(l.code).first + "." + KinName(kin) + "` (" + std::to_string(kin.size()) + " 个)";
    t.rows.push_back({name, l.name_cn, l.name_en, l.kind, l.cat2.empty() ? "—" : l.cat2, l.tf.empty() ? "x" : "[" + l.tf + "]", "$" + l.formula + "$", l.desc});
  }
  const int listed = static_cast<int>(t.rows.size());
  R.gist = "命中 " + text::thou(static_cast<double>(hits.size())) + " 个叶 (" + std::to_string(G) + " 组)";
  R.pg.h3("命中").bullets({(loose ? "没有同时含全部词的叶, 放宽为含任一词 (各词单独命中: " + f.alone(leaves.size()) + "); " : std::string()) + "命中 " +
                           text::thou(static_cast<double>(hits.size())) + " 个叶, 在 " + std::to_string(G) + " 组里; 列" + (skip ? "第 " + std::to_string(skip + 1) + " 组起的 " : "前 ") +
                           std::to_string(listed) + " 组"});
  R.pg.h3("列表").h4("叶").bullets({"口径: 同族只差计量 / 侧的叶合成一行, 列写花括号式; 落盘值 x = 原量, 否则写落盘变换; 公式是原量的"}).table(std::move(t));
  if (const std::string tl = find::tail("组", G, skip, listed); !tl.empty())
    R.pg.bullets({tl});
  return Done(std::move(res));
}

std::string HeadFindLeaves(const Call &c) { return c.text(); }

Draw SampleFindLeaves(Feed &p) {
  std::vector<std::string> ws = {"close"};
  if (!p.ctx.leaves.empty())
    ws = LeafWords(p.leaf()).second;
  std::string q = p.one(ws);
  if (ws.size() > 1 && p.coin(0.5))
    q += " " + p.one(ws);
  return {.tool = Tool::FindLeaves, .args = {{"query", q}, {"n", 3 + p.below(8)}}};
}

Draw SampleFindNone(Feed &p) {
  std::vector<std::string> ws = {"close"};
  if (!p.ctx.leaves.empty())
    ws = LeafWords(p.leaf()).second;
  return {.tool = Tool::FindLeaves, .args = {{"query", p.one(ws) + " 生存分析 寿命"}}};
}

} // namespace GUI::Agent
