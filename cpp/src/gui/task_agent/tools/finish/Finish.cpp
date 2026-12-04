// finish — 收尾: name → 入库 / 未入库 / 不提交 (会话结束) ⇄ 没收尾 (name 不是本作用域的候选或已在正式库, 会话照常)
#include "gui/task_agent/tools/finish/Finish.hpp"
#include "gui/task_agent/tools/Feed.hpp"

#include <cmath>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace {
constexpr const char *kEnd = "会话结束";
} // namespace

ResPtr Finish(const Call &c, Seat &s) {
  const std::string name = c.str("name");
  // 结局即折叠后那句; 结束会话的 (入库 / 未入库 / 不提交) 记提交与入库, 没收尾的不记 (ok=false)
  const auto out = [&](const char *outcome, std::string line, bool ended, bool adopted = false, bool kept = false) {
    auto r = std::make_shared<Res>();
    r->ok = ended;
    r->verdict = r->gist = outcome;
    r->title = outcome + (name.empty() ? "" : " " + name) + (adopted && !kept ? " (只查门槛, 不拷进正式库)" : "");
    if (ended)
      r->fx = {.submitted = name, .adopted = adopted ? name : std::string(), .finish = true};
    r->pg.line(std::move(line));
    return r;
  };
  if (name.empty())
    return out("不提交", std::string("不提交; ") + kEnd, true);
  const Result *t = s.desk.tried(name);
  if (!t)
    return out("没收尾", "name: 本作用域没有候选 " + name + " (find.tried 查名字); 会话照常, 改 name 重交", false);
  const std::string cmp = GateCmp(s.gate, *t);
  const Adopted a = s.desk.adopt(name, s.gate, s.dry());
  if (a.shelved)
    return out("没收尾", "name: `" + name + "` 已在正式库 (前次会话入的, find.tried 的入库列); 判优挑出的最好版本已在库就交 `{}` 只结束; 会话照常", false);
  if (a.ok())
    return out("入库", "`" + name + "` 达门槛 (" + cmp + "), " + (a.kept ? "已入正式库; " : "本会话只查门槛, 不拷进正式库; ") + kEnd, true, true, a.kept);
  return out("未入库", "`" + name + "` 未入库 (" + a.error + "); 留在会话记录里, " + kEnd, true);
}

namespace {
// 提交最好的候选, 门槛改写到它最佳权重的全期 mono 下侧 (up = 0) / 上侧 (up = 0.01) 最近的百分位, 换手上限放到它之上 (没有候选 = 不改写, 交出去由工具报没收尾)
Draw submit(Feed &p, double up) {
  const Result *b = p.best();
  const Weight *w = b ? b->best() : nullptr;
  return {.tool = Tool::Finish,
          .args = {{"name", b ? b->name : std::string("nonexist_v1")}},
          .gate = w ? std::optional(Gate{.min = std::floor(w->mono * 100.0) / 100.0 + up, .turn = std::floor(w->turn) + 1.0}) : std::nullopt};
}
} // namespace

Draw SampleFinishSubmit(Feed &p) { return submit(p, 0.0); }
Draw SampleFinishMiss(Feed &p) { return submit(p, 0.01); }
Draw SampleFinishNone(Feed &) { return {.tool = Tool::Finish}; }
Draw SampleFinishFail(Feed &p) { return {.tool = Tool::Finish, .args = {{"name", "nonexist_v" + std::to_string(1 + p.below(99))}}}; }

} // namespace GUI::Agent
