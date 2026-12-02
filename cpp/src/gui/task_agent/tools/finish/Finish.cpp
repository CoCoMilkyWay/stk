// finish — 收尾: name → 入库 / 未入库 / 不提交 (会话结束) ⇄ 没收尾 (name 不是本作用域的候选, 会话照常)
#include "gui/task_agent/tools/finish/Finish.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"

#include <cmath>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace {
constexpr const char *kEnd = "本条回复的调用做完后会话结束";

// 候选各权重里门槛量最高的
double gate_best(const Result &r) {
  double g = NAN;
  for (const Weight &w : r.ws)
    if (w.has && !(gate_of(w) <= g))
      g = gate_of(w);
  return g;
}
} // namespace

ToolOut Finish(const Call &c, Seat &s) {
  const std::string name = c.str("name");
  const bool dry = s.dry() || s.desk.test();
  auto r = std::make_shared<Res>();
  // 结局即折叠后那句; 结束会话的 (入库 / 未入库 / 不提交) 记提交与入库, 没收尾的不记 (ok=false)
  const auto out = [&](const char *outcome, std::string line, bool ended, bool adopted = false) {
    r->verdict = r->gist = outcome;
    r->title = outcome + (name.empty() ? "" : " " + name) + (dry && adopted ? " (只查门槛, 不拷进正式库)" : "");
    if (ended)
      r->fx = {.submitted = name, .adopted = adopted ? name : std::string(), .finish = true};
    r->pg.line(std::move(line));
    return Done(std::move(r), ended);
  };
  if (name.empty())
    return out("不提交", std::string("不提交; ") + kEnd, true);
  const Result *t = s.desk.tried(name);
  if (!t)
    return out("没收尾", "name: 本作用域没有候选 " + name + " (find.tried 查名字); 会话照常, 改 name 重交", false);
  const Result cand = *t;
  const std::string why = s.desk.adopt(name, s.gate, s.dry()).error;
  const double g = gate_best(cand);
  const std::string gate = text::num(s.gate.min);
  if (why.empty())
    return out("入库", "`" + name + "` 达门槛 (" + kGateName + " " + text::r3(g) + " ≥ " + gate + "), " + (dry ? "本会话只查门槛, 不拷进正式库; " : "已入正式库; ") + kEnd, true, true);
  const std::string miss = !cand.best() ? std::string("本持有期无权重") : std::isfinite(g) && g < s.gate.min ? "最佳权重未达入库门槛, " + std::string(kGateName) + " " + text::r3(g) + " < " + gate
                                                                                                             : why;
  return out("未入库", "`" + name + "` 未入库: " + miss + "; 留在会话记录里, " + kEnd, true);
}

namespace {
std::string some_cand(Feed &p) {
  const Result *b = p.best();
  return b ? b->name : std::string("nonexist_v1");
}
} // namespace

// 入库 / 未入库: 门槛改写到最好的候选的门槛量两侧最近的百分位 (没有候选 = 不改写, 交出去由工具报没收尾)
Draw SampleFinishSubmit(Feed &p) {
  const Result *b = p.best();
  return {.tool = Tool::Finish, .args = {{"name", some_cand(p)}}, .gate = b ? std::optional(std::floor(gate_best(*b) * 100.0) / 100.0) : std::nullopt};
}
Draw SampleFinishMiss(Feed &p) {
  const Result *b = p.best();
  return {.tool = Tool::Finish, .args = {{"name", some_cand(p)}}, .gate = b ? std::optional(std::floor(gate_best(*b) * 100.0) / 100.0 + 0.01) : std::nullopt};
}
Draw SampleFinishNone(Feed &) { return {.tool = Tool::Finish}; }
Draw SampleFinishFail(Feed &p) { return {.tool = Tool::Finish, .args = {{"name", "nonexist_v" + std::to_string(1 + p.below(99))}}}; }

} // namespace GUI::Agent
