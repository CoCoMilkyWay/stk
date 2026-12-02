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

std::string FinishRes::title() const { return outcome + (name.empty() ? "" : " " + name) + (dry && adopted ? " (只查门槛, 不拷进正式库)" : ""); }

Effect FinishRes::effect() const {
  if (!ended)
    return {};
  return {.submitted = name, .adopted = adopted ? name : std::string(), .finish = true};
}

ToolOut Finish(const Call &c, Seat &s) {
  auto r = std::make_shared<FinishRes>();
  r->name = c.str("name"), r->dry = s.dry || s.desk.test();
  if (r->name.empty()) {
    r->outcome = "不提交";
    r->pg.line(std::string("不提交; ") + kEnd);
    return Done(std::move(r));
  }
  const Result *t = s.desk.tried(r->name);
  if (!t) {
    r->ended = false, r->outcome = "没收尾";
    r->pg.line("name: 本作用域没有候选 " + r->name + " (find.tried 查名字); 会话照常, 改 name 重交");
    return Done(std::move(r), false);
  }
  const Result cand = *t;
  const std::string why = s.desk.adopt(r->name, s.gate, s.dry).error;
  const double g = gate_best(cand);
  const std::string gate = text::num(s.gate.min);
  if (why.empty()) {
    r->adopted = true, r->outcome = "入库";
    r->pg.line("`" + r->name + "` 达门槛 (" + kGateName + " " + text::r3(g) + " ≥ " + gate + "), 已入正式库; " + kEnd);
  } else {
    r->outcome = "未入库";
    const std::string miss = !cand.best() ? std::string("本持有期无权重") : std::isfinite(g) && g < s.gate.min ? "最佳权重未达入库门槛, " + std::string(kGateName) + " " + text::r3(g) + " < " + gate
                                                                                                               : why;
    r->pg.line("`" + r->name + "` 未入库: " + miss + "; 留在会话记录里, " + kEnd);
  }
  return Done(std::move(r));
}

std::string HeadFinish(const Call &c) { return c.text(); }

namespace {
std::string some_cand(Feed &p) {
  const Result *b = p.best();
  return b ? b->name : std::string("nonexist_v1");
}
} // namespace

Draw SampleFinishSubmit(Feed &p) { return {.tool = Tool::Finish, .args = {{"name", some_cand(p)}}, .gate = -1.0}; }
Draw SampleFinishMiss(Feed &p) { return {.tool = Tool::Finish, .args = {{"name", some_cand(p)}}, .gate = 2.0}; }
Draw SampleFinishNone(Feed &) { return {.tool = Tool::Finish}; }
Draw SampleFinishFail(Feed &p) { return {.tool = Tool::Finish, .args = {{"name", "nonexist_v" + std::to_string(1 + p.below(99))}}}; }

} // namespace GUI::Agent
