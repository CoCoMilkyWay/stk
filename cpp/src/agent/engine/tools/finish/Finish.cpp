// finish — 收尾: name → 入库 / 未入库 / 不提交 (会话结束) ⇄ 没收尾 (name 不是本作用域的候选 / 已在正式库 / 与正式库的因子同式, 会话照常)
#include "agent/engine/tools/finish/Finish.hpp"
#include "agent/engine/lab/Desk.hpp"
#include "agent/engine/rig/Action.hpp"
#include "agent/engine/rig/Feed.hpp"

#include <cassert>
#include <cmath>
#include <utility>

namespace agent {

using json = nlohmann::ordered_json;

namespace {
constexpr const char *kEnd = "会话结束";
} // namespace

Prep run_finish(const Call &c, Seat &s) {
  const std::string name = c.str("name");
  // 模式的中文名即结局与折叠后那句; 结束会话的 (入库 / 未入库 / 不提交) 记提交与入库, 没收尾的不记 (ok=false)
  const auto out = [&](Mode m, std::string line, bool dry = false) {
    auto r = std::make_shared<Res>();
    r->mode = m, r->ok = m != Mode::FinishFail;
    r->gist = def(m).cn;
    r->title = def(m).cn + (name.empty() ? "" : " " + name) + (dry ? " (只查门槛, 不拷进正式库)" : "");
    if (r->ok)
      r->fx = {.submitted = name, .adopted = m == Mode::FinishSubmit, .finish = true};
    r->pg.line(std::move(line));
    return Prep{.res = std::move(r)};
  };
  if (name.empty())
    return out(Mode::FinishNone, std::string("不提交; ") + kEnd);
  const Adopted a = s.desk.check_adopt(name, s.gate, s.dry());
  switch (a.is) {
  case Adopt::Absent:
    return out(Mode::FinishFail, "name: " + a.why + " (find.tried 查名字); 会话照常, 改 name 重交");
  case Adopt::Shelved:
    return out(Mode::FinishFail, "name: `" + name + "` 已在正式库 (前次会话入的, find.tried 的入库列); 判优挑出的最好版本已在库就交 `{}` 只结束; 会话照常");
  case Adopt::Twin:
    return out(Mode::FinishFail, "name: `" + name + "` " + a.why + ", 不能入库; 换一个不同式的版本重交, 没有就交 `{}` 只结束; 会话照常");
  case Adopt::Missed:
    return out(Mode::FinishMiss, "`" + name + "` 未入库 (" + a.why + "); 留在会话记录里, " + kEnd);
  case Adopt::Passed:
  case Adopt::Ready: {
    const bool dry = a.is == Adopt::Passed;
    Prep p = out(Mode::FinishSubmit, "`" + name + "` 达门槛 (" + gate_cmp(s.gate, *a.r) + "), " + (dry ? "本会话只查门槛, 不拷进正式库; " : "已入正式库; ") + kEnd, dry);
    if (!dry)
      p.task = s.desk.publish(*a.r, s.gate, std::move(p.res));
    return p;
  }
  }
  assert(false && "未知提交结局");
  return {};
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

template <>
Draw sample<Mode::FinishSubmit>(Feed &p) { return submit(p, 0.0); }
template <>
Draw sample<Mode::FinishMiss>(Feed &p) { return submit(p, 0.01); }
template <>
Draw sample<Mode::FinishNone>(Feed &) { return {.tool = Tool::Finish}; }
template <>
Draw sample<Mode::FinishFail>(Feed &p) { return {.tool = Tool::Finish, .args = {{"name", "nonexist_v" + std::to_string(1 + p.below(99))}}}; }

} // namespace agent
