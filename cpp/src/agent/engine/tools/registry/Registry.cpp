// 工具实现表 (AGENT_TOOLS 唯一展开, 声明在 rig/Rig.hpp): 四形一律包成 开拍 (Call, Seat) → Prep; 存档复原按结果类型探 R::load
//   结果类型经 Registry.hpp ResOf: 底座 (rig/) 只经 open_tool / restore_tool 进来, 不认具体工具
#include "agent/engine/tools/registry/Registry.hpp"

#include "agent/engine/base/Enum.hpp"
#include "agent/engine/lab/Desk.hpp"
#include "agent/engine/rig/Action.hpp"
#include "agent/engine/rig/Tools.hpp"
#include "nlohmann/json.hpp"

#include <type_traits>

namespace agent {

using json = nlohmann::ordered_json;

namespace {

using OpenFn = Prep (*)(const Call &, Seat &);

// 三种实现签名, 一种开拍。Human 与 Sync 只差何时封存。
template <Form K, auto F>
Prep open(const Call &c, Seat &s) {
  if constexpr (K == Form::Lab)
    return F(c, s);
  else if constexpr (K == Form::Pure)
    return {.task = [c](Bay &bay) -> Commit {
      return [r = F(c, bay)](ResPtr, Desk &) mutable { return std::move(r); };
    }};
  else
    return {F(c, s), {}};
}

template <class R>
constexpr RestoreFn restore_of() {
  if constexpr (requires(const Call &c, const json &j) { R::load(c, j); })
    return &R::load;
  else
    return nullptr;
}

struct Spec {
  OpenFn open;
  RestoreFn restore;
};

#define AGENT_TOOL_SPEC(T, id, cn, F, B, Fn, A, R) Spec{&open<Form::F, &Fn>, restore_of<R>()},
constexpr Per<Tool, Spec> kSpecs{{{AGENT_TOOLS(AGENT_TOOL_SPEC)}}};
#undef AGENT_TOOL_SPEC

#define AGENT_TOOL_RESULT(T, id, cn, F, B, Fn, A, R) static_assert(std::is_same_v<R, ResOf<Tool::T>>);
AGENT_TOOLS(AGENT_TOOL_RESULT)
#undef AGENT_TOOL_RESULT

} // namespace

Prep open_tool(const Call &c, Seat &s) { return kSpecs[c.tool].open(c, s); }

RestoreFn restore_tool(Tool t) { return kSpecs[t].restore; }

} // namespace agent
