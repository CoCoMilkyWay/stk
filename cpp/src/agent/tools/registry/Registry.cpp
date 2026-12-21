// 工具实现表 (AGENT_TOOLS 唯一展开, 声明在 rig/Rig.hpp): 四形一律包成 开拍 (Call, Seat) → Prep; 存档复原按结果类型探 R::load
//   结果类型经 Registry.hpp ResOf: 底座 (rig/) 只经 open_tool / restore_tool 进来, 不认具体工具
#include "agent/app/tools/registry/Registry.hpp"

#include "agent/app/core/Enum.hpp"
#include "agent/app/lab/Desk.hpp"
#include "agent/app/lab/Lab.hpp"
#include "agent/app/rig/Rig.hpp"
#include "agent/app/rig/Tools.hpp"
#include "nlohmann/json.hpp"

namespace agent::app {

using json = nlohmann::ordered_json;

namespace {

using OpenFn = Prep (*)(const Call &, Seat &);

// Sync / Human: 当场交出 (Human 交的是问卷)
template <SyncSig *F>
Prep now(const Call &c, Seat &s) {
  return {F(c, s), {}};
}

// Pure: 备料 = 带上调用, 收尾 = 交出算好的结果
template <PureSig *F>
Prep pure(const Call &c, Seat &) {
  return {nullptr, [c](Bay &bay) -> Commit { return [r = F(c, bay)](ResPtr, Desk &) { return r; }; }};
}

template <Form K, auto F>
constexpr OpenFn open_of() {
  if constexpr (K == Form::Pure)
    return &pure<F>;
  else if constexpr (K == Form::Lab)
    return F;
  else
    return &now<F>;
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

#define AGENT_TOOL_SPEC(T, id, cn, F, B, Fn, A) Spec{open_of<Form::F, &Fn>(), restore_of<ResOf<Tool::T>>()},
constexpr Per<Tool, Spec> kSpecs{{{AGENT_TOOLS(AGENT_TOOL_SPEC)}}};
#undef AGENT_TOOL_SPEC

} // namespace

Prep open_tool(const Call &c, Seat &s) { return kSpecs[c.tool].open(c, s); }

RestoreFn restore_tool(Tool t) { return kSpecs[t].restore; }

} // namespace agent::app
