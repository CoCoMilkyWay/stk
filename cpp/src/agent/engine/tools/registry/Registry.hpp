// AGENT_TOOLS 的结果列 → 展示用的类型。失败与取消可以只交回普通 Res。
#pragma once

#include "agent/engine/rig/Action.hpp"
#include "agent/engine/rig/Tools.hpp"
#include "agent/engine/tools/ask_human/AskHuman.hpp"     // IWYU pragma: export
#include "agent/engine/tools/eval_factor/EvalFactor.hpp" // IWYU pragma: export
#include "agent/engine/tools/view/View.hpp"              // IWYU pragma: export
#include "agent/engine/tools/view_book/ViewBook.hpp"     // IWYU pragma: export
#include "agent/engine/tools/view_stock/ViewStock.hpp"   // IWYU pragma: export

namespace agent {

template <Tool>
struct ResFor;
#define AGENT_TOOL_RESULT(T, id, cn, F, B, Fn, A, R) \
  template <>                                        \
  struct ResFor<Tool::T> {                           \
    using type = R;                                  \
  };
AGENT_TOOLS(AGENT_TOOL_RESULT)
#undef AGENT_TOOL_RESULT

template <Tool T>
using ResOf = typename ResFor<T>::type;

template <Tool T>
ResOf<T> *as(Act &a) {
  return a.call.tool == T ? dynamic_cast<ResOf<T> *>(a.out.res.get()) : nullptr;
}
template <Tool T>
const ResOf<T> *as(const Act &a) {
  return a.call.tool == T ? dynamic_cast<const ResOf<T> *>(a.out.res.get()) : nullptr;
}

} // namespace agent
