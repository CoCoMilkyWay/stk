// 调度单元 → 结果类型 (同 AGENT_TOOLS 的结果列, Registry.cpp 对表)。失败与取消可以只交回普通 Res。
#pragma once

#include "agent/engine/rig/Action.hpp"
#include "agent/engine/rig/Tools.hpp"
#include "agent/engine/tools/ask_human/AskHuman.hpp"
#include "agent/engine/tools/eval_factor/EvalFactor.hpp"
#include "agent/engine/tools/view/View.hpp"
#include "agent/engine/tools/view_book/ViewBook.hpp"
#include "agent/engine/tools/view_stock/ViewStock.hpp"

namespace agent {

template <Tool>
struct ResFor {
  using type = Res;
};
template <>
struct ResFor<Tool::View> {
  using type = ViewRes;
};
template <>
struct ResFor<Tool::EvalFactor> {
  using type = TrialRes;
};
template <>
struct ResFor<Tool::ViewStock> {
  using type = StockRes;
};
template <>
struct ResFor<Tool::ViewBook> {
  using type = BookRes;
};
template <>
struct ResFor<Tool::AskHuman> {
  using type = AskRes;
};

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
