// Registry — 工具全表的类型面: 自有结果类型的工具 (tools/<工具>/<工具>.hpp) 登记 ResFor (其余 = Res) → ResOf<T> / as<T>
//   as<T>(act)  一步的调用是 T 时它的结构化结果 (别的工具 / 还没有结果 = 空); 只给展示与工具自己用, 底座 (Rig / 账本) 不认具体工具
#pragma once

#include "agent/app/rig/Rig.hpp"
#include "agent/app/rig/Tools.hpp"
#include "agent/app/tools/ask_human/AskHuman.hpp"
#include "agent/app/tools/eval_factor/EvalFactor.hpp"
#include "agent/app/tools/view/View.hpp"
#include "agent/app/tools/view_book/ViewBook.hpp"
#include "agent/app/tools/view_stock/ViewStock.hpp"

namespace agent::app {

template <Tool T>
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
  return a.call.tool == T ? static_cast<ResOf<T> *>(a.out.res.get()) : nullptr;
}
template <Tool T>
const ResOf<T> *as(const Act &a) {
  return a.call.tool == T ? static_cast<const ResOf<T> *>(a.out.res.get()) : nullptr;
}

} // namespace agent::app
