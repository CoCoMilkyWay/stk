#pragma once

#include <functional>
#include <memory>

namespace agent {

struct Res;
struct Bay;
class Desk;

// ---- 交右翼 Lab 的一件活: GUI → 后台计算 → GUI 收尾, 两次移交都只消费一次 ----
using ResPtr = std::shared_ptr<Res>;
using Commit = std::move_only_function<ResPtr(ResPtr, Desk &)>; // 备料的结果 → 收尾的结果 (重算两头都空); 空 = 取消了
using LabTask = std::move_only_function<Commit(Bay &)>;

} // namespace agent
