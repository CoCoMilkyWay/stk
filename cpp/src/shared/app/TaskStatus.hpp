#pragma once

#include <cstdint>
#include <string>

namespace base {
enum class Phase : uint8_t;
struct Progress;
} // namespace base

namespace state {

// ============================================================================
// 状态标签: 左栏每行名字后的 [text] 彩色标签.
// 文字各任务自定义 (支持动态进度如 "encoding 45%"), 颜色只由 Kind 决定 (shared/gui/task/Task.hpp status_color 一张色表).
// ============================================================================
struct TaskStatus {
  enum class Kind { // 声明序 = 聚合档位 (后者压前者)
    None,           // 无标签
    Muted,          // 灰: 前置未满足 / 已取消 / 背景常态 (waiting / cancelled / live)
    Ready,          // 绿: 产物齐全 (done / selected)
    Warn,           // 黄: 需要用户点一下 (pending / unselected / no key / N broken)
    Error,          // 红: 出错 (failed / sniff failed / no data / N failed)
    Busy,           // 紫: 进行中, 动词 -ing (+ 百分比) (syncing / encoding 45% / cancelling)
  };
  Kind kind = Kind::None;
  std::string text;
  bool quiet = false; // 进行中但不弹进度气泡 (随交互的短读, 如选中标的时行情读价格库; 后台例行的一拍, 如实盘因子逐拍打分 / 券商定时刷新)
};

// 后台进度 (lib/base/thread/Progress.hpp) → 状态标签: phase_kind 阶段的档 (Idle / Cancelled 灰 / 忙 紫 / Done 绿); progress_status 行标签 = 阶段名 (忙时有 verb 则换成 verb) + 忙且有总量时百分比; Idle 无标签; 带业务结论的 Done (broken / failed) 由调用方先判
TaskStatus::Kind phase_kind(base::Phase p);
TaskStatus progress_status(const base::Progress &p, const char *verb = nullptr);

} // namespace state
