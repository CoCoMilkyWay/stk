// 任务行协议 (左栏一行的接口 + 状态标签的色表): 各任务与外壳 (shell/gui/window/Tasks.hpp 任务树) 同认这一份
#pragma once
#include "lib/state/TaskState.hpp"

#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}
struct ImVec4;

namespace kit {

// 状态标签 (lib/state/TaskState.hpp TaskStatus) 的唯一色表: 颜色只由 Kind 决定, 不允许各任务自配颜色
ImVec4 status_color(state::TaskStatus::Kind kind);

// 后台进度的唯一展示口径, 全部 Service 共用 (档 / 行标签见 phase_kind / progress_status):
//   text_phase:      tab 内一段彩色阶段名
//   text_progress:   同 text_phase, 忙且有总量时接 done/total
void text_phase(base::Phase p);
void text_progress(const base::Progress &p);

// ============================================================================
// 任务节点: 左栏一行 (tabs 空 = 任务本身是叶子) 或一个可展开父节点 (tabs = 子叶子).
// 子行名可按 '/' 分组 ("组/子组/叶"): 前缀相同的相邻子行收进同一折叠节点, 行上只显示叶名;
// 组默认折起, 组内子组默认展开 (展开一层即见全部叶); 组行标签 = 组内子行聚合 (同任务行).
//
// 行接口三件套统一用 idx 寻址 (最大化对仗): idx == -1 任务行, idx >= 0 子行.
//   status(data, idx)  -> 该行状态标签 (缺省无标签; 有子项任务只答子行, 任务行由 row_status 聚合)
//   enabled(data, idx) -> 该行是否可点 (缺省可点)
//   draw(data, idx)    -> 右栏内容 (选中行才调; 无子项任务 idx == -1)
//
// 生命周期 (对仗):
//   init(data)    创建后立即一次, 与选中态解耦 (后台任务提前起)
//   update(data)  每帧一次, 无论是否选中 —— 状态标签/使能在这里更新,
//                 左栏渲染同帧读取 (无一帧延迟, 无 "打开页面才更新" 的陈旧标签)
//   draw(data, idx) 每帧一次, 仅选中任务 —— 右栏渲染 + tab 级生命周期/自动触发
//   on_expand/on_collapse 跨任务切换时成对触发
//   destroy       清理一次
// ============================================================================
struct TaskHandle {
  std::string name;
  std::vector<std::string> tabs; // 空 = 任务本身是叶子
  int selected_tab = -1;         // 当前选中子行, -1 = 无子项

  // 生命周期
  std::function<void(state::SharedData &)> init;
  std::function<void(state::SharedData &)> update;
  std::function<void()> on_expand;
  std::function<void()> on_collapse;
  std::function<void()> destroy;

  // 行接口
  std::function<state::TaskStatus(const state::SharedData &, int)> status;
  std::function<bool(const state::SharedData &, int)> enabled;
  std::function<void(state::SharedData &, int)> draw;

  std::shared_ptr<void> storage;
};

// 左栏行标签的唯一入口. 有子项任务的任务行 = 子行聚合: 档位 Busy > Error > Warn > Ready > Muted
// 取最高档, 同档取首个子行的文字; Ready 档统一显示 done
state::TaskStatus row_status(const state::SharedData &data, const TaskHandle &t, int idx);
// 子行 [lo, hi) 的聚合标签 (任务行 = 全部子行, 组行 = 组内子行), 口径同上
state::TaskStatus span_status(const state::SharedData &data, const TaskHandle &t, int lo, int hi);

} // namespace kit
