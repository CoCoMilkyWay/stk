#pragma once
#include "app/state/TaskState.hpp"

#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}
struct ImVec4;

namespace shell {

// 状态标签 (app/state/TaskState.hpp TaskStatus) 的唯一色表: 颜色只由 Kind 决定, 不允许各任务自配颜色
ImVec4 StatusColor(state::TaskStatus::Kind kind);

// 后台进度的唯一展示口径, 全部 Service 共用 (档 / 行标签见 PhaseKind / ProgressStatus):
//   TextPhase:      tab 内一段彩色阶段名
//   TextProgress:   同 TextPhase, 忙且有总量时接 done/total
void TextPhase(base::Phase p);
void TextProgress(const base::Progress &p);

// ============================================================================
// 任务节点: 左栏一行 (tabs 空 = 任务本身是叶子) 或一个可展开父节点 (tabs = 子叶子).
// 子行名可按 '/' 分组 ("组/子组/叶"): 前缀相同的相邻子行收进同一折叠节点, 行上只显示叶名;
// 组默认折起, 组内子组默认展开 (展开一层即见全部叶); 组行标签 = 组内子行聚合 (同任务行).
//
// 行接口三件套统一用 idx 寻址 (最大化对仗): idx == -1 任务行, idx >= 0 子行.
//   Status(data, idx)  -> 该行状态标签 (缺省无标签; 有子项任务只答子行, 任务行由 RowStatus 聚合)
//   Enabled(data, idx) -> 该行是否可点 (缺省可点)
//   Draw(data, idx)    -> 右栏内容 (选中行才调; 无子项任务 idx == -1)
//
// 生命周期 (对仗):
//   Init(data)    创建后立即一次, 与选中态解耦 (后台任务提前起)
//   Update(data)  每帧一次, 无论是否选中 —— 状态标签/使能在这里更新,
//                 左栏渲染同帧读取 (无一帧延迟, 无 "打开页面才更新" 的陈旧标签)
//   Draw(data, idx) 每帧一次, 仅选中任务 —— 右栏渲染 + tab 级生命周期/自动触发
//   OnExpand/OnCollapse 跨任务切换时成对触发
//   Destroy       清理一次
// ============================================================================
struct TaskHandle {
  std::string name;
  std::vector<std::string> tabs; // 空 = 任务本身是叶子
  int selected_tab = -1;         // 当前选中子行, -1 = 无子项

  // 生命周期
  std::function<void(state::SharedData &)> Init;
  std::function<void(state::SharedData &)> Update;
  std::function<void()> OnExpand;
  std::function<void()> OnCollapse;
  std::function<void()> Destroy;

  // 行接口
  std::function<state::TaskStatus(const state::SharedData &, int)> Status;
  std::function<bool(const state::SharedData &, int)> Enabled;
  std::function<void(state::SharedData &, int)> Draw;

  std::shared_ptr<void> storage;
};

// 左栏行标签的唯一入口. 有子项任务的任务行 = 子行聚合: 档位 Busy > Error > Warn > Ready > Muted
// 取最高档, 同档取首个子行的文字; Ready 档统一显示 done
state::TaskStatus RowStatus(const state::SharedData &data, const TaskHandle &t, int idx);
// 子行 [lo, hi) 的聚合标签 (任务行 = 全部子行, 组行 = 组内子行), 口径同上
state::TaskStatus SpanStatus(const state::SharedData &data, const TaskHandle &t, int lo, int hi);

// ============================================================================
// 任务树: 左栏全部状态收敛于此 (tasks + 唯一选中态), 主循环 (Run.cpp) 只持有一个 TaskTree.
// 选中叶子 = tasks[selected] + 其 selected_tab.
// ============================================================================
struct TaskTree {
  std::vector<TaskHandle> tasks;
  int selected = 0;

  // 切换选中叶子: 跨任务触发旧 OnCollapse / 新 OnExpand, 同任务内切 tab 不触发
  void Select(int task_idx, int tab_idx);
};

// Create task tree (Init 按 push 顺序立即触发一遍, 顺序即依赖: Settings 先落盘配置到内存)
TaskTree CreateAllTasks(state::SharedData &data);

// Cleanup tasks
void CleanupAllTasks(TaskTree &tree);

// 进程内重启: 全部任务 + SharedData + 进程级缓存按盘重建, 留在原选中页 (见 SharedData.hpp Reinit)
void ReinitAllTasks(TaskTree &tree, state::SharedData &data);

} // namespace shell
