#pragma once
#include "shared/gui/task/Task.hpp"

#include <vector>

namespace shell::gui {

// ============================================================================
// 任务树: 左栏全部状态收敛于此 (tasks + 唯一选中态), 主循环 (Run.cpp) 只持有一个 TaskTree.
// 选中叶子 = tasks[selected] + 其 selected_tab.
// ============================================================================
struct TaskTree {
  std::vector<kit::TaskHandle> tasks;
  int selected = 0;

  // 切换选中叶子: 跨任务触发旧 on_collapse / 新 on_expand, 同任务内切 tab 不触发
  void select(int task_idx, int tab_idx);
};

// Create task tree (init 按 push 顺序立即触发一遍, 顺序即依赖: Settings 先落盘配置到内存)
TaskTree create_all_tasks(state::SharedData &data);

// cleanup tasks
void cleanup_all_tasks(TaskTree &tree);

// 进程内重启: 全部任务 + SharedData + 进程级缓存按盘重建, 留在原选中页 (见 SharedData.hpp Reinit)
void reinit_all_tasks(TaskTree &tree, state::SharedData &data);

} // namespace shell::gui
