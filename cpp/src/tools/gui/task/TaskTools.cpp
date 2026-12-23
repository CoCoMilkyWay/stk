#include "tools/gui/task/TaskTools.hpp"
#include "imgui.h"
#include "latex.h"
#include "shared/app/SharedData.hpp"
#include "shared/gui/task/Task.hpp"
#include "tools/gui/tab/TabLatex.hpp"
#include "tools/gui/tab/TabSystem.hpp"

#include <cassert>

namespace tools::gui {

enum TabIdx { kTabLatex,
              kTabSystem,
              kTabCount };

struct TaskToolsState {
  std::unique_ptr<TabLatexState> latex_state;
  bool latex_engine_initialized = false;
  TabSystemState system_state;
  int shown = -1; // 上一帧画的子页 (-1 = 任务收起): 切进 System 清曲线开采样, 切走停采样
};

kit::TaskHandle create_tools_task() {
  auto state = std::make_shared<TaskToolsState>();

  kit::TaskHandle handle{.name = "Tools", .tabs = {"LaTeX", "System"}};
  assert(handle.tabs.size() == kTabCount);

  handle.on_expand = [state]() {
    // LaTeX引擎全局初始化一次
    if (!state->latex_engine_initialized) {
      tex::LaTeX::init("res");
      state->latex_engine_initialized = true;
      // 引擎初始化后再创建editor state
      state->latex_state = std::make_unique<TabLatexState>();
      state->latex_state->initialized = true;
    }
    // 之后切换回来时什么都不做，保留所有状态
  };

  handle.on_collapse = [state]() {
    state->system_state.live = false;
    state->shown = -1;
  };

  handle.status = [state](const state::SharedData &, int idx) -> state::TaskStatus {
    if (idx == kTabSystem && state->system_state.live)
      return {state::TaskStatus::Kind::Muted, "live"};
    return {};
  };

  handle.draw = [state](state::SharedData &, int idx) {
    if (idx == kTabSystem && state->shown != kTabSystem)
      enter_tab_system(state->system_state);
    if (idx != kTabSystem)
      state->system_state.live = false;
    state->shown = idx;

    ImGui::BeginChild("ToolsPanel");
    if (idx == kTabLatex && state->latex_state)
      render_tab_latex(*state->latex_state);
    if (idx == kTabSystem)
      render_tab_system(state->system_state);
    ImGui::EndChild();
  };

  handle.destroy = [state]() {
    state->latex_state.reset();
    // 程序结束时释放LaTeX引擎
    if (state->latex_engine_initialized) {
      tex::LaTeX::release();
      state->latex_engine_initialized = false;
    }
  };

  return handle;
}

} // namespace tools::gui
