// Task Beta - 风格择优: 先算全市场 all.bar 标签库, 再在其上回测风格篮子的参数网格, 选中的子池落 pools.json.
//   Compute: 库表的 Beta 段 (只 all.bar; 见 FeaturesHub.hpp). 计算服务全局一份 (FeaturesHub), 输入就绪即建, Update 每帧推进流程 (写库段不等进页);
//     Alpha → Compute 管其余各库.
//   Style: 风格篮子参数优选 (StyleService, 原料直接读 all.bar 库; 流程就绪后首次进页建), 选中落地 = output/config/beta/pools.json (= 子池表 feature_pools()), 落地即进程内重启.
#include "beta/gui/TaskBeta.hpp"
#include "beta/app/StyleService.hpp"
#include "beta/gui/TabStyle.hpp"
#include "features/gui/TabCompute.hpp"
#include "kit/Task.hpp"
#include "state/SharedData.hpp"

#include "imgui.h"

#include <cassert>
#include <memory>
#include <utility>

namespace beta::gui {

enum TabIdx {
  TAB_COMPUTE = 0,
  TAB_STYLE,
  TAB_COUNT
};

struct TaskBetaState {
  std::shared_ptr<features::app::FeaturesHub> compute;
  std::unique_ptr<app::StyleService> style_service;
  beta::gui::StyleUIState style_ui;
};

kit::TaskHandle CreateBetaTask(std::shared_ptr<features::app::FeaturesHub> compute) {
  auto state = std::make_shared<TaskBetaState>();
  state->compute = std::move(compute);

  kit::TaskHandle handle;
  handle.name = "Beta";
  handle.storage = state;
  handle.tabs = {"Compute", "Style"};

  handle.Update = [state](state::SharedData &data) { features::app::TickCompute(*state->compute, data); };

  handle.Enabled = [state](const state::SharedData &data, int idx) { return idx == TAB_COMPUTE ? state->compute->service != nullptr : data.task_state.ready(); };

  handle.Status = [state](const state::SharedData &, int idx) -> state::TaskStatus {
    assert(idx >= 0 && idx < TAB_COUNT);
    if (idx == TAB_COMPUTE)
      return features::app::ComputeStatus(*state->compute, features::app::LibSide::Beta);
    return state->style_service ? state::ProgressStatus(*state->style_service) : state::TaskStatus{};
  };

  handle.Draw = [state](state::SharedData &data, int idx) {
    assert(idx >= 0 && idx < TAB_COUNT);
    ImGui::BeginChild("BetaTab", ImVec2(0, 0), false, idx == TAB_COMPUTE ? ImGuiWindowFlags_HorizontalScrollbar : 0);
    ImGui::Spacing();
    if (idx == TAB_COMPUTE) {
      features::gui::RenderTabCompute(*state->compute, data, features::app::LibSide::Beta);
    } else {
      beta::gui::SyncStylePools(state->style_ui);
      if (!state->style_service)
        state->style_service = std::make_unique<app::StyleService>();
      if (beta::gui::RenderTabStyle(*state->style_service, state->style_ui, data.config.fee))
        data.reinit = {.requested = true, .online = false}; // 池表变了: 进程内重启, 库表 / 各页按新池表重建
    }
    ImGui::EndChild();
  };

  handle.Destroy = [state]() {
    state->compute->service.reset(); // 析构 Stop(): 取消 + join worker
    state->style_service.reset();    // 析构 Stop() join worker
  };

  return handle;
}

} // namespace beta::gui
