// TaskBeta — 风格择优 + 公告风控: 先算全市场 all.bar 标签库, 再在其上回测风格篮子的参数网格 (选中的子池落 pools.json) / 做公告事件研究.
//   Compute: 库表的 Beta 段 (只 all.bar; 见 FeaturesHub.hpp). 计算服务全局一份 (FeaturesHub), 输入就绪即建, update 每帧推进流程 (写库段不等进页);
//     Alpha → Compute 管其余各库.
//   Style: 风格篮子参数优选 (StyleService, 原料直接读 all.bar 库; 流程就绪后首次进页建), 选中落地 = output/config/beta/pools.json (= 子池表 feature_pools()), 落地即进程内重启.
//   Risk: 公告风控的事件研究 (RiskService, 公告 = 巨潮 announcement 分片 × 行情 = all.bar 库; 流程就绪后首次进页建);
//     算完报告顺带的风控标志模型每帧交给 RiskHub (与 Market / Live 共用: Board / 行情页右表 / ASSET 名前的风控标志; 当日警示表由 RiskHub 日结).
#include "beta/gui/TaskBeta.hpp"
#include "beta/app/RiskHub.hpp"
#include "beta/app/RiskService.hpp"
#include "beta/app/StyleService.hpp"
#include "beta/gui/TabRisk.hpp"
#include "beta/gui/TabStyle.hpp"
#include "features/gui/TabCompute.hpp"
#include "lib/kit/task/Task.hpp"
#include "lib/state/SharedData.hpp"

#include "imgui.h"

#include <cassert>
#include <memory>
#include <utility>

namespace beta::gui {

enum TabIdx {
  kTabCompute = 0,
  kTabStyle,
  kTabRisk,
  kTabCount
};

struct TaskBetaState {
  std::shared_ptr<features::app::FeaturesHub> compute;
  std::unique_ptr<app::StyleService> style_service;
  beta::gui::TabStyleState style_state;
  std::shared_ptr<app::RiskHub> risk; // 风控标志 (与 Market / Live 任务共用)
  std::unique_ptr<app::RiskService> risk_service;
  beta::gui::TabRiskState risk_state;
};

kit::TaskHandle create_beta_task(std::shared_ptr<features::app::FeaturesHub> compute, std::shared_ptr<app::RiskHub> risk) {
  auto state = std::make_shared<TaskBetaState>();
  state->compute = std::move(compute);
  state->risk = std::move(risk);

  kit::TaskHandle handle;
  handle.name = "Beta";
  handle.storage = state;
  handle.tabs = {"Compute", "Style", "Risk"};

  // 每帧: Risk 页算完的风控标志模型交给 RiskHub (三任务共用), 推进它 (日结 / 在挂)
  handle.update = [state](state::SharedData &data) {
    features::app::tick_compute(*state->compute, data);
    if (state->risk_service)
      if (std::shared_ptr<const risk::MarkModel> m = base::latest(state->risk_service->model))
        state->risk->set(std::move(m));
    state->risk->frame(data);
  };

  handle.enabled = [state](const state::SharedData &data, int idx) { return idx == kTabCompute ? state->compute->service != nullptr : data.task_state.ready(); };

  handle.status = [state](const state::SharedData &, int idx) -> state::TaskStatus {
    assert(idx >= 0 && idx < kTabCount);
    if (idx == kTabCompute)
      return features::app::compute_status(*state->compute, features::app::LibSide::Beta);
    if (idx == kTabRisk)
      return state->risk_service ? state::progress_status(*state->risk_service) : state::TaskStatus{};
    return state->style_service ? state::progress_status(*state->style_service) : state::TaskStatus{};
  };

  handle.draw = [state](state::SharedData &data, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    ImGui::BeginChild("BetaTab", ImVec2(0, 0), false, idx == kTabCompute ? ImGuiWindowFlags_HorizontalScrollbar : 0);
    ImGui::Spacing();
    if (idx == kTabCompute) {
      features::gui::render_tab_compute(*state->compute, data, features::app::LibSide::Beta);
    } else if (idx == kTabRisk) {
      if (!state->risk_service)
        state->risk_service = std::make_unique<app::RiskService>();
      beta::gui::render_tab_risk(*state->risk_service, state->risk_state, data);
    } else {
      beta::gui::sync_style_pools(state->style_state);
      if (!state->style_service)
        state->style_service = std::make_unique<app::StyleService>();
      if (beta::gui::render_tab_style(*state->style_service, state->style_state, data.cfg.fee))
        data.reinit = {.requested = true, .online = false}; // 池表变了: 进程内重启, 库表 / 各页按新池表重建
    }
    ImGui::EndChild();
  };

  handle.destroy = [state]() {
    state->compute->service.reset(); // 析构 stop(): 取消 + join worker
    state->style_service.reset();    // 析构 stop() join worker
    state->risk_service.reset();
  };

  return handle;
}

} // namespace beta::gui
