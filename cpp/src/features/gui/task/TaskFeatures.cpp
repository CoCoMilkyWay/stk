// TaskFeatures — 特征面板与调试工具: 特征表 / 分布 / 变换 / 相关 / 订单流 / 节点用时.
//   作用域 (池 / 档 / 层) 由 Table 和 NodeTime 共用 (Selection); 库由 Beta / Alpha → Compute 算,
//   各页读库, 流程就绪 (TaskState::ready) 才可进: 写库在其前的写库段, 就绪后再写即进程内重启, 本任务随之按新库重建.
#include "features/gui/task/TaskFeatures.hpp"
#include "features/app/analysis/Correlation.hpp"
#include "features/app/analysis/Distribution.hpp"
#include "features/app/analysis/Preview.hpp"
#include "features/app/analysis/Transform.hpp"
#include "features/app/hub/FeaturesHub.hpp"
#include "features/app/service/OrderFlowService.hpp"
#include "features/app/service/StreamService.hpp"
#include "features/gui/tab/TabCorrelation.hpp"
#include "features/gui/tab/TabDistribution.hpp"
#include "features/gui/tab/TabNodeTime.hpp"
#include "features/gui/tab/TabOrderFlow.hpp"
#include "features/gui/tab/TabTable.hpp"
#include "features/gui/tab/TabTransform.hpp"
#include "features/gui/widget/Selection.hpp"
#include "shared/app/SharedData.hpp"
#include "shared/gui/task/Task.hpp"

#include "imgui.h"
#include "implot.h"

#include <atomic>
#include <cassert>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

namespace features::gui {

// 子项 (叶子) 下标, 与 handle.tabs 同序
enum TabIdx {
  kTabTable = 0,
  kTabDistribution,
  kTabTransform,
  kTabCorrelation,
  kTabOrderFlow,
  kTabNodeTime,
  kTabCount
};

struct TaskFeaturesState {
  std::shared_ptr<app::FeaturesHub> compute; // 与 Beta / Alpha 共用
  Selection selection;

  // 流式分析 (随任务: 输入就绪即 start; 切走 tab 只中断; 切出任务 shutdown 回收). UI 经 service.target 读发布面
  app::StreamService<app::Distribution> distribution_service;
  app::StreamService<app::Transform> transform_service;
  app::StreamService<app::Preview> preview_service;
  app::StreamService<app::Correlation> correlation_service;
  app::StreamService<app::CorrelationLag> correlation_lag_service;
  app::StreamService<app::CorrelationPair> correlation_pair_service;
  // OrderFlow 三路 lane: 进 tab 起, 切 tab 不停 (流式后台继续, 切回即全)
  app::OrderFlowService order_flow_service;

  template <class Fn>
  void each_stream(Fn &&fn) {
    fn(distribution_service);
    fn(transform_service);
    fn(preview_service);
    fn(correlation_service);
    fn(correlation_lag_service);
    fn(correlation_pair_service);
  }

  TabTableState table_state;
  TabDistributionState distribution_state;
  TabTransformState transform_state;
  TabCorrelationState correlation_state;

  int tab = -1; // 上帧画的 tab (-1 = 未进任务 / 切出过)
  bool started = false;
  // 主特征 (库/层/列) 变了即重算 Distribution / Transform (无论当前在哪个 tab)
  std::optional<ColRef> primary;
  // 预览跟库走: 库变了 (含起手) 即请求 (跑完过的库由 Preview 换回成品)
  std::optional<LibId> preview_lib;
  // 缓存命中时相邻两帧都可能是 Done, 以发布计数区分轮次
  uint64_t preview_epoch = 0;

  // 切 tab: 切走的流式页只中断在跑构建 (内存与 worker 保留), 切进的 Idle / Cancelled 才重算 (Done 直接复用)
  void leave(int t) {
    switch (t) {
    case kTabDistribution:
      distribution_service.request_cancel();
      break;
    case kTabTransform:
      transform_service.request_cancel();
      break;
    case kTabCorrelation:
      correlation_service.request_cancel();
      correlation_lag_service.request_cancel();
      correlation_pair_service.request_cancel();
      break;
    }
  }
  void enter(int t) {
    const auto resumable = [](const base::Progress &p) {
      const base::Phase ph = p.phase.load(std::memory_order_acquire);
      return ph == base::Phase::Idle || ph == base::Phase::Cancelled;
    };
    switch (t) {
    case kTabDistribution:
      if (resumable(distribution_service.target))
        distribution_service.request_compute(selection.primary());
      break;
    case kTabTransform:
      if (resumable(transform_service.target))
        transform_service.request_compute(selection.primary(), transform_state.params, transform_state.focus);
      break;
    case kTabCorrelation: // 请求内容 (过滤行集) 只有 TabCorrelation 算得出 → 清快照, 由它下一帧自发提交
      if (resumable(correlation_service.target))
        invalidate_correlation_reqs(correlation_state);
      break;
    }
  }
};

kit::TaskHandle create_features_task(std::shared_ptr<app::FeaturesHub> compute) {
  auto state = std::make_shared<TaskFeaturesState>();
  state->compute = std::move(compute);

  kit::TaskHandle handle{.name = "Features", .tabs = {"Table", "Distribution", "Transform", "Correlation", "OrderFlow", "NodeTime"}};
  assert(handle.tabs.size() == kTabCount);

  // 切出 Features 任务才回收流式分析的构建内存 (任务内切 tab 不回收; 预览成品保留, 重进直接换回);
  // 重进按 "初次进 tab" 走自动重算
  handle.on_collapse = [state]() {
    state->each_stream([](auto &s) { s.shutdown(); });
    state->started = false;
    state->tab = -1;
    state->preview_lib.reset();
    state->correlation_state = TabCorrelationState{}; // 行集快照也清, 重进必然重算
  };

  handle.update = [state](state::SharedData &) {
    // 预览跑完 (→ Done) 即把特征表 (元数据 + 账目/值域) 落地 run/features/<池>/<档>/cache/features.json (空库 0 块也有文件)
    const app::Preview &preview = state->preview_service.target;
    const uint64_t epoch = preview.epoch.load(std::memory_order_acquire);
    if (state->preview_epoch != epoch && preview.phase.load(std::memory_order_acquire) == base::Phase::Done) {
      save_feature_table_json(preview);
      state->preview_epoch = epoch;
    }
  };

  // 左栏子行可点: 输入就绪 + 流程就绪 (各页读库) + 各页前提 (分布 / 变换要选中)
  handle.enabled = [state](const state::SharedData &data, int idx) -> bool {
    if (idx < 0)
      return true; // 任务行 (父节点) 恒可展开
    assert(idx < kTabCount);
    if (!state->compute->inputs_ready || !data.task_state.ready())
      return false;
    return (idx != kTabDistribution && idx != kTabTransform) || state->selection.primary() != nullptr;
  };

  // 子行状态标签 = 各 tab 实际进展 (任务行由子行聚合)
  handle.status = [state](const state::SharedData &data, int idx) -> state::TaskStatus {
    switch (idx) {
    case kTabTable: // 主 feature 选没选
      if (!state->compute->inputs_ready || !data.task_state.ready())
        return {};
      return state->selection.primary() ? state::TaskStatus{state::TaskStatus::Kind::Ready, "selected"}
                                        : state::TaskStatus{state::TaskStatus::Kind::Warn, "unselected"};
    case kTabDistribution:
      return state::progress_status(state->distribution_service.target);
    case kTabTransform:
      return state::progress_status(state->transform_service.target);
    case kTabCorrelation:
      return state::progress_status(state->correlation_service.target);
    case kTabOrderFlow: // 后台流式 worker 常驻 (背景常态, 灰色)
      return state->order_flow_service.is_running() ? state::TaskStatus{state::TaskStatus::Kind::Muted, "live"} : state::TaskStatus{};
    case kTabNodeTime:
      return {};
    }
    assert(false && "Features 子行越界");
    return {};
  };

  // 渲染指定 tab + 任务级触发 (仅选中 Features 时)
  handle.draw = [state](state::SharedData &data, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    // 左键拖动 = 框选缩放 (各页 ImPlot 同一映射; ImPlot 默认 左键平移 / 右键框选)
    static bool input_mapped = false;
    if (!std::exchange(input_mapped, true))
      ImPlot::MapInputReverse();

    // 流式服务同点起 worker: 输入 / 流程就绪 (可进本页即是) 且资产表非空 (池 A 轴要它)
    if (!state->started && !data.asset.items.empty()) {
      state->each_stream([](auto &s) { s.start(); });
      state->started = true;
    }
    // 库变了 (含起手): 预览重算 (目录 / 文件列序 / 日期轴都跟着库走); 相关矩阵也跟着库走, 清请求快照由 TabCorrelation 下一帧自发
    const LibId lib = state->selection.lib();
    if (state->started && state->preview_lib != lib) {
      state->preview_lib = lib;
      state->preview_service.request_compute(lib);
      invalidate_correlation_reqs(state->correlation_state);
    }
    // 选中变了 → Distribution / Transform 重算 (选中列绑定池: 切池不改既有选中, 换池即换列; 选了就算, 切进 tab 直接看结果)
    const ColRef *feature = state->selection.primary();
    const std::optional<ColRef> primary = feature ? std::optional<ColRef>(*feature) : std::nullopt;
    if (primary && primary != state->primary) {
      state->distribution_service.request_compute(feature);
      state->transform_service.request_compute(feature, state->transform_state.params, state->transform_state.focus);
    }
    state->primary = primary;
    if (idx != state->tab) {
      state->leave(state->tab);
      state->enter(idx);
      state->tab = idx;
    }

    ImGui::BeginChild("FeaturesTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    switch (idx) {
    case kTabTable:
      render_tab_table(data, state->selection, state->preview_service.target, state->table_state);
      break;
    case kTabDistribution:
      render_tab_distribution(state->distribution_service, data.asset, data.asset_info, feature, state->distribution_state);
      break;
    case kTabTransform:
      render_tab_transform(state->transform_service, data.asset, feature, state->transform_state);
      break;
    case kTabCorrelation:
      render_tab_correlation(state->correlation_service, state->correlation_lag_service, state->correlation_pair_service, state->selection,
                             state->preview_service.target, state->correlation_state);
      break;
    case kTabOrderFlow:
      render_tab_order_flow(state->order_flow_service, data.asset, data.asset_info.events, state->selection, state->preview_service.target);
      break;
    case kTabNodeTime:
      render_tab_node_time(data, state->selection);
      break;
    }
    ImGui::EndChild();
  };

  return handle;
}

} // namespace features::gui
