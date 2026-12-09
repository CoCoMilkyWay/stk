// Task Features - 特征面板与调试工具: 特征表 / 分布 / 变换 / 相关 / 订单流 / 节点用时.
//   作用域 (池 / 档 / 层) 在 Table 页自选 (Feature::Selection, 与 Alpha 页顶条互不相干); 库由 Beta / Alpha → Compute 算,
//   库一变 (计算收尾 / 删库) 即进程内重启, 本任务随之按新库重建; 计算在飞时锁住其它页.
#include "gui/task_features/TaskFeatures.hpp"
#include "gui/Tasks.hpp"
#include "gui/compute/ComputeHub.hpp"
#include "gui/task_features/services/OrderFlowService.hpp"
#include "gui/task_features/services/StreamService.hpp"
#include "gui/task_features/ui/TabCorrelation.hpp"
#include "gui/task_features/ui/TabDistribution.hpp"
#include "gui/task_features/ui/TabNodeTime.hpp"
#include "gui/task_features/ui/TabOrderFlow.hpp"
#include "gui/task_features/ui/TabTable.hpp"
#include "gui/task_features/ui/TabTransform.hpp"
#include "shared/SharedData.hpp"

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <memory>
#include <optional>
#include <utility>

namespace GUI::Tasks {

// 子项 (叶子) 下标, 与 handle.tabs 同序
enum TabIdx {
  TAB_TABLE = 0,
  TAB_DISTRIBUTION,
  TAB_TRANSFORM,
  TAB_CORRELATION,
  TAB_ORDERFLOW,
  TAB_NODETIME,
  TAB_COUNT
};

struct TaskFeaturesState {
  std::shared_ptr<Compute::ComputeHub> compute; // 与 Beta / Alpha 共用

  // 流式分析 (随任务: 输入就绪即 Start; 切走 tab 只中断; 切出任务 Shutdown 回收). UI 经 service.target 读发布面
  Features::DistributionService distribution;
  Features::TransformService transform;
  Features::PreviewService preview;
  Features::CorrelationService correlation;
  Features::CorrelationLagService correlation_lag;
  Features::CorrelationPairService correlation_pair;
  // OrderFlow 三路 lane: 进 tab 起, 切 tab 不停 (流式后台继续, 切回即全)
  Features::OrderFlowService orderflow;

  template <class Fn>
  void each_stream(Fn &&fn) {
    fn(distribution);
    fn(transform);
    fn(preview);
    fn(correlation);
    fn(correlation_lag);
    fn(correlation_pair);
  }

  Features::TableUIState table_ui;
  Features::DistributionUIState distribution_ui;
  Features::TransformUIState transform_ui;
  Features::CorrelationUIState correlation_ui;

  int tab = -1;        // 上帧画的 tab (-1 = 未进任务 / 切出过)
  int locked_tab = -1; // 计算在飞时唯一可点的 tab (-1 = 不锁)
  bool started = false;
  // 主特征 (库/层/列) 变了即重算 Distribution / Transform (无论当前在哪个 tab)
  std::optional<ColRef> primary;
  // 预览跟库走: 库变了 (含起手) 即请求 (跑完过的库由 Preview 换回成品)
  std::optional<LibId> preview_lib;
  // 预览阶段 (→ Done 那一帧把特征表落地 features.json)
  Phase preview_phase = Phase::Idle;

  // 切 tab: 切走的流式页只中断在跑构建 (内存与 worker 保留), 切进的 Idle / Cancelled 才重算 (Done 直接复用)
  void leave(int t) {
    switch (t) {
    case TAB_DISTRIBUTION:
      distribution.RequestCancel();
      break;
    case TAB_TRANSFORM:
      transform.RequestCancel();
      break;
    case TAB_CORRELATION:
      correlation.RequestCancel();
      correlation_lag.RequestCancel();
      correlation_pair.RequestCancel();
      break;
    }
  }
  void enter(int t, SharedData &data) {
    const auto resumable = [](const Progress &p) {
      const Phase ph = p.phase.load(std::memory_order_acquire);
      return ph == Phase::Idle || ph == Phase::Cancelled;
    };
    switch (t) {
    case TAB_DISTRIBUTION:
      if (resumable(distribution.target))
        distribution.RequestCompute(data);
      break;
    case TAB_TRANSFORM:
      if (resumable(transform.target))
        transform.RequestCompute(data, transform_ui.params, transform_ui.focus);
      break;
    case TAB_CORRELATION: // 请求内容 (过滤行集) 只有 TabCorrelation 算得出 → 清快照, 由它下一帧自发提交
      if (resumable(correlation.target))
        Features::InvalidateCorrelationRequests(correlation_ui);
      break;
    }
  }
};

TaskHandle CreateFeaturesTask(std::shared_ptr<Compute::ComputeHub> compute) {
  auto state = std::make_shared<TaskFeaturesState>();
  state->compute = std::move(compute);

  TaskHandle handle;
  handle.name = "Features";
  handle.storage = state; // 析构即各服务 Stop (join worker) + 释放发布面与构建内存
  handle.tabs = {"Table", "Distribution", "Transform", "Correlation", "OrderFlow", "NodeTime"};

  // 切出 Features 任务才回收流式分析的构建内存 (任务内切 tab 不回收; 预览成品保留, 重进直接换回);
  // 重进按 "初次进 tab" 走自动重算
  handle.OnCollapse = [state]() {
    state->each_stream([](auto &s) { s.Shutdown(); });
    state->started = false;
    state->tab = -1;
    state->preview_lib.reset();
    state->correlation_ui = Features::CorrelationUIState{}; // 行集快照也清, 重进必然重算
  };

  // 每帧 (无论选中): tab 锁 + 预览落地 —— 左栏标签 / 使能同帧读 (计算面已由 Beta 的 Update 先推进)
  handle.Update = [state](SharedData &data) {
    const Compute::ComputeHub &hub = *state->compute;
    data.task_state.features.has_selection = data.feature.selection.primary() != nullptr;
    // 计算在飞时锁住其它 tab (起锁那一刻所在的 tab 留着)
    if (!(hub.service && hub.service->busy()))
      state->locked_tab = -1;
    else if (state->locked_tab < 0)
      state->locked_tab = std::max<int>(state->tab, TAB_TABLE);
    // 预览跑完 (→ Done) 即把特征表 (元数据 + 账目/值域) 落地 <当前库>/cache/features.json (空库 0 块也有文件)
    const Phase ph = state->preview.target.phase.load(std::memory_order_acquire);
    if (ph == Phase::Done && state->preview_phase != Phase::Done)
      Features::SaveFeatureTableJson(data, state->preview.target);
    state->preview_phase = ph;
  };

  // 左栏子行可点: 锁外 + 各页前提 (分布 / 变换要输入 + 选中; 相关 / 订单流要输入; 表 / 用时恒可)
  handle.Enabled = [state](const SharedData &data, int idx) -> bool {
    if (idx < 0)
      return true; // 任务行 (父节点) 恒可展开
    assert(idx < TAB_COUNT);
    if (state->locked_tab >= 0 && state->locked_tab != idx)
      return false;
    const bool ready = state->compute->inputs_ready;
    switch (idx) {
    case TAB_DISTRIBUTION:
    case TAB_TRANSFORM:
      return ready && data.task_state.features.has_selection;
    case TAB_CORRELATION: // 矩阵按过滤行集算, 不看选中
    case TAB_ORDERFLOW:
      return ready;
    }
    return true;
  };

  // 子行状态标签 = 各 tab 实际进展 (任务行由子行聚合)
  handle.Status = [state](const SharedData &data, int idx) -> TaskStatus {
    switch (idx) {
    case TAB_TABLE: // 主 feature 选没选
      if (!state->compute->inputs_ready)
        return {};
      return data.task_state.features.has_selection ? TaskStatus{TaskStatus::Kind::Ready, "selected"}
                                                    : TaskStatus{TaskStatus::Kind::Warn, "unselected"};
    case TAB_DISTRIBUTION:
      return ProgressStatus(state->distribution.target);
    case TAB_TRANSFORM:
      return ProgressStatus(state->transform.target);
    case TAB_CORRELATION:
      return ProgressStatus(state->correlation.target);
    case TAB_ORDERFLOW: // 后台流式 worker 常驻 (背景常态, 灰色)
      return state->orderflow.is_running() ? TaskStatus{TaskStatus::Kind::Muted, "live"} : TaskStatus{};
    case TAB_NODETIME:
      return {};
    }
    assert(false && "Features 子行越界");
    return {};
  };

  // 渲染指定 tab + 任务级触发 (仅选中 Features 时)
  handle.Draw = [state](SharedData &data, int idx) {
    assert(idx >= 0 && idx < TAB_COUNT);
    // 左键拖动 = 框选缩放 (各页 ImPlot 同一映射; ImPlot 默认 左键平移 / 右键框选)
    static bool input_mapped = false;
    if (!std::exchange(input_mapped, true))
      ImPlot::MapInputReverse();

    // 流式服务同点起 worker: 输入就绪 (Update 帧首已算) 且资产表非空 (池 A 轴要它)
    if (!state->started && state->compute->inputs_ready && !data.asset.items.empty()) {
      state->each_stream([](auto &s) { s.Start(); });
      state->started = true;
    }
    // 库变了 (含起手): 预览重算 (目录 / 文件列序 / 日期轴都跟着库走); 相关矩阵也跟着库走, 清请求快照由 TabCorrelation 下一帧自发
    const LibId lib = data.feature.selection.lib();
    if (state->started && state->preview_lib != lib) {
      state->preview_lib = lib;
      state->preview.RequestCompute(data);
      Features::InvalidateCorrelationRequests(state->correlation_ui);
    }
    // 选中变了 → Distribution / Transform 重算 (选中列绑定池: 切池不改既有选中, 换池即换列; 选了就算, 切进 tab 直接看结果)
    const ColRef *feat = data.feature.selection.primary();
    const std::optional<ColRef> primary = feat ? std::optional<ColRef>(*feat) : std::nullopt;
    if (primary && primary != state->primary) {
      state->distribution.RequestCompute(data);
      state->transform.RequestCompute(data, state->transform_ui.params, state->transform_ui.focus);
    }
    state->primary = primary;
    if (idx != state->tab) {
      state->leave(state->tab);
      state->enter(idx, data);
      state->tab = idx;
    }

    ImGui::BeginChild("FeaturesTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    switch (idx) {
    case TAB_TABLE:
      Features::RenderTabTable(data, state->preview.target, state->table_ui);
      break;
    case TAB_DISTRIBUTION:
      Features::RenderTabDistribution(state->distribution, data, state->distribution_ui);
      break;
    case TAB_TRANSFORM:
      Features::RenderTabTransform(state->transform, data, state->transform_ui);
      break;
    case TAB_CORRELATION:
      Features::RenderTabCorrelation(state->correlation, state->correlation_lag, state->correlation_pair, data,
                                     state->preview.target, state->correlation_ui);
      break;
    case TAB_ORDERFLOW:
      Features::RenderTabOrderFlow(state->orderflow, data, state->preview.target);
      break;
    case TAB_NODETIME:
      Features::RenderTabNodeTime(data);
      break;
    }
    ImGui::EndChild();
  };

  return handle;
}

} // namespace GUI::Tasks
