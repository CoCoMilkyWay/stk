#include "features/app/FeaturesHub.hpp"
#include "features/store/Lib.hpp"
#include "features/store/Reader.hpp"
#include "state/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <memory>
#include <utility>
#include <vector>

namespace features::app {

namespace {

// 规划序 (上游先) 首个可续算且未判废的库; 无 → nullptr
const LibPlan *next_append(const features::PerLib<LibPlan> &libs) {
  const std::vector<features::LibId> order = features::store::lib_order();
  const auto it = std::ranges::find_if(order, [&](features::LibId l) { return libs[l].appendable() && !features::store::Reader::lib_stale(l); });
  return it == order.end() ? nullptr : &libs[*it];
}

} // namespace

void ComputeState::begin(const LibPlan &s, bool resume) {
  config.cores = cores();
  config.lib = s.lib.id;
  config.dates = s.plan;
  config.resume = resume;
  config.asked = std::chrono::steady_clock::now();
  ui_state = ComputeUIState::ShowingPopup;
  popup_frame_count = 0;
}

void request_write(state::SharedData &data, state::LibWrite w) {
  assert(data.task_state.ready() && "写库请求只在就绪后发 (写库段内由续算链执行)");
  data.reinit = {.requested = true, .online = false, .write = w};
}

void tick_compute(FeaturesHub &hub, state::SharedData &data) {
  const state::TaskState::Database &db = data.task_state.database;
  hub.inputs_ready = db.asset_info_ready && db.scanned && data.asset.orders.exists && !data.asset.backtest.days.empty() && !db.scan_inflight;
  if (hub.inputs_ready && !hub.service)
    hub.service = std::make_unique<ComputeService>(data);
  ComputeState &state = hub.state;
  const bool is_running = hub.service && hub.service->busy();

  // ---- 弹窗状态机 (只在写库段走) ----
  switch (state.ui_state) {
  case ComputeUIState::Idle:
    break;
  case ComputeUIState::ShowingPopup:
    // 弹窗至少画过一帧再开跑 (开跑即低刷新)
    if (++state.popup_frame_count >= 2) {
      hub.service->request(state.config);
      state.ui_state = ComputeUIState::WaitingStart;
    }
    break;
  case ComputeUIState::WaitingStart:
    if (is_running)
      state.ui_state = ComputeUIState::Computing;
    break;
  case ComputeUIState::Computing:
    // 一轮收尾 = 库变了: 重扫库表, 续算链接着找 (取消 → 链止)
    if (!is_running) {
      state.ui_state = ComputeUIState::Idle;
      state.libs_dirty = true;
      state.auto_append = state.auto_append && hub.service->phase.load(std::memory_order_acquire) != base::Phase::Cancelled;
    }
    break;
  }

  // ---- 库表: 数据换进 / 一轮收尾 / Refresh 即重扫 ----
  if (state.generation != data.asset.generation) {
    state.generation = data.asset.generation;
    state.libs_dirty = true;
  }
  if (state.libs_dirty && hub.inputs_ready && !is_running) {
    state.libs_dirty = false;
    state.libs = plan_libs(data);
  }

  // ---- 流程 ----
  const bool settled = db.asset_info_ready && db.scanned && !db.sync_inflight && !db.scan_inflight && !db.encode_inflight;
  state::TaskState::Flow &flow = data.task_state.flow;
  switch (flow) {
  case state::TaskState::Flow::Data:
    if (!settled)
      return;
    if (!hub.inputs_ready) {
      assert(!data.reinit.write && "无计算输入却带了写库请求");
      flow = state::TaskState::Flow::Ready;
      state.ready_generation = data.asset.generation;
      return;
    }
    flow = state::TaskState::Flow::Write;
    state.write = std::exchange(data.reinit.write, std::nullopt);
    return;
  case state::TaskState::Flow::Write: {
    if (state.ui_state != ComputeUIState::Idle || state.libs_dirty)
      return;
    assert(state.libs && "库表未扫");
    const features::PerLib<LibPlan> &libs = *state.libs;
    if (const std::optional<state::LibWrite> w = std::exchange(state.write, std::nullopt)) {
      const LibPlan &s = libs[w->lib];
      switch (w->op) {
      case state::LibWrite::Op::Remove:
        assert(s.lib.ready() && "删库: 库未建");
        remove_lib(w->lib);
        state.libs_dirty = true;
        break;
      case state::LibWrite::Op::Rebuild:
        assert(!s.plan.empty() && "全量: 规划日期轴为空");
        state.begin(s, false);
        break;
      case state::LibWrite::Op::Append:
        assert(s.appendable() && "续算: 库不可续算");
        state.begin(s, true);
        break;
      }
      return;
    }
    if (const LibPlan *s = state.auto_append ? next_append(libs) : nullptr) {
      state.begin(*s, true);
      return;
    }
    hub.service->release();
    flow = state::TaskState::Flow::Ready;
    state.ready_generation = data.asset.generation;
    return;
  }
  case state::TaskState::Flow::Ready:
    // 数据换进 (手动同步 / 编码收尾) 后有可续算 → 进程内重启, 新一代写库段续算
    if (state.ready_generation == data.asset.generation || !settled || state.libs_dirty)
      return;
    state.ready_generation = data.asset.generation;
    if (state.libs && next_append(*state.libs))
      data.reinit = {.requested = true, .online = false};
    return;
  }
}

state::TaskStatus compute_status(const FeaturesHub &hub, LibSide side) {
  if (!hub.inputs_ready)
    return {state::TaskStatus::Kind::Muted, "waiting"};
  const ComputeService *const service = hub.service.get();
  const bool running = service && service->busy();
  // 任一 reader 判废删了本页某个库 → 待重算 (该库开跑即撤销登记; 哪个库见库表)
  const auto lib_stale = [&](features::LibId l) { return on_side(side, l) && features::store::Reader::lib_stale(l); };
  if (!running && std::ranges::any_of(features::lib_ids(), lib_stale))
    return {state::TaskStatus::Kind::Warn, "pending"};
  if (!service || !on_side(side, hub.state.config.lib))
    return {};
  if (service->cancelling())
    return {state::TaskStatus::Kind::Busy, "cancelling"};
  const int s = service->round().step();
  if (!running || s < 0 || s >= features::compute::Board::kClosed)
    return state::progress_status(*service);
  // 计算步之外 (准备 / 收尾) 报步名, 计算步报落盘进度
  const char *tag = features::compute::kStepDefs[s].tag;
  return s == static_cast<int>(features::compute::Step::Run) ? state::progress_status(*service, tag) : state::TaskStatus{state::TaskStatus::Kind::Busy, tag};
}

} // namespace features::app
