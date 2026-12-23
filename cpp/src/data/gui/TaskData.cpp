#include "data/gui/TaskData.hpp"
#include "data/app/service/ArchiveService.hpp"
#include "data/app/hub/DataHub.hpp"
#include "data/app/service/EncodeService.hpp"
#include "data/app/service/ScanService.hpp"
#include "data/app/service/SyncService.hpp"
#include "data/gui/TabCalendar.hpp"
#include "data/gui/TabEncode.hpp"
#include "data/gui/TabSync.hpp"
#include "imgui.h"
#include "lib/base/thread/Exec.hpp"
#include "lib/kit/task/Task.hpp"
#include "lib/kit/widget/Widget.hpp"
#include "lib/state/SharedData.hpp"
#include "market/app/hub/MarketHub.hpp"
#include <cassert>
#include <memory>
#include <mutex>
#include <utility>

namespace data::gui {
namespace {

using namespace app;

enum TabIdx {
  kTabSync = 0,
  kTabEncode,
  kTabCalendar,
  kTabCount
};

class TaskDataState {
private:
  std::unique_ptr<SyncService> sync_service_;
  std::unique_ptr<ScanService> scan_service_;
  std::unique_ptr<EncodeService> encode_service_;
  std::unique_ptr<ArchiveService> archive_service_;
  std::unique_ptr<DataHub> hub_;
  std::shared_ptr<const market::app::MarketHub> quote_;

  TabSyncState sync_state_;
  TabEncodeState encode_state_;
  TabCalendarState calendar_state_;

  bool is_expanded_ = false;
  bool initialized_ = false;
  state::SharedData *data_ = nullptr;

public:
  explicit TaskDataState(std::shared_ptr<const market::app::MarketHub> quote) : quote_(std::move(quote)) {}

  void init(state::SharedData &data) {
    if (initialized_)
      return;
    data_ = &data;
    start_services(data);
    initialized_ = true;
  }

  void on_expand() { is_expanded_ = true; }

  void on_collapse() { is_expanded_ = false; }

  void update(state::SharedData & /*data*/) {
    if (hub_)
      hub_->tick();
  }

  bool enabled(const state::SharedData & /*data*/, int idx) const {
    if (idx <= kTabSync)
      return true;
    if (!hub_)
      return false;
    const auto &tabs = hub_->state().tabs;
    switch (idx) {
    case kTabEncode:
      return tabs.can_access_encode;
    case kTabCalendar:
      return tabs.can_access_calendar;
    }
    return false;
  }

  state::TaskStatus status(const state::SharedData &data, int idx) const {
    if (!hub_)
      return {state::TaskStatus::Kind::Muted, "initializing"};
    switch (idx) {
    case kTabSync:
      return data::gui::sync_status(*hub_, *sync_service_);
    case kTabEncode:
      return data::gui::encode_status(*hub_, *encode_service_, *scan_service_);
    case kTabCalendar:
      return calendar_status(data, hub_->state().tabs.can_access_calendar);
    }
    assert(false && "Data 子行越界");
    return {};
  }

  void draw(state::SharedData & /*data*/, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    render(idx);

    if (encode_state_.trigger_start) {
      encode_state_.trigger_start = false;
      const int workers = encode_state_.n_workers > 0 ? encode_state_.n_workers : base::exec::hw();
      hub_->encode(workers, encode_state_.skip_existing);
    }
  }

private:
  void start_services(state::SharedData &data) {
    sync_service_ = std::make_unique<SyncService>();
    scan_service_ = std::make_unique<ScanService>(data);
    encode_service_ = std::make_unique<EncodeService>(data);
    archive_service_ = std::make_unique<ArchiveService>();
    hub_ = std::make_unique<DataHub>(data, *sync_service_, *scan_service_, *encode_service_);
  }

  state::TaskStatus calendar_status(const state::SharedData &data, bool can_access) const {
    if (data.task_state.data.sync_inflight)
      return {state::TaskStatus::Kind::Busy, "syncing"};
    if (data.task_state.data.scan_inflight)
      return {state::TaskStatus::Kind::Busy, "scanning"};
    if (can_access)
      return {state::TaskStatus::Kind::Ready, "done"};
    return {};
  }

  void render(int idx) {
    if (!hub_) {
      ImGui::TextDisabled("服务启动中…");
      return;
    }

    const auto &state = hub_->state();
    const CoverageCheck &check_res = state.coverage;

    const state::TaskStatus fstatus = data::gui::sync_status(*hub_, *sync_service_);
    ImGui::TextDisabled("同步");
    ImGui::SameLine();
    ImGui::TextColored(kit::status_color(fstatus.kind), "[%s]", fstatus.text.c_str());
    if (fstatus.kind == state::TaskStatus::Kind::Warn || fstatus.kind == state::TaskStatus::Kind::Error) {
      std::lock_guard lk(sync_service_->mutex);
      ImGui::SameLine();
      ImGui::TextDisabled("%s", sync_service_->state.msg.c_str());
    }

    ImGui::SameLine(0.0f, kit::em(1.0f));
    ImGui::TextDisabled("·");
    ImGui::SameLine(0.0f, kit::em(1.0f));
    const state::TaskStatus estatus = data::gui::encode_status(*hub_, *encode_service_, *scan_service_);
    ImGui::TextDisabled("逐笔");
    ImGui::SameLine();
    ImGui::TextColored(kit::status_color(estatus.kind), "[%s]", estatus.text.c_str());
    if (estatus.kind == state::TaskStatus::Kind::Warn) {
      ImGui::SameLine();
      ImGui::TextDisabled("待编 %zu 天", check_res.pending.size());
    } else if (estatus.kind == state::TaskStatus::Kind::Error) {
      ImGui::SameLine();
      ImGui::TextDisabled("%s", check_res.err_msg.c_str());
    }

    ImGui::Separator();

    const auto &tabs = state.tabs;
    switch (idx) {
    case kTabSync:
      draw_tab_sync();
      break;
    case kTabEncode:
      if (tabs.can_access_encode)
        draw_tab_encode();
      else
        ImGui::TextDisabled("先在 Sync 页同步基本面");
      break;
    case kTabCalendar:
      if (tabs.can_access_calendar)
        draw_tab_calendar();
      else
        ImGui::TextDisabled("需基本面就绪且做过一次覆盖扫描 (Encode 页)");
      break;
    default:
      break;
    }
  }

  void draw_tab_sync() {
    render_tab_sync(*hub_, *sync_service_, quote_->started() ? &quote_->now().route : nullptr, sync_state_);
  }

  void draw_tab_encode() {
    render_tab_encode(*hub_, *encode_service_, *archive_service_, *scan_service_, encode_state_, data_->asset);
  }

  void draw_tab_calendar() {
    render_tab_calendar(data_->asset_info, data_->asset, data_->asset.backtest.start, data_->asset.backtest.end,
                        calendar_state_);
  }
};

} // namespace

kit::TaskHandle create_data_task(std::shared_ptr<const market::app::MarketHub> quote) {
  auto instance = std::make_shared<TaskDataState>(std::move(quote));

  kit::TaskHandle handle;
  handle.name = "Data";
  handle.storage = instance;
  handle.tabs = {"Sync", "Encode", "Calendar"};
  handle.init = [instance](state::SharedData &data) { instance->init(data); };
  handle.update = [instance](state::SharedData &data) { instance->update(data); };
  handle.on_expand = [instance]() { instance->on_expand(); };
  handle.on_collapse = [instance]() { instance->on_collapse(); };
  handle.status = [instance](const state::SharedData &data, int idx) { return instance->status(data, idx); };
  handle.enabled = [instance](const state::SharedData &data, int idx) { return instance->enabled(data, idx); };
  handle.draw = [instance](state::SharedData &data, int idx) { instance->draw(data, idx); };
  handle.destroy = [instance]() mutable { instance.reset(); };

  return handle;
}

} // namespace data::gui
