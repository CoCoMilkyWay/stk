#include "data/gui/TaskData.hpp"
#include "base/Exec.hpp"
#include "data/app/ArchiveService.hpp"
#include "data/app/DataHub.hpp"
#include "data/app/EncodeService.hpp"
#include "data/app/ScanService.hpp"
#include "data/app/SyncService.hpp"
#include "data/gui/TabCalendar.hpp"
#include "data/gui/TabEncode.hpp"
#include "data/gui/TabSync.hpp"
#include "imgui.h"
#include "kit/Kit.hpp"
#include "kit/Task.hpp"
#include "market/app/MarketHub.hpp"
#include "state/SharedData.hpp"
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

class DatabaseTask {
private:
  std::unique_ptr<SyncService> sync_svc_;
  std::unique_ptr<ScanService> scan_svc_;
  std::unique_ptr<EncodeService> encode_svc_;
  std::unique_ptr<ArchiveService> archive_svc_;
  std::unique_ptr<DataHub> hub_;
  std::shared_ptr<const market::app::MarketHub> quote_;

  TabSyncState sync_state_;
  TabEncodeState encode_state_;
  TabCalendarState calendar_state_;

  bool is_expanded_ = false;
  bool initialized_ = false;
  state::SharedData *data_ = nullptr;

public:
  explicit DatabaseTask(std::shared_ptr<const market::app::MarketHub> quote) : quote_(std::move(quote)) {}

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
    const auto &tabs = hub_->get_state().tabs;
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
      return data::gui::sync_status(*hub_, *sync_svc_);
    case kTabEncode:
      return data::gui::encode_status(*hub_, *encode_svc_, *scan_svc_);
    case kTabCalendar:
      return calendar_status(data, hub_->get_state().tabs.can_access_calendar);
    }
    assert(false && "Database 子行越界");
    return {};
  }

  void draw(state::SharedData & /*data*/, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    render(idx);

    if (encode_state_.trigger_start) {
      encode_state_.trigger_start = false;
      const int workers = encode_state_.num_workers > 0 ? encode_state_.num_workers : base::exec::hw();
      hub_->encode(workers, encode_state_.skip_existing);
    }
  }

private:
  void start_services(state::SharedData &data) {
    sync_svc_ = std::make_unique<SyncService>();
    scan_svc_ = std::make_unique<ScanService>(data);
    encode_svc_ = std::make_unique<EncodeService>(data);
    archive_svc_ = std::make_unique<ArchiveService>();
    hub_ = std::make_unique<DataHub>(data, *sync_svc_, *scan_svc_, *encode_svc_);
  }

  state::TaskStatus calendar_status(const state::SharedData &data, bool can_access) const {
    if (data.task_state.database.sync_inflight)
      return {state::TaskStatus::Kind::Busy, "syncing"};
    if (data.task_state.database.scan_inflight)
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

    const auto &state = hub_->get_state();
    const CoverageCheck &check_result = state.coverage;

    const state::TaskStatus fstatus = data::gui::sync_status(*hub_, *sync_svc_);
    ImGui::TextDisabled("同步");
    ImGui::SameLine();
    ImGui::TextColored(kit::status_color(fstatus.kind), "[%s]", fstatus.text.c_str());
    if (fstatus.kind == state::TaskStatus::Kind::Warn || fstatus.kind == state::TaskStatus::Kind::Error) {
      std::lock_guard lk(sync_svc_->mutex);
      ImGui::SameLine();
      ImGui::TextDisabled("%s", sync_svc_->state.message.c_str());
    }

    ImGui::SameLine(0.0f, kit::em(1.0f));
    ImGui::TextDisabled("·");
    ImGui::SameLine(0.0f, kit::em(1.0f));
    const state::TaskStatus estatus = data::gui::encode_status(*hub_, *encode_svc_, *scan_svc_);
    ImGui::TextDisabled("逐笔");
    ImGui::SameLine();
    ImGui::TextColored(kit::status_color(estatus.kind), "[%s]", estatus.text.c_str());
    if (estatus.kind == state::TaskStatus::Kind::Warn) {
      ImGui::SameLine();
      ImGui::TextDisabled("待编 %zu 天", check_result.pending.size());
    } else if (estatus.kind == state::TaskStatus::Kind::Error) {
      ImGui::SameLine();
      ImGui::TextDisabled("%s", check_result.error_message.c_str());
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
    render_tab_sync(*hub_, *sync_svc_, quote_->started() ? &quote_->now().route : nullptr, sync_state_);
  }

  void draw_tab_encode() {
    render_tab_encode(*hub_, *encode_svc_, *archive_svc_, *scan_svc_, encode_state_, data_->asset);
  }

  void draw_tab_calendar() {
    render_tab_calendar(data_->asset_info, data_->asset, data_->asset.backtest.start, data_->asset.backtest.end,
                        calendar_state_);
  }
};

} // namespace

kit::TaskHandle create_data_task(std::shared_ptr<const market::app::MarketHub> quote) {
  auto instance = std::make_shared<DatabaseTask>(std::move(quote));

  kit::TaskHandle handle;
  handle.name = "Database";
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
