#include "data/gui/task/TaskData.hpp"
#include "data/app/hub/DataHub.hpp"
#include "data/gui/tab/TabCalendar.hpp"
#include "data/gui/tab/TabEncode.hpp"
#include "data/gui/tab/TabSync.hpp"
#include "imgui.h"
#include "market/app/hub/MarketHub.hpp"
#include "shared/app/SharedData.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/widget/Widget.hpp"
#include <cassert>
#include <memory>
#include <mutex>
#include <utility>

namespace data::gui {
namespace {

enum TabIdx {
  kTabSync = 0,
  kTabEncode,
  kTabCalendar,
  kTabCount
};

struct TaskDataState {
  std::shared_ptr<const market::app::MarketHub> quote;
  std::unique_ptr<app::DataHub> hub;
  TabSyncState sync_state;
  TabEncodeState encode_state;
  TabCalendarState calendar_state;
};

state::TaskStatus calendar_status(const app::DataHub &hub) {
  if (hub.syncing())
    return {state::TaskStatus::Kind::Busy, "syncing"};
  if (hub.scanning())
    return {state::TaskStatus::Kind::Busy, "scanning"};
  if (hub.state().calendar_ready())
    return {state::TaskStatus::Kind::Ready, "done"};
  return {};
}

void status_bar(const app::DataHub &hub) {
  const app::CoverageCheck &coverage = hub.state().coverage;
  const state::TaskStatus sync = sync_status(hub);
  ImGui::TextDisabled("同步");
  ImGui::SameLine();
  ImGui::TextColored(kit::status_color(sync.kind), "[%s]", sync.text.c_str());
  if (sync.kind == state::TaskStatus::Kind::Warn || sync.kind == state::TaskStatus::Kind::Error) {
    std::lock_guard lk(hub.sync_service.mutex);
    ImGui::SameLine();
    ImGui::TextDisabled("%s", hub.sync_service.state.msg.c_str());
  }

  ImGui::SameLine(0.0f, kit::em(1.0f));
  ImGui::TextDisabled("·");
  ImGui::SameLine(0.0f, kit::em(1.0f));
  const state::TaskStatus encode = encode_status(hub);
  ImGui::TextDisabled("逐笔");
  ImGui::SameLine();
  ImGui::TextColored(kit::status_color(encode.kind), "[%s]", encode.text.c_str());
  if (encode.kind == state::TaskStatus::Kind::Warn) {
    ImGui::SameLine();
    ImGui::TextDisabled("待编 %zu 天", coverage.pending.size());
  } else if (encode.kind == state::TaskStatus::Kind::Error) {
    ImGui::SameLine();
    ImGui::TextDisabled("%s", coverage.err_msg.c_str());
  }

  ImGui::Separator();
}

} // namespace

kit::TaskHandle create_data_task(std::shared_ptr<const market::app::MarketHub> quote) {
  auto state = std::make_shared<TaskDataState>();
  state->quote = std::move(quote);

  kit::TaskHandle handle{.name = "Data", .tabs = {"Sync", "Encode", "Calendar"}};
  assert(handle.tabs.size() == kTabCount);
  handle.init = [state](state::SharedData &data) { state->hub = std::make_unique<app::DataHub>(data); };
  handle.update = [state](state::SharedData &) { state->hub->tick(); };
  handle.enabled = [state](const state::SharedData &, int idx) {
    const app::DataState &data = state->hub->state();
    return idx <= kTabSync || (idx == kTabEncode && data.encode_ready()) || (idx == kTabCalendar && data.calendar_ready());
  };
  handle.status = [state](const state::SharedData &, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    const app::DataHub &hub = *state->hub;
    return idx == kTabSync ? sync_status(hub) : idx == kTabEncode ? encode_status(hub)
                                                                  : calendar_status(hub);
  };
  handle.draw = [state](state::SharedData &data, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    app::DataHub &hub = *state->hub;
    status_bar(hub);
    switch (idx) {
    case kTabSync:
      render_tab_sync(hub, state->quote->started() ? &state->quote->now().route : nullptr, state->sync_state);
      break;
    case kTabEncode:
      if (hub.state().encode_ready())
        render_tab_encode(hub, data.asset, state->encode_state);
      else
        ImGui::TextDisabled("先在 Sync 页同步基本面");
      break;
    case kTabCalendar:
      if (hub.state().calendar_ready())
        render_tab_calendar(data.asset_info, data.asset, data.asset.backtest.start, data.asset.backtest.end, state->calendar_state);
      else
        ImGui::TextDisabled("需基本面就绪且做过一次覆盖扫描 (Encode 页)");
      break;
    }
  };
  return handle;
}

} // namespace data::gui
