// Tab Sync - 数据源 (BigQuant / Tushare / 新浪) 状态、同步与远端核对面板
#pragma once

#include "app/state/TaskState.hpp"
#include "market/quote/Quote.hpp"

#include <cstdint>

namespace data::app {
class StateManager;
class SyncService;
} // namespace data::app
namespace data::gui {

struct SyncTabState {
  std::uint64_t fit_epoch = ~0ull;
  double fit_last_time = 0.0;
  int fit_frames = 0;
};

// Sync 状态标签 (左栏子行 / 状态头 / TabSync 共用)
state::TaskStatus SyncStatus(const app::StateManager &sm, const app::SyncService &sync_service);

// routes = 当日两路的状态 (nullptr = 行情未起)
void RenderTabSync(
    data::app::StateManager &sm,
    data::app::SyncService &sync_service,
    const market::quote::PerRoute<market::quote::RouteStatus> *routes,
    SyncTabState &ui);

} // namespace data::gui
