// Tab Sync - 数据源 (BigQuant / Tushare / 新浪) 状态、同步与远端核对面板
#pragma once

#include "gui/Tasks.hpp"
#include "gui/quote/Quote.hpp"

#include <cstdint>

namespace GUI::Database {

class StateManager;
class SyncService;

struct SyncTabState {
  std::uint64_t fit_epoch = ~0ull;
  double fit_last_time = 0.0;
  int fit_frames = 0;
};

// Sync 状态标签 (左栏子行 / 状态头 / TabSync 共用)
TaskStatus SyncStatus(const StateManager &sm, const SyncService &sync_service);

// routes = 当日两路的状态 (nullptr = 行情未起)
void RenderTabSync(
    StateManager &sm,
    SyncService &sync_service,
    const Quote::PerRoute<Quote::RouteStatus> *routes,
    SyncTabState &ui);

} // namespace GUI::Database
