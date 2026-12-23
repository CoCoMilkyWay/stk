// TabSync — 数据源 (BigQuant / Tushare / 巨潮 / 新浪) 状态、同步与远端核对入口
// 数据落地 = output/data/fund/{YYYY-MM, _meta}/<表>.parquet + YYYY-MM/<表>/YYYY-MM-DD.parquet (Daily)
//          + output/data/quote/live.bin + output/data/foreign/<级>/<码>.bin
//
// 版式: 上 = 一对同形的卡 同步 ⇄ 核对 (标题 [状态] 注 · 操作行 = 按钮 + 进度条 · 3 × 2 读数), 下 = 表清单.
// 表清单一道一组 (fund::kLaneDefs: BigQuant 日频 / BigQuant 分钟线 / Tushare / 巨潮资讯) + 新浪两路各一组 (A 股 ⇄ 外盘), 组头同形 = 名 [状态] 本轮 @ 时刻 · 说明;
//   各组的表同一 ID (ImGui 同 ID 的表联动列宽) → 全页列对齐, 表头只在最上一份, 按 定义 / 落盘 / 核对 分组铺底色, 列的读法挂在表头悬停
//   (各道 = SyncState::lanes: Update 各道并行 / 修复只走该表的道; 新浪当日两路 = 各一份 RouteStatus, 常驻轮询).
// 静态元描述取自 fund::kSpecs, 动态状态取自与 kSpecs 等长同序的 SyncState::tables (O(1) 对齐, 帧内零 IO).
#include "data/gui/tab/TabSync.hpp"
#include "data/app/hub/DataHub.hpp"
#include "data/engine/fund/Spec.hpp"
#include "data/gui/tab/sync/Common.hpp"
#include "imgui.h"
#include "market/engine/quote/base/Quote.hpp"
#include "shared/app/TaskStatus.hpp"

#include <atomic>
#include <mutex>
#include <utility>

namespace data::gui {

state::TaskStatus sync_status(const app::DataHub &hub) {
  const auto &sync_service = hub.sync_service;
  if (sync_service.busy()) {
    app::SyncOp op = app::SyncOp::Sync;
    {
      std::lock_guard lk(sync_service.mutex);
      op = sync_service.state.op;
    }
    return state::progress_status(sync_service, op == app::SyncOp::Audit ? "auditing" : op == app::SyncOp::Repair ? "repairing"
                                                                                                                  : "syncing");
  }
  if (hub.syncing())
    return {state::TaskStatus::Kind::Busy, "syncing"};
  if (hub.state().asset_info_ready)
    return {state::TaskStatus::Kind::Ready, "done"};
  if (hub.state().sync_taken)
    return {state::TaskStatus::Kind::Error, "failed"};
  return {state::TaskStatus::Kind::Muted, "waiting"};
}

void render_tab_sync(app::DataHub &hub, const market::quote::PerRoute<market::quote::RouteStatus> *routes, TabSyncState &ui) {
  using namespace detail;
  auto &sync_service = hub.sync_service;
  const state::TaskStatus status = sync_status(hub);
  PendingAct act;

  {
    std::lock_guard lk(sync_service.mutex);
    const app::SyncState &state = sync_service.state;
    const bool busy = sync_service.busy();
    const SyncFrame frame{
        state,
        {
            busy && state.op == app::SyncOp::Sync,
            busy && state.op != app::SyncOp::Sync,
            sync_service.phase.load(std::memory_order_acquire),
            sync_service.done.load(std::memory_order_relaxed),
            sync_service.total.load(std::memory_order_relaxed),
        },
        state.tables.size() == fund::kSpecs.size(),
        !hub.can_sync(),
        !hub.can_audit(),
        act,
    };
    sync_cards(frame, status);
    {
      const std::uint64_t ep = sync_service.epoch.load(std::memory_order_acquire);
      const double now = ImGui::GetTime();
      if (ui.fit_epoch != ep && (now - ui.fit_last_time >= 0.5 || !busy)) {
        ui.fit_epoch = ep;
        ui.fit_last_time = now;
        ui.fit_frames = 2;
      }
    }
    const bool fit = ui.fit_frames > 0;
    if (fit)
      --ui.fit_frames;
    sync_tables(frame, fit, routes);
  }

  switch (act.kind) {
  case Act::None:
    break;
  case Act::Cancel:
    sync_service.request_cancel();
    break;
  case Act::Update:
    if (hub.can_sync())
      hub.refresh();
    break;
  case Act::AuditAll:
    if (hub.can_audit())
      hub.audit({}, false);
    break;
  case Act::AuditIncr:
    if (hub.can_audit())
      hub.audit({}, true);
    break;
  case Act::AuditOne:
    if (hub.can_audit())
      hub.audit(std::move(act.table), false);
    break;
  case Act::RepairOne:
    if (hub.can_audit())
      hub.repair(std::move(act.table));
    break;
  }
}

} // namespace data::gui
