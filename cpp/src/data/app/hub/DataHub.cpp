#include "data/app/hub/DataHub.hpp"
#include "shared/app/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <functional>
#include <utility>

namespace data::app {

DataHub::DataHub(state::SharedData &data) : scan_service(data), encode_service(data), data_(data) {
  online_ = std::exchange(data_.reinit.online, true) && online();
  refresh(false);
}

void DataHub::refresh(bool online, bool keep) {
  sync_service.request({.seq = sync_ch_.next(), .op = SyncOp::Sync, .on = online ? data_.cfg.sync : Lanes{}, .keep = keep});
}

void DataHub::audit(std::string table, bool incremental) {
  assert(can_audit() && "audit: 同步 / 扫描 / 编码在飞, 或未开启联网");
  sync_service.request({.seq = sync_ch_.next(), .op = SyncOp::Audit, .table = std::move(table), .incremental = incremental});
}

void DataHub::repair(std::string table) {
  assert(can_audit() && !table.empty() && "repair: 同步 / 扫描 / 编码在飞, 或未开启联网");
  sync_service.request({.seq = sync_ch_.next(), .op = SyncOp::Repair, .table = std::move(table)});
}

bool DataHub::frozen() const { return data_.task_state.flow == state::TaskState::Flow::Write; }

bool DataHub::online() const { return std::ranges::any_of(data_.cfg.sync, std::identity{}); }

void DataHub::encode(int workers, bool skip_existing) {
  assert(workers > 0);
  assert(can_encode() && "encode: 同步 / 扫描 / 编码在飞, 或共享数据冻结");
  encode_service.request({encode_ch_.next(), workers, skip_existing});
}

void DataHub::scan(ScanMode mode) {
  const bool cache_matches_cfg =
      data_.asset.orders.scanned &&
      data_.asset.archive.scanned &&
      data_.asset.archive.path == data_.cfg.archive_dir;
  if (mode == ScanMode::RecomputeCoverage && !cache_matches_cfg)
    mode = ScanMode::RescanStorage;
  scan_service.request({scan_ch_.next(), mode});
}

void DataHub::tick() {
  // 编码: 日文件被 rename 换掉 → 重新逐日扫盘
  if (auto seq = encode_service.handoff.take(); seq && encode_ch_.accept(*seq))
    scan(ScanMode::RescanStorage);

  // 扫描: 产物换进 Asset + 留存覆盖结论; 冻结时不收
  if (!frozen()) {
    if (auto r = scan_service.handoff.take(); r && scan_ch_.accept(r->seq)) {
      if (r->scan)
        data_.asset.adopt(std::move(*r->scan));
      state_.coverage = std::move(r->coverage);
    }
  }

  // 数据集: 扫描 / 编码在飞或冻结时不收; 只读 Audit (rebuilt = false) 仅结清通道
  if (!frozen() && !scanning() && !encoding()) {
    if (auto r = sync_service.handoff.take()) {
      if (sync_ch_.accept(r->seq) && r->rebuilt) {
        state_.sync_taken = true;
        state_.asset_info_ready = r->ok;
        if (r->ok) {
          data_.asset_info = std::move(r->asset_info);
          data_.asset.materialize(data_.asset_info);
          scan(ScanMode::RecomputeCoverage);
        }
      }
      if (std::exchange(online_, false))
        refresh(true, true);
    }
  }

  publish_task_state();
}

void DataHub::publish_task_state() {
  auto &ts = data_.task_state.data;
  ts.sync_inflight = syncing();
  ts.scan_inflight = scanning();
  ts.encode_inflight = encoding();
  ts.scanned = state_.scanned();
  ts.asset_info_ready = state_.asset_info_ready;
}

} // namespace data::app
