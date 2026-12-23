// DataHub — Data 流水线编排 (GUI 线程) + 解锁进度
//
// 三个 worker 服务 (数据集 Sync / 扫描 Scan / 编码 Encode) 各一条通道: 发请求带递增请求代, 交接件原样带回.
//   在飞 = 发出代 != 收到代; 收到的不是最新代 = 陈旧件, 丢弃.
// 共享状态 (asset_info / asset.items / Asset 扫描产物) 只在 tick 里换进 (GUI 线程), 换进时机保证无 worker 正在读:
//   冻结:     写库段 (task_state.flow == Write) → 件留在邮箱, 不发编码; 反向: 编码在飞时不进写库段、不发写库请求
//   数据集件: 扫描 / 编码都不在飞才收 → rebuilt 为真时换 asset_info → asset::Asset::materialize → 请求覆盖扫描
//   扫描件:   adopt 扫描产物 + 留存覆盖结论
//   编码件:   请求 RescanStorage (日文件被 rename 换掉)
// 启动 (进程首代): 先只本地构建一份换进 (新浪行情 / 资产表 / 账户不等网络), 收到即按配置联网一轮; 那一轮一张没拉 = 沿用已换进的 (不重建、不重扫)
#pragma once

#include "data/app/service/ArchiveService.hpp"
#include "data/app/service/EncodeService.hpp"
#include "data/app/service/ScanService.hpp"
#include "data/app/service/SyncService.hpp"

#include <cstdint>
#include <string>

namespace state {
struct SharedData;
}

namespace data::app {

struct DataState {
  bool sync_taken = false;       // 收到过同步构建交接件 (否 = 首轮在跑)
  bool asset_info_ready = false; // 最近一件构建成功 (asset::Info 已换进)
  CoverageCheck coverage;        // 最近一件扫描交接的覆盖结论

  bool scanned() const { return coverage.status != CoverageStatus::Unchecked; }
  bool encode_ready() const { return asset_info_ready; }
  bool calendar_ready() const { return asset_info_ready && scanned(); }
};

class DataHub {
public:
  explicit DataHub(state::SharedData &data);

  SyncService sync_service;
  ScanService scan_service;
  EncodeService encode_service;
  ArchiveService archive_service;

  void tick();

  // 唯一刷新链入口: 数据集同步 (online 时按 config.sync 各道) → asset::Info 重建 → L2 覆盖扫描; keep 见 SyncRequest
  void refresh(bool online = true, bool keep = false);
  void audit(std::string table = {}, bool incremental = false);
  void repair(std::string table);
  void encode(int workers, bool skip_existing);

  bool syncing() const { return sync_ch_.inflight(); }
  bool scanning() const { return scan_ch_.inflight(); }
  bool encoding() const { return encode_ch_.inflight(); }
  bool frozen() const;
  bool online() const;

  bool can_sync() const { return !syncing() && !scanning() && !encoding(); }
  bool can_audit() const { return can_sync() && online(); }
  bool can_encode() const { return can_sync() && !frozen(); }

  const DataState &state() const { return state_; }

private:
  struct Channel {
    std::uint64_t sent = 0, taken = 0;
    bool inflight() const { return sent != taken; }
    std::uint64_t next() { return ++sent; }
    bool accept(std::uint64_t seq) {
      taken = seq;
      return taken == sent;
    }
  };

  void scan(ScanMode mode);
  void publish_task_state();

  state::SharedData &data_;
  Channel sync_ch_, scan_ch_, encode_ch_;
  DataState state_;
  bool online_ = false; // 启动的本地一份收到后还要联网一轮
};

} // namespace data::app
