// ScanService — orders / L2 归档扫盘 + 回测区间覆盖检查 (单 worker)
//
// 线程模型 (lib/base/thread/Service.hpp, 随对象):
//   - GUI 线程 (DataHub): request({seq, mode}); 帧首 handoff.take() → asset::Asset::adopt 换进 + 留存覆盖结论
//   - worker:   run = [扫 orders → 扫 archive] (RescanStorage) → 回测日历 → 覆盖统计 → 判定, 产物整件 post
//               只读 data_.asset / data_.asset_info (DataHub 保证扫描在飞期间 GUI 不换它们)
//   - UI:       进度面 = 自身 (Scanning: 扫盘 天 / 月; Running: 覆盖统计 交易日)
#pragma once

#include "data/engine/asset/Asset.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/thread/Mailbox.hpp"
#include "lib/base/thread/Service.hpp"
#include "lib/base/time/Date.hpp"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

// 前置声明
namespace state {
struct SharedData;
}

namespace data::app {

enum class ScanMode {
  RecomputeCoverage, // 只用已有 orders / archive 扫描缓存重算 backtest coverage
  RescanStorage      // 底层 orders / archive 可能变了, 重新逐日扫盘
};

// ============================================================================
// 库核查类型
// ============================================================================

// 只看有没有能做的事: archive 有而 orders 无的天 = 待编码; 两者皆无的天 = raw 缺口, 编码补不上, 不影响状态
enum class CoverageStatus {
  Unchecked, // 未扫描
  Pending,   // 有待编码的天
  Done,      // 无待编码的天 (raw 缺口不计)
  NoData     // orders 与 archive 都不存在
};

struct OrdersInfo {
  bool exists = false;
  std::string path;
  size_t total_dates = 0;
  std::vector<base::Ymd> available_dates;
};

struct ArchiveInfo {
  bool exists = false;
  std::string path;
  size_t total_dates = 0;
  std::vector<base::Ymd> available_dates;
};

struct CoverageCheck {
  CoverageStatus status = CoverageStatus::Unchecked;
  std::string err_msg;

  // orders
  OrdersInfo orders;

  // 归档库
  ArchiveInfo archive;

  // 覆盖分析
  size_t required_dates = 0;  // 回测区间内应有的交易日数
  size_t orders_coverage = 0; // orders 覆盖的天数

  // Missing details (orders 缺的天 = pending ∪ gaps)
  std::vector<base::Ymd> pending; // 有 archive, 待编码
  std::vector<base::Ymd> gaps;    // raw 缺口: archive 也没有
};

// ============================================================================
// 扫描服务
// ============================================================================

struct ScanRequest {
  uint64_t seq = 0; // 请求代 (DataHub 发), 交接原样带回
  ScanMode mode = ScanMode::RecomputeCoverage;
};

// 交接件: scan 空 = 两库皆无 (NoData), Asset 不动
struct ScanResult {
  uint64_t seq = 0;
  std::optional<asset::Scan> scan;
  CoverageCheck coverage;
};

class ScanService : public base::Service<ScanService, ScanRequest>, public base::Progress {
  friend base::Service<ScanService, ScanRequest>;

public:
  static constexpr const char *kName = "ScanWorker";
  explicit ScanService(state::SharedData &data); // 末尾 start
  ~ScanService() { stop(); }

  base::Mailbox<ScanResult> handoff; // worker 每轮收尾 post, DataHub 帧首 take

private:
  static constexpr base::Phase kStart = base::Phase::Scanning;
  bool run(ScanRequest &req);

  state::SharedData &data_;
  // ---- worker 私有: 扫盘 (内核路径解析, 线程数按盘队列定) / 覆盖统计 (纯 CPU, 核数) 两个常驻执行器 ----
  std::unique_ptr<base::exec::ForkJoin> io_ex_, cpu_ex_;
};

} // namespace data::app
