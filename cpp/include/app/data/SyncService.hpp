// SyncService — 基本面 / 分钟线 / 概念 / 公告数据集的统一后台服务: 同步 (Sync) · 核对 (Audit) · 修复 (Repair) + AssetInfo 构建
//   数据落地 = output/data/fundamental/{YYYY-MM, _meta}/<表>.parquet + YYYY-MM/bar1m/YYYY-MM-DD.parquet;
//   核对账本 = output/data/fundamental/_audit/<表>.json.
//   同步 / 核对 / 修复天然互斥, 共用同一 worker、同一份 Round 本地视图、同一份周配额与逐表快照.
#pragma once

#include "base/Date.hpp"
#include "base/Service.hpp"
#include "data/asset/AssetInfo.hpp"
#include "data/fundamental/Spec.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace data::api::bigquant {
class Client;
}
namespace data::fundamental::audit {
class Book;
struct Unit;
} // namespace data::fundamental::audit

namespace data::app {

std::string short_time(std::time_t t); // "MM-DD HH:MM" (本地时区)

enum class SyncOp : std::uint8_t { Sync,
                                   Audit,
                                   Repair };

using Lanes = std::array<bool, fundamental::kLanes>; // [道] 开关 (与 Config::sync 同型)

struct SyncRequest {
  std::uint64_t seq = 0;    // 请求代 (StateManager 发), 交接原样带回
  SyncOp op = SyncOp::Sync; // 操作类型
  Lanes on{};               // Sync: 联网同步哪几道 (全关 = 只本地构建)
  bool keep = false;        // Sync: 一张没拉即沿用已换进的 AssetInfo (交接 rebuilt = false; 启动的联网一轮)
  std::string table;        // Audit (空 = 全部表) / Repair (目标表)
  bool incremental = false; // Audit: 跳过仍有效的已核月
};

enum class LaneRun : std::uint8_t { Idle,
                                    Queued,
                                    Syncing,
                                    Done,
                                    Cancelled };

struct LaneStat {
  LaneRun run = LaneRun::Idle;
  std::size_t total = 0, done = 0;  // 计划项 / 已完成项; total 0 = 已到水位
  std::int64_t rows = 0;            // 落盘行数
  std::vector<std::string> current; // [路] 在拉的表名 (空串 = 该路闲; Sync 页整行高亮)
  std::string time;                 // 收尾时刻 "MM-DD HH:MM"
};

// 单表核对统计 (仅 fundamental::audit::audited(spec) 表有效; 分母只计已核月)
struct AuditStat {
  std::int64_t local_days = 0;
  std::int64_t local_rows = 0;
  std::int64_t remote_only_days = 0;
  std::int64_t added = 0;
  std::int64_t removed = 0;
  std::size_t bad_days = 0;
  std::size_t bad_months = 0;
  std::int64_t repair_cells = 0; // 重拉不一致分片 / 全部已核月的 BigQuant 配额 cells (巨潮不计配额, 恒 0)
  std::int64_t full_cells = 0;
  std::size_t audited_months = 0;
  std::size_t frozen_months = 0;
  std::string updated; // 最近一次核对时刻 "YYYY-MM-DD HH:MM"; 空 = 从未核对

  bool audited() const { return audited_months > 0; }
  double bad_pct() const {
    const std::int64_t den = local_days + remote_only_days;
    return den > 0 ? 100.0 * static_cast<double>(bad_days) / static_cast<double>(den) : 0.0;
  }
  double row_pct() const {
    return local_rows > 0 ? 100.0 * static_cast<double>(added + removed) / static_cast<double>(local_rows) : 0.0;
  }
};

// 单表完整状态 = 本地分片统计 + 核对统计; SyncState::tables 与 fundamental::SPECS 等长同序 (O(1) 下标对齐)
struct TableStat {
  bool present = false;
  std::size_t shards = 0; // Month: 月分片数; Daily: 日文件数; Meta: 1
  base::Ymd last_at = 0;  // Month: YYYYMM00; Daily: YYYYMMDD; Meta: 0
  std::uint64_t bytes = 0;
  std::string mtime; // 最后落盘时刻 "MM-DD HH:MM"
  AuditStat audit;
};

struct SyncState {
  SyncOp op = SyncOp::Sync;
  std::string table; // Audit / Repair 目标表 (空 = 全部表)
  bool incremental = false;
  std::string message;     // 当前阶段 / 当前步说明
  std::string last_update; // 最近一次 AssetInfo 构建成功时刻

  // BigQuant 周配额 (单位 cell; Sync / Audit / Repair 共用同一份最新读数)
  std::int64_t quota_weekly = 0;
  std::int64_t quota_used = 0;
  std::int64_t quota_start = -1; // 最近一轮联网操作起点 used (-1 = 未取)
  std::string quota_time;        // 读数时刻 "YYYY-MM-DD HH:MM:SS"; 空 = 从未取到

  // AssetInfo 构建结果统计
  std::size_t stock_count = 0;
  std::size_t factor_stock_count = 0;
  std::size_t trading_days_count = 0;
  base::Ymd date_range_start = 0;
  base::Ymd date_range_end = 0;

  std::vector<TableStat> tables; // 空 = 首轮尚未扫完; 非空则长度 == SPECS.size()
  LaneStat lanes[fundamental::kLanes];
};

// 交接件: rebuilt = false (只读 Audit) 时不触发 AssetInfo 替换与 L2 重扫
struct SyncResult {
  std::uint64_t seq = 0;
  bool rebuilt = false;
  bool ok = false;
  asset::AssetInfo asset_info;
};

class SyncService : public base::Service<SyncService, SyncRequest>, public base::Published {
  friend base::Service<SyncService, SyncRequest>;

public:
  static constexpr const char *kName = "SyncWorker";
  SyncService();
  ~SyncService();

  SyncState state;                   // UI 持 mutex 读
  base::Mailbox<SyncResult> handoff; // worker 每轮收尾 post, StateManager 帧首 take

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  Progress &board() { return *this; }
  bool run(SyncRequest &req);
  bool run_sync(const SyncRequest &req);
  bool run_audit(const SyncRequest &req);
  bool run_repair(const SyncRequest &req);

  // 一相 = 一个 Round 下 plan 本相各道 → 各道并行落盘; 返回本相任务数
  std::size_t pass(const Lanes &on, bool calendar);
  // 各道计划项计入道状态与进度面; 返回总数
  std::size_t queue(const std::vector<fundamental::Task> (&tasks)[fundamental::kLanes]);
  // 一道的任务落盘 (Sync 各相 / Repair 同一条; 道内 sync_ways 路); 返回是否跑完
  bool lane(fundamental::Lane l, const std::vector<fundamental::Task> &tasks);
  // 一道的单元远端核对 → 记账本 → 刷新逐表快照 (Audit 各道 / Repair 复核同一条; 道内 audit_ways 路); 返回是否跑完
  bool audit(fundamental::Lane l, const std::vector<fundamental::audit::Unit> &units, std::string_view tag, const fundamental::Round &r);
  void quota(api::bigquant::Client &c);                  // 读周配额进 state (本轮首读 = preflight, 记起点)
  void snap(const fundamental::Round &r, std::size_t n); // 逐表快照 (持账本锁) 进 state (done += n)
  SyncResult build(std::uint64_t seq, const fundamental::Round &r);

  // 持锁改 state 并发布 (done += n)
  template <class F>
  void edit(F &&f, std::size_t n = 0) {
    Published::edit([&] { f(state); }, n);
  }
  void say(std::string m) {
    edit([&](SyncState &s) { s.message = std::move(m); });
  }

  std::unique_ptr<fundamental::audit::Book> book_; // worker 及其各路共用 (book_mu_ 下读写), 首次 run 载入
  std::mutex book_mu_;
};

} // namespace data::app
