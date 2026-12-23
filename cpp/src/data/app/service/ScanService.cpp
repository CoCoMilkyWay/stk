#include "data/app/service/ScanService.hpp"
#include "data/engine/orders/Day.hpp"
#include "lib/disk/Disk.hpp"
#include "shared/app/SharedData.hpp"

#include <cassert>
#include <filesystem>

namespace data::app {

namespace {
// 扫盘: 一天 / 一月一个 task, 每个只是一次 open + 两次 pread (头 + 尾部目录) 或一次 readdir, 冷缓存下
// 是几百个随机读, 有几个线程把盘的队列喂满就够了 (实测 24 封顶)
constexpr unsigned kScanThreads = 24;
} // namespace

ScanService::ScanService(state::SharedData &data)
    : data_(data) {
  start();
}

bool ScanService::run(ScanRequest &req) {
  namespace fs = std::filesystem;

  ScanResult r;
  r.seq = req.seq;
  CoverageCheck &res = r.coverage;
  const asset::Asset &asset = data_.asset;

  // ==========================================================================
  // 配置 (先于任何盘操作)
  // ==========================================================================
  const base::Ymd backtest_start = data_.cfg.start_date;
  assert(backtest_start && "回测起点未配置 (Config::Load 已校验)");

  // ==========================================================================
  // 两源目录
  // ==========================================================================
  const bool orders_exists = disk::exists(disk::Orders) &&
                             !fs::is_empty(disk::path(disk::Orders));
  const bool archive_exists = fs::exists(data_.cfg.archive_dir) &&
                              !fs::is_empty(data_.cfg.archive_dir);

  if (!orders_exists && !archive_exists) {
    res.status = CoverageStatus::NoData;
    res.err_msg = "No orders or archive found";
    handoff.post(std::move(r));
    return true;
  }

  // ==========================================================================
  // 两源扫盘 (RescanStorage) 或沿用上次扫描的两源缓存 (RecomputeCoverage)
  // ==========================================================================
  asset::Scan &s = r.scan.emplace();
  if (req.mode == ScanMode::RescanStorage) {
    base::exec::ForkJoin &io = base::exec::ensure(io_ex_, base::exec::fit(kScanThreads));
    asset.scan_orders(s, io, *this);
    asset::Asset::scan_archive(s, data_.cfg.archive_dir, orders::kArchiveExtension, io, *this);
  } else {
    assert((asset.orders.scanned || asset.archive.scanned) &&
           "coverage-only scan 前必须已有底层 orders / archive 扫描缓存");
    s.orders = asset.orders;
    s.archive = asset.archive;
    s.catalog = asset.catalog();
  }

  // ==========================================================================
  // 覆盖: 回测日历 + 覆盖统计
  // ==========================================================================
  // 回测日历的 ground truth = 基本面交易日历 (DataHub 只在基本面交接 ok 后请求扫描)
  assert(!data_.asset_info.days.empty() && "基本面日历未就绪, 不应触发扫描");
  asset::Asset::compute_backtest_coverage(s, backtest_start, data_.asset_info);

  // Encode 的缺失表、ASSET 的逐笔完整列、Calendar 的完整性是同一份统计, 在这里
  // 一次算完. 放在扫描里而不是各页首帧惰性算: 那是 885 天 × 5800 资产的双重
  // 遍历, 摊在渲染帧上会直接卡住一次交互. 纯 CPU, 线程数取核数.
  asset.compute_coverage_statistics(s, data_.asset_info, base::exec::ensure(cpu_ex_, base::exec::hw()), *this);

  // ==========================================================================
  // 结论: 两源概况 + 覆盖状态
  // ==========================================================================
  res.orders.exists = s.orders.exists;
  res.orders.path = s.orders.path;

  res.archive.exists = s.archive.exists;
  res.archive.path = s.archive.path;

  const auto &days = s.backtest.days;
  res.required_dates = days.size();
  for (const asset::Asset::BacktestDay &day : days) {
    if (day.orders)
      res.orders.available_dates.push_back(day.date);
    if (day.archive)
      res.archive.available_dates.push_back(day.date);
    if (day.pending())
      res.pending.push_back(day.date);
    if (day.gap())
      res.gaps.push_back(day.date);
  }
  res.orders_coverage = res.orders.available_dates.size();
  res.orders.total_dates = res.orders.available_dates.size();
  res.archive.total_dates = res.archive.available_dates.size();

  // 交易日历为 ground truth (archive 自身缺日在 gaps 里暴露, 只提示不判状态)
  assert(res.required_dates > 0 && "start_date 之后无 L2 交易日 (start_date 晚于末个 L2 日?)");
  res.status = res.pending.empty() ? CoverageStatus::Done : CoverageStatus::Pending;

  handoff.post(std::move(r));
  return true;
}

} // namespace data::app
