#pragma once

#include "features/engine/compute/batch/Dashboard.hpp"
#include "features/engine/compute/batch/Layout.hpp"
#include "features/engine/compute/batch/NodeTime.hpp"
#include "features/engine/compute/batch/StagePf.hpp"
#include "features/engine/compute/batch/StageTs.hpp"
#include "features/engine/compute/batch/Stages.hpp"
#include "features/engine/compute/batch/TierOps.hpp"
#include "features/engine/graph/Graph.hpp" // core::NodeClock (节点用时抽样)
#include "features/engine/pool/Panel.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/write/Snap.hpp"
#include "features/engine/store/write/Store.hpp"
#include "lib/base/file/Snap.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/log/Log.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/os/Affinity.hpp"
#include "lib/base/os/Sys.hpp" // memory_usage (日环内存预算)

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace features::compute {

// 用时件 (件形见 features/engine/compute/batch/NodeTime.hpp; 特征面板 Node Time 按文件归并)
template <class T>
NodeTime node_time_of(const core::NodeClock &ts, const CsClock &cs) {
  using Dag = typename CoreOf<T>::Graph;
  NodeTime o{.ts = {.samples = ts.samples, .total = ts.total, .label = ts.label, .write = ts.write}, .cs = {.days = cs.days, .total = cs.total}};
  for (size_t i = 0; i < Dag::kNodeCount; ++i)
    o.ts.nodes.push_back({Dag::kNodes[i].node, Dag::kNodes[i].file, ts.cycles[i]});
  for (size_t l = 0; l < kLevelCount; ++l)
    for (size_t i = 0; i < cs.cols[l].size(); ++i)
      if (T::kLevels[l].fields[i].kind == FeatureDataType::CS)
        o.cs.cols.push_back({l, T::kLevels[l].fields[i].code, cs.cols[l][i]});
  return o;
}

// 续算点头: 状态指纹 = kSnapSemver (snap 清单口径) + 各层字段表指纹 (张量口径) + 核布局 (sizeof Core)
template <class T>
store::SnapHeader snap_header(const store::Lib &lib, base::Ymd date) {
  uint64_t state = base::hash::fnv_u64(base::hash::kFnv, store::kSnapSemver);
  for (const LevelInfo &L : T::kLevels)
    state = base::hash::fnv_u64(state, L.fingerprint);
  state = base::hash::fnv_u64(state, sizeof(CoreOf<T>));
  return {store::SnapHeader::kMagic, static_cast<uint64_t>(T::kId), static_cast<uint64_t>(date), lib.axis.size(), lib.axis.hash, state};
}

// 管线: 档的源 → 初始分配 → 日环 (按内存预算一次定深) → 四角色按 compute::Layout pin 死启动 → 等收尾.
template <class T>
bool pipeline(const PipelineArgs &args) {
  Board &board = args.board;
  board.enter(Step::Feed);
  // 核布局: 预取 → TS → CS → IO 四个 stage, 按物理核分配, 全部 pin 死 (见 compute::Layout)
  const Layout layout = Layout::make(base::Affinity::physical_cores(), args.pf_cores, args.cs_cores, args.io_cores);
  const std::vector<base::Ymd> &dates = args.dates;
  const store::Lib &lib = args.libs[T::kId];
  const size_t n_assets = lib.axis.size();
  const size_t n_ts = static_cast<size_t>(layout.n_ts);
  const size_t n_cs = static_cast<size_t>(layout.n_cs);
  const size_t n_io = static_cast<size_t>(layout.n_io);
  const size_t tail = args.tail;
  assert(!dates.empty() && n_assets >= 1);
  assert(tail < dates.size() && tail <= CoreOf<T>::kHeldDays && "续算: 尾窗之后须有新日, 且不超过悬挂日数");
  assert(args.members.axis().hash == lib.axis.hash && std::ranges::equal(args.members.dates(), dates) && "池面板须是本库 A 轴 × 管线日期轴");

  TierFeed<T> feed(args);

  TsSchedule sched(n_assets, n_ts, tail, TierFeed<T>::kGroup);
  sched.assign(feed, tail, dates.size());

  // 日环深 P 启动时一次定死 (定长序号环, 无扩格, 见 store/write/Store.hpp):
  //   上限 = 内存预算 (一格 = 张量 + 源格; 此刻已用与常驻开销之外, 用到总内存 1 − kRingMemMargin) ∧ kMaxRingSlots ∧ 日期轴天数
  //   下限 = kMinRingSlots (标签悬挂 + 时序下一日 + 截面跨日) + 截面/落盘在飞核数 + 1, 不足死锁;
  //   预算不到下限则按下限开 (余量让给下限, 只要实际可用内存装得下);
  //   日期轴整根装得下 (P = 天数, 格不复用) 则无需下限 (如续算短轴)
  const size_t per_slot = store::Store<T>::Slot::bytes(n_assets) + TierFeed<T>::cell_bytes(n_assets);
  const size_t fixed_bytes = n_assets * sizeof(CoreOf<T>) + (store::Ring::kPrefetchLead + 1) * TierFeed<T>::cell_bytes(n_assets);
  const base::MemUsage mu = base::mem_usage();
  const double mem_budget = static_cast<double>(mu.total_bytes) * (1.0 - kRingMemMargin) - static_cast<double>(mu.used_bytes + fixed_bytes);
  const size_t mem_slots = static_cast<size_t>(std::max(0.0, mem_budget)) / per_slot;
  const size_t floor_slots = CoreOf<T>::kMinRingSlots + n_cs + n_io + 1;
  const size_t cap_slots = std::max(floor_slots, kMaxRingSlots);
  const size_t slots = std::min(dates.size(), std::max(floor_slots, std::min(mem_slots, cap_slots)));
  const double avail = static_cast<double>(mu.total_bytes) - static_cast<double>(mu.used_bytes + fixed_bytes);
  constexpr double kGB = 1024.0 * 1024.0 * 1024.0;
  std::cout << "\n=== Compute (" << tier_name(T::kId) << ") ===\n"
            << layout.summary() << "\n"
            << "Assets: " << n_assets << " (组宽 " << sched.group << ")"
            << " | Ring: " << slots << " slots (内存预算 " << mem_slots << ", 下限 " << floor_slots << ")"
            << " | Dates: " << dates.size() << " (" << dates.front() << " - " << dates.back() << ")"
            << " | Tail: " << tail << "\n"
            << "Mem: 总 " << mu.total_bytes / kGB << " GB | 已用 " << mu.used_bytes / kGB << " GB | 常驻 " << fixed_bytes / kGB
            << " GB | 预算 (留 " << kRingMemMargin * 100.0 << "%) " << std::max(0.0, mem_budget) / kGB << " GB | 实际可用 " << avail / kGB
            << " GB | 每格 " << per_slot / kGB << " GB → 本环需 " << slots * per_slot / kGB << " GB\n"
            << std::endl;
  assert((slots <= mem_slots || static_cast<double>(slots * per_slot) <= avail) && slots > tail && "内存不够: 实际可用内存装不下日环下限, 会死锁");

  board.enter(Step::Ring);
  store::Store<T> store(n_assets, lib.axis.hash, lib.id, slots);
  feed.bind(store);

  // 续算: 尾窗日张量读回日环 + 续算点整读 (头须对上尾窗末日 / 本库轴 / 状态指纹), 尾窗日句柄给 TS 接回
  std::optional<store::Snap> snap_in;
  std::vector<typename store::Store<T>::Day> tail_days;
  if (tail > 0) {
    board.enter(Step::Seed);
    store.seed(std::span(dates).first(tail));
    board.enter(Step::Snap);
    snap_in.emplace(store::lib_snap_file(lib.id), snap_header<T>(lib, dates[tail - 1]));
    for (size_t d = 0; d < tail; ++d)
      tail_days.push_back(store.ts_try_open(d));
  }
  std::vector<std::vector<std::byte>> snap_out(n_assets);

  std::vector<std::unique_ptr<CoreOf<T>>> cores(n_assets);
  // 节点用时: 本轮约 kClockTarget 个 asset-day 计时 (小轮次全计)
  constexpr size_t kClockTarget = 4096;
  const size_t clock_every = std::max<size_t>(1, n_assets * (dates.size() - tail) / kClockTarget);
  std::vector<core::NodeClock> ts_clocks(n_ts);
  std::vector<CsClock> cs_clocks(n_cs);
  std::vector<double> init_s(n_ts, 0.0);
  TsContext<T> ts{feed, args.fund, args.members.axis(), sched, cores, snap_in ? &*snap_in : nullptr, tail_days, snap_out, clock_every, ts_clocks, init_s};

  // 段内序号索引发布槽, 全局序号标识线程。TS 占首段, 两种序号相同。
  board.enter(Step::Run);
  Stats stats(layout);
  Dashboard dashboard(store, sched, stats, dates, TierFeed<T>::kUnit, board);
  std::vector<std::future<void>> workers;
  workers.reserve(static_cast<size_t>(layout.total_threads()));
  for (const Layout::Seg &seg : layout.stages()) {
    auto &cores_stats = stats.stages[static_cast<size_t>(seg.kind)];
    for (int i = 0; i < seg.threads; ++i) {
      const size_t lane = static_cast<size_t>(i);
      const StageCtx<T> ctx{seg.first_worker + i, lane, cores_stats.size(), store, args.libs, dates, tail, args.members, args.cancel, cores_stats[lane]};
      workers.push_back(std::async(std::launch::async, [&, ctx, kind = seg.kind, name = Layout::thread_name(seg, i), cpus = layout.cpus_of(seg, i)] {
        base::name_thread(name);
        [[maybe_unused]] const bool pinned = base::Affinity::pin_to_cores(cpus);
        assert(pinned && "worker pin 失败");
        switch (kind) {
        case Stage::Pf:
          return pf_loop(ctx, feed);
        case Stage::Ts:
          assert(static_cast<size_t>(ctx.worker_id) == ctx.lane);
          return ts_loop(ctx, ts);
        case Stage::Cs:
          return cs_loop(ctx, cs_clocks[ctx.lane]);
        case Stage::Io:
          return io_loop(ctx);
        }
      }));
    }
  }

  // 等收尾: 已落盘天数镜像进进度面 (worker 自己查 cancel, 这里报一声)
  bool announced = false;
  for (auto &worker : workers)
    while (worker.wait_for(std::chrono::milliseconds(100)) != std::future_status::ready) {
      args.on_io(store.query_io_done());
      if (!announced && args.cancel.load(std::memory_order_relaxed)) {
        announced = true;
        std::cout << "[Compute] Cancelling..." << std::endl;
      }
    }
  args.on_io(store.query_io_done());
  // 仪表盘引用 store/sched/dates, 必须先于它们的析构停掉
  dashboard.stop();
  board.set_init(*std::ranges::max_element(init_s));

  const bool completed = !args.cancel.load(std::memory_order_relaxed);
  if (completed) {
    board.enter(Step::Save);
    store::Snap::write(store::lib_snap_file(lib.id), snap_header<T>(lib, dates.back()), snap_out);
  }
  board.enter(Step::Finish);
  core::NodeClock ts_sum;
  for (const core::NodeClock &c : ts_clocks) {
    ts_sum.samples += c.samples;
    ts_sum.label += c.label;
    ts_sum.write += c.write;
    ts_sum.total += c.total;
    for (size_t i = 0; i < core::NodeClock::kMaxNodes; ++i)
      ts_sum.cycles[i] += c.cycles[i];
  }
  CsClock cs_sum;
  for (const CsClock &c : cs_clocks) {
    cs_sum.total += c.total;
    cs_sum.days += c.days;
    for (size_t l = 0; l < kLevelCount; ++l) {
      cs_sum.cols[l].resize(std::max(cs_sum.cols[l].size(), c.cols[l].size()), 0);
      for (size_t i = 0; i < c.cols[l].size(); ++i)
        cs_sum.cols[l][i] += c.cols[l][i];
    }
  }
  if (ts_sum.samples > 0 || cs_sum.days > 0)
    write_node_time(lib.id, node_time_of<T>(ts_sum, cs_sum));
  std::cout << "\n=== Feature Computation (" << tier_name(T::kId) << ") " << (completed ? "Complete" : "Cancelled") << " ===\n"
            << "Processed: " << store.query_io_done() << "/" << dates.size() << " dates\n"
            << std::endl;
  return completed;
}

template <class T>
constexpr TierOps tier_ops_of() {
  return {TierFeed<T>::kUnit, CoreOf<T>::kHeldDays, &TierFeed<T>::src_dates, &snap_header<T>, &pipeline<T>};
}

} // namespace features::compute
