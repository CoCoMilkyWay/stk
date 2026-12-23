#pragma once

#include "features/engine/compute/batch/Stages.hpp"
#include "features/engine/compute/batch/TierFeed.hpp"
#include "features/engine/compute/batch/TierOps.hpp"
#include "features/engine/compute/batch/TsSchedule.hpp"
#include "features/engine/graph/Graph.hpp"
#include "features/engine/pool/Panel.hpp"
#include "features/engine/store/write/Snap.hpp"
#include "features/engine/store/write/Store.hpp"
#include "lib/base/file/Snap.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/log/Log.hpp"
#include "lib/base/log/Profiler.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <memory>
#include <string>
#include <utility>

namespace features::compute {

// 时序角色另带的面: 档的源 + 调度面 + per-asset 跨日状态 (领养方经 frontier 的 release/acquire 链接手)
//   + 续算点: 读入 (续算, 各资产构造后接回) / 写出 (末日收盘各资产一条, 跑完由 pipeline 落盘)
template <class T>
struct TsContext {
  TierFeed<T> &feed;
  const fund::Panel &fund;          // Core 构造 (日频 PIT)
  const data::fund::PoolAxis &axis; // Core 构造 (本库 A 轴 = 池面板轴)
  TsSchedule &sched;
  std::vector<std::unique_ptr<CoreOf<T>>> &cores;
  const store::Snap *snap_in;                          // 全量 = nullptr
  std::span<const typename store::Store<T>::Day> tail; // 尾窗日句柄 (老 → 新; 全量空)
  std::vector<std::vector<std::byte>> &snap_out;       // [A] 末日记录 (各由处理该资产末日的 worker 写)
  size_t clock_every;                                  // 节点用时: 每 clock_every 个 asset-day 抽一个 (node_clock_pick)
  std::vector<core::NodeClock> &clocks;                // [TS worker] 各自累计, 跑完由 pipeline 合并落盘
  std::vector<double> &init_s;                         // [TS worker] 核构造 + 续算接回用时 (秒)
};

// 节点用时抽样: (资产, 日) 散列后按 every 取模, 抽中的 asset-day 在资产 / 日期两向都散开
inline bool node_clock_pick(size_t asset_id, size_t date_idx, size_t every) {
  return base::hash::mix(static_cast<uint64_t>(asset_id) << 32 | date_idx) % every == 0;
}

// 时序: 逐资产喂源 + DAG, 写张量 (日期主序遍历); 领跑核在日环边干等时领养落后核的资产并回填
// (wait_open 的 on_idle, 处置权转移见 TsSchedule).
// 触发时机 = 领跑者在日环边干等 slot (它已领先, 等待时间白白浪费, 正好拿来帮最慢者);
// 领养条件 = 对方落后 ≥ 2 天且手里 ≥ 2 个资产: 接手其最重的一个 (一次修正得多、换核少), 永久转移不归还.
template <class T>
void ts_loop(const StageCtx<T> &ctx, TsContext<T> &ts) {
  using Store = store::Store<T>;
  using Day = typename Store::Day;
  const int worker_id = ctx.worker_id;
  Store &store = ctx.store;
  TierFeed<T> &feed = ts.feed;
  TsSchedule &sched = ts.sched;
  std::vector<std::unique_ptr<CoreOf<T>>> &cores = ts.cores;
  const std::atomic<bool> &cancel = ctx.cancel;
  // 本核发布槽 (单写者): work = 累计源条数, idle_us = 累计干等微秒 (edge_us = 其中日环边干等);
  // 前沿/持仓在 store/sched 里, 渲染线程 / 协调线程自取
  Stats::Core &stat = ctx.stat;

  TRACE_NS("TSWorker", 5);
  TRACE_VALUE(worker_id);
  TRACE_THREAD(("ts_worker_" + std::to_string(worker_id)).c_str());

  const size_t total_dates = ctx.dates.size();

  // 本核起初分到的资产
  std::vector<size_t> my_asset_ids;
  for (size_t i = 0; i < sched.owner.size(); ++i) {
    if (sched.owner[i].load(std::memory_order_relaxed) == worker_id) {
      my_asset_ids.push_back(i);
    }
  }

  if (my_asset_ids.empty()) {
    // 无资产 (资产数 < worker 数才会发生): 前沿报到底, 不挡任何人
    sched.frontier[static_cast<size_t>(worker_id)].store(static_cast<uint32_t>(total_dates), std::memory_order_release);
    return;
  }

  // 档的工作区: 每 worker 一个 (非每资产), worker 内资产串行复用 (Lob: 订单簿 + decoder + reader, 跨资产 cache/TLB 常驻)
  typename TierFeed<T>::Runner runner(feed, worker_id);

  // Per-asset 跨日状态 (DAG 暖历史 + Fund 状态机 + 分钟缓冲 [+ TickData]), ~百 KB/资产.
  // 初始 owner 在本核构造 (first-touch); 处置权转移时对象不动, 只换驱动它的工作区.
  // 续算: 构造后读回续算点 (尾窗末日收盘态), 再把尾窗日句柄接回 (已结清的尾窗日即刻 ts_close)
  {
    TRACE_N("InitCores");
    const auto t0 = std::chrono::steady_clock::now();
    // asset_id = 本库 A 轴下标 (张量列); fund_panel 的行 = 其全局 id (Core 内经 members.axis() 映射)
    for (const size_t asset_id : my_asset_ids) {
      cores[asset_id] = std::make_unique<CoreOf<T>>(ts.fund, ts.axis, asset_id);
      if (ts.snap_in) {
        cores[asset_id]->resume(ts.snap_in->rec(asset_id), ts.tail);
        cores[asset_id]->close_settled(ts.tail, store);
      }
    }
    ts.init_s[static_cast<size_t>(worker_id)] = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  }

  base::log::log("worker_" + std::to_string(worker_id), "Started: " + std::to_string(my_asset_ids.size()) + " assets, " +
                                                            std::to_string(total_dates) + " dates");

  size_t cumulative_work = 0;
  size_t completed_dates = 0;
  size_t date_work = 0;
  size_t date_assets_processed = 0;

  // 源就绪: 硬源等预取 close 本日 (acquire, 解码写入先于读); 软源不等
  auto feed_ready = [&store](size_t d) { return !TierFeed<T>::kHardFeed || store.pf_ready(d); };

  // 认领 (asset, d): CAS d-1→d 唯一裁决谁处理这个 asset-day —— 处置权转移
  // 瞬间的双写/漏写由它兜底, owner 只是"该不该去试"的路标.
  auto claim = [&sched](size_t asset_id, int32_t d) {
    int32_t expected = d - 1;
    return sched.claimed[asset_id].compare_exchange_strong(expected, d, std::memory_order_acq_rel);
  };

  // 处理一个组日 (group = 已认领的同组资产, 升序), 返回源条数. 主循环与领养回填 (单资产组) 共用 —— 两者只差句柄来自哪一天.
  // 各 asset-day 的 ts_close 由 core 决定何时做: 开盘型标签 (T+N) 跨日回填, 旧日句柄持到结清
  // (见 core::Ts / LabelHold 文件头); 最后一日之后由 finish_all 全部结清.
  // 抽中的组日 (按组首资产抽, 计 |组| 个样本) 挂本 worker 的节点钟 (只在本组日内; 领养回填同一路径)
  constexpr size_t kGroup = TierFeed<T>::kGroup;
  core::NodeClock &clock = ts.clocks[static_cast<size_t>(worker_id)];
  auto process_group = [&](std::span<const size_t> group, size_t date_idx, const Day &day) -> size_t {
    assert(!group.empty() && group.size() <= kGroup);
    date_assets_processed += group.size();
    std::array<CoreOf<T> *, kGroup> group_cores;
    const bool timed = node_clock_pick(group.front(), date_idx, ts.clock_every);
    uint64_t t0 = 0;
    if (timed) {
      core::node_clock = &clock;
      clock.samples += group.size();
      t0 = __builtin_ia32_rdtsc();
    }
    for (size_t i = 0; i < group.size(); ++i) {
      group_cores[i] = cores[group[i]].get();
      group_cores[i]->begin_day(ctx.dates[date_idx], day);
    }
    const size_t work = runner.feed(std::span<CoreOf<T> *const>(group_cores.data(), group.size()), group, date_idx);
    for (size_t i = 0; i < group.size(); ++i)
      group_cores[i]->end_day(store);
    runner.release();
    if (timed) {
      clock.total += __builtin_ia32_rdtsc() - t0;
      core::node_clock = nullptr;
    }
    return work;
  };

  // 负载再平衡: 只在日环边干等 slot 时调用 (本 worker 已领先满日环深, 等待时间正好拿来
  // 帮落后者). 落后 ≥ 2 天 (1 天差是相位噪声) 的候选按前沿升序逐个试 —— 最慢者优先,
  // 撞车时顺延帮第二慢者, 而不是空转干等; 接手 victim 手里最重的一组 (整组搬: 组内同 owner 才能同组推进;
  // 一次修正得多、换核少; 至少给它留 1 个资产, 零负载的不搬), 立刻整组回填落下的旧日期 —— 含 victim
  // 的"当天" (claim CAS 唯一裁决: victim 日循环还没轮到它就被本 worker 先
  // claim 走, victim 见 owner 已变直接跳过, 当天即刻变轻). 旧日未计满 ⇒
  // 其格 free_day 仍停在 d, ts_try_open 必得; 硬源的旧日源格同理未复用 (见 store::Ring); 回填后并入本 worker 日循环 (永久转移, 不归还).
  // 触发条件 (日环边干等 + 落后 ≥ 2 天) 与永久转移都是刻意的: 不要改成自由领 / 按日窃取 (理由见 TsSchedule).
  // f ≥ 1 兼保证 victim 的 core 构造已通过 frontier 的 release/acquire 发布.
  auto try_adopt = [&](size_t my_days_done) {
    std::vector<std::pair<size_t, int>> laggers; // (前沿, worker)
    for (int w = 0; w < static_cast<int>(sched.frontier.size()); ++w) {
      const size_t f = sched.frontier[static_cast<size_t>(w)].load(std::memory_order_acquire);
      if (w != worker_id && f >= 1 && my_days_done >= f + 2)
        laggers.emplace_back(f, w);
    }
    std::sort(laggers.begin(), laggers.end());

    for (const auto &[victim_days, victim] : laggers) {
      // victim 手里最重的组 (组内 victim 持有资产的权重和; 顺便数持仓; 至少给它留 1 个资产; 零负载的不搬)
      size_t n_victims = 0, pick = SIZE_MAX, n_picks = 0;
      int64_t pick_weight = 0;
      for (size_t g0 = 0; g0 < sched.owner.size(); g0 += sched.group) {
        const size_t g1 = std::min(sched.owner.size(), g0 + sched.group);
        size_t count = 0;
        int64_t gw = 0;
        for (size_t i = g0; i < g1; ++i)
          if (sched.owner[i].load(std::memory_order_relaxed) == victim) {
            ++count;
            gw += sched.weight[i];
          }
        n_victims += count;
        if (gw > pick_weight) {
          pick_weight = gw;
          pick = g0 / sched.group;
          n_picks = count;
        }
      }
      if (n_victims <= n_picks || pick == SIZE_MAX || pick_weight == 0)
        continue;

      // 处置权 CAS (组内 victim 持有的逐个): 路标改指本 worker, victim 下一天起直接跳过它们.
      // 全部失败 = 与其他领养方撞车, 试下一个 victim.
      std::array<size_t, kGroup> moved;
      size_t n_moved = 0;
      for (size_t i = pick * sched.group; i < std::min(sched.owner.size(), (pick + 1) * sched.group); ++i) {
        int32_t expect = victim;
        if (sched.owner[i].compare_exchange_strong(expect, worker_id, std::memory_order_acq_rel))
          moved[n_moved++] = i;
      }
      if (n_moved == 0)
        continue;
      const std::span<const size_t> unit(moved.data(), n_moved);
      // victim 可能正在算这组的在飞一天: 等它交割 (窗口 = 一个组日)
      auto settled = [&](size_t a) { return sched.claimed[a].load(std::memory_order_acquire) == sched.done[a].load(std::memory_order_acquire); };
      for (const size_t a : unit)
        if (!wait_open(cancel, stat, [&] { return settled(a); }))
          return;

      int32_t from = INT32_MAX;
      for (const size_t a : unit)
        from = std::min(from, sched.done[a].load(std::memory_order_acquire) + 1);
      const int32_t upto = static_cast<int32_t>(my_days_done) - 1; // 回填到本 worker 前沿
      base::log::log("worker_" + std::to_string(worker_id),
                     "adopt: group " + std::to_string(pick) + " (" + std::to_string(n_moved) + " assets) from worker " + std::to_string(victim) +
                         " (gap " + std::to_string(my_days_done - victim_days) + "d), backfill didx " +
                         std::to_string(from) + ".." + std::to_string(upto));

      // 逐日回填: 当日落后 (done = d − 1) 且仍归本 worker 的整组推进
      std::array<size_t, kGroup> todo;
      for (int32_t d = from; d <= upto; ++d) {
        if (cancel.load(std::memory_order_relaxed))
          return;
        TRACE_N("AdoptBackfill");
        size_t n = 0;
        for (const size_t a : unit) {
          // 处置权可能被更快的 leader 再领养 (本 worker 转做 victim): 剩余回填归新 owner
          if (sched.owner[a].load(std::memory_order_relaxed) != worker_id || sched.done[a].load(std::memory_order_acquire) >= d)
            continue;
          if (!claim(a, d)) {
            // 对手凭陈旧 owner 路标赢下在飞一天 (claim CAS 唯一裁决, 见日循环):
            // victim "查 owner → claim" 非原子, 其 claim 可落在上面等交割之后. 等它交割, 这一天归它
            if (!wait_open(cancel, stat, [&] { return settled(a); }))
              return;
            continue;
          }
          todo[n++] = a;
        }
        if (n == 0)
          continue;
        assert(feed_ready(static_cast<size_t>(d)) && "回填日 < 本 worker 前沿, 源必已就绪");
        const Day bday = store.ts_try_open(static_cast<size_t>(d));
        assert(bday && "回填日未计满 ⇒ 仍在飞 (d < 本 worker 前沿 ≤ io_done + P), slot 必得");
        cumulative_work += process_group(std::span<const size_t>(todo.data(), n), static_cast<size_t>(d), bday);
        stat.work.store(cumulative_work, std::memory_order_relaxed);
        for (size_t k = 0; k < n; ++k)
          sched.done[todo[k]].store(d, std::memory_order_release); // 回填日 ≤ 本 worker 前沿 − 1 < 最后一日, 不会走到 finish_all
      }
      for (const size_t a : unit)
        if (sched.owner[a].load(std::memory_order_relaxed) == worker_id)
          my_asset_ids.insert(std::ranges::upper_bound(my_asset_ids, a), a);
      return; // 一次领养一组; 还在等 slot 的话下轮再来
    }
  };

  for (size_t date_idx = ctx.tail; date_idx < total_dates; ++date_idx) {
    if (cancel.load(std::memory_order_relaxed))
      break;

    TRACE_N("DateLoop");
    const base::Ymd date = ctx.dates[date_idx];
    TRACE_TEXT_S(base::dense(date).c_str());
    date_work = 0;
    date_assets_processed = 0;

    // 本日写句柄: 每 worker 每日 open 一次, 之后所有写回是纯指针算术.
    // 日环满 (或硬源未就绪) = 本 worker 领先到把日环吃满 —— 干等的时间拿去领养最慢者的资产
    // 并回填 (回填日仍在飞, 不占新 slot), 等 IO 交还 slot 后再继续本日.
    // 只有 sleep 算干等 (领养回填是干活, 见 wait_open); 源已就绪的那部分是日环边干等.
    Day day;
    {
      TRACE_N("PoolWait");
      TRACE_COLOR(base::kTraceOrange);
      day = wait_open(
          cancel, stat, [&] { return feed_ready(date_idx) ? store.ts_try_open(date_idx) : Day{}; },
          [&] {
            try_adopt(date_idx); // date_idx = 本 worker 已完成日数
            return feed_ready(date_idx);
          });
    }
    if (!day)
      break;

    // 本日逐组: my_asset_ids 升序 (领养有序插入, 移除保序), 同组 (sub / sched.group 相同) 的资产相邻, 先逐个认领再整组推进
    assert(std::ranges::is_sorted(my_asset_ids));
    std::array<size_t, kGroup> group;
    for (size_t i = 0; i < my_asset_ids.size();) {
      const size_t key = my_asset_ids[i] / sched.group;
      size_t n = 0;
      while (i < my_asset_ids.size() && my_asset_ids[i] / sched.group == key) {
        const size_t asset_id = my_asset_ids[i];
        // 处置权已转走 (或 claim 输给领养方的回填): 移除, 计数由新 owner 负责
        if (sched.owner[asset_id].load(std::memory_order_relaxed) != worker_id ||
            !claim(asset_id, static_cast<int32_t>(date_idx))) {
          my_asset_ids.erase(my_asset_ids.begin() + static_cast<std::ptrdiff_t>(i));
          continue;
        }
        group[n++] = asset_id;
        ++i;
      }
      if (n == 0)
        continue;
      const std::span<const size_t> claimed_group(group.data(), n);
      const size_t work = process_group(claimed_group, date_idx, day);
      for (const size_t asset_id : claimed_group) {
        if (date_idx + 1 == total_dates) {
          // 续算点 = 末日收盘态 (先于 finish_all: 区间末的估值结清是本轮的收尾, 不是跨天态)
          base::snap::Save out(ts.snap_out[asset_id]);
          cores[asset_id]->snap(out);
          cores[asset_id]->finish_all(store); // 区间末: 悬挂的开盘型按最近收盘价结算, 旧日句柄全部归还
        }
        sched.done[asset_id].store(static_cast<int32_t>(date_idx), std::memory_order_release);
      }
      date_work += work;
      cumulative_work += work;
      stat.work.store(cumulative_work, std::memory_order_relaxed);
    }

    if (date_assets_processed > 0) {
      base::log::log("worker_" + std::to_string(worker_id), std::to_string(date) + " completed: " + std::to_string(date_assets_processed) + " assets, " + std::to_string(date_work) + " " + TierFeed<T>::kUnit + runner.day_log());
    }

    // 本 worker 本日计完; 自报前沿 (release 发布本日全部 core 状态)
    sched.frontier[static_cast<size_t>(worker_id)].store(static_cast<uint32_t>(date_idx + 1), std::memory_order_release);

    completed_dates = date_idx + 1;

    TRACE_FRAME; // 时间线上的帧边界
  }

  if (cancel.load(std::memory_order_relaxed)) {
    base::log::log("worker_" + std::to_string(worker_id), "Cancelled: processed " + std::to_string(cumulative_work) + " " + TierFeed<T>::kUnit + " across " + std::to_string(completed_dates) + " dates");
  } else {
    base::log::log("worker_" + std::to_string(worker_id), "Completed: processed " + std::to_string(cumulative_work) + " " + TierFeed<T>::kUnit + " across " + std::to_string(total_dates) + " dates");
  }
}

} // namespace features::compute
