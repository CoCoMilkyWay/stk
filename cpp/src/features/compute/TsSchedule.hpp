#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace features::compute {

// TS 调度面: per-asset 处置权 + 认领/完成游标 (负载再平衡)
//
// 资产静态分给 worker 只是初始形态: 权重模型有偏差 + 核速不一, 差距持续拉开 (漂移),
// 而落后者的活别人接不了就只能全员等它. 所以处置权可转移 —— 领跑 worker 在日环边
// 干等 slot 时, 对落后 ≥2 天的候选按前沿升序逐个尝试, 接手其最重的一组资产, 立刻回填这些资产
// 落下的旧日期 —— 含 victim 的当天 (claim CAS 裁决, victim 见 owner 已变即跳过, 当天
// 即刻变轻; 旧日未计满 ⇒ 其格 free_day 仍停在 d, ts_try_open 必得, 见 store::Store),
// 之后并入自己的日循环. 反馈零延迟, 且是自收敛的: 下游 (截面/落盘) 为瓶颈时全员顶在
// io_done + P, 前沿差 ≤ 1, 不触发; 只有某核真落后, 前沿差才拉开, 领跑核的干等恰好落在它身上.
//
// 不要改成"自由领任务 (全局队列 / 每日游标)"或"按日窃取 (借一天, 次日归还)":
//   各核专注自己的资产是刻意的 —— per-asset core 状态 (~百 KB, first-touch 在初始 owner 核)
//   跟着 owner 走, 换核才付冷启动. 日间负载起伏 (轮换) 由日环深吸收 (各核前沿可相差至多 P 天), 不搬资产;
//   只有持续落后 (领跑者被日环卡住 且 对方落后 ≥ 2 天) 才永久转移处置权 —— 一次转移修正一次
//   权重偏差, 之后不再换核. 自由领 / 按日窃取会把每次噪声都变成换核, 且偏差不收敛 (天天重复偷).
//
//   group:    组宽 (sub / group 相同 = 同组): 初始分配 / 领养 / 日循环推进的单位, 组内资产同 owner 才能同组推进
//             (= min(档 kGroup, A 轴 / (TS worker 数 × kGroupsPerWorker)): 池小 / 核多时缩窄, 保住每核组数, 领养粒度不至过粗)
//   owner:    处置权路标 (领养 CAS victim→adopter; 原 owner 观察到即弃)
//   claimed:  谁处理 (asset, d) 由 CAS claimed d-1→d 唯一裁决 (转移瞬间的
//             双写/漏写由它兜底, owner 只是"该不该去试"的提示)
//   done:     已完成日 didx, release 发布 core 状态 (接手方 acquire 后可续算)
//             (两者从 first − 1 起: first = 首个要算的日, 续算 = 尾窗日数, 全量 0)
//   frontier: per-worker 已完成日数 (领养的观测面; 0 起 —— 续算也是, f ≥ 1 才说明对方的核已构造 / 接回)
//
// cores (per-asset 跨日状态, 档的 Core, 见 StageTs.hpp TsContext) 由初始 owner 在自己核上构造 (first-touch);
// 领养方经 frontier 的 release/acquire 链观察到构造完成后才会触碰.
// ============================================================================
inline constexpr size_t kGroupsPerWorker = 8; // 每 TS worker 至少约这么多组 (组宽随之收窄; 领养一次搬一组 ≈ 该核 1/8 负载)

struct TsSchedule {
  const size_t group; // 组宽 (≥ 1)
  // 全部数组按档 A 轴下标 (sub) 索引, 大小 = A 轴大小 (= 张量 A 维)
  std::vector<std::atomic<int32_t>> owner;   // 处置权 worker id (每个资产都有 owner)
  std::vector<std::atomic<int32_t>> claimed; // 已认领日 didx, first − 1 起
  std::vector<std::atomic<int32_t>> done;    // 已完成日 didx, first − 1 起
  std::vector<int64_t> weight;               // 区间内源负载 (TierFeed::weight 逐日和) —— 初始分配 / 领养择重的单位

  // Per-worker 已完成日数 (worker 自报, release; 领养方 acquire 读 —— 与被领养资产的
  // core 构造/状态写入构成 happens-before). 大小 = TS worker 数.
  std::vector<std::atomic<uint32_t>> frontier;

  TsSchedule(size_t n_assets, size_t n_workers, size_t first, size_t max_group)
      : group(std::clamp<size_t>(n_assets / (n_workers * kGroupsPerWorker), 1, max_group)),
        owner(n_assets), claimed(n_assets), done(n_assets),
        weight(n_assets, 0), frontier(n_workers) {
    assert(max_group >= 1 && n_workers >= 1);
    const int32_t before = static_cast<int32_t>(first) - 1;
    for (size_t i = 0; i < n_assets; ++i) {
      owner[i].store(-1, std::memory_order_relaxed);
      claimed[i].store(before, std::memory_order_relaxed);
      done[i].store(before, std::memory_order_relaxed);
    }
    for (size_t w = 0; w < n_workers; ++w)
      frontier[w].store(0, std::memory_order_relaxed);
  }

  // 初始分配: A 轴按组 (sched.group) 切 n_ts 个连续段, 各段权重和均衡 (组归其权重中点所在的那一份; 权重 = 待算日的负载和).
  // 张量 [T][F][A] 的一条缓存行 = 相邻 32 个资产的同一 (t, f): 连续段同核写, 核间只在段界共一行;
  // 交错分配则每次写都跨核 (跨插槽) 抢行, TS 退化为缓存一致性流量. 段界落在组界: 组内同 owner 才能同组推进.
  // 运行期差距由 worker 间的处置权转移收敛 (见 ts_loop 的 try_adopt, 同样整组搬), 这里只求起点均衡.
  template <class Feed>
  void assign(const Feed &feed, size_t first, size_t days) {
    int64_t total = 0;
    for (size_t sub = 0; sub < owner.size(); ++sub) {
      for (size_t d = first; d < days; ++d)
        weight[sub] += static_cast<int64_t>(feed.weight(sub, d));
      total += weight[sub];
    }
    assert(total > 0 && "初始分配: 全轴权重为 0");
    const int64_t n = static_cast<int64_t>(frontier.size());
    int64_t acc = 0;
    for (size_t g0 = 0; g0 < owner.size(); g0 += group) {
      const size_t g1 = std::min(owner.size(), g0 + group);
      int64_t gw = 0;
      for (size_t sub = g0; sub < g1; ++sub)
        gw += weight[sub];
      const size_t w = static_cast<size_t>(std::min(n - 1, (2 * acc + gw) * n / (2 * total)));
      for (size_t sub = g0; sub < g1; ++sub)
        owner[sub].store(static_cast<int32_t>(w), std::memory_order_relaxed);
      acc += gw;
    }
  }
};

} // namespace features::compute
