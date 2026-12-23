#pragma once

#include "features/engine/compute/batch/Dashboard.hpp" // compute::Stats::Core
#include "features/engine/schema/Levels.hpp"           // PerTier / kLevelCount
#include "lib/base/time/Date.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <immintrin.h> // _mm_pause
#include <span>
#include <thread>
#include <vector>

namespace features::store {

struct Lib;
template <class T>
class Store;

} // namespace features::store

namespace features::pool {

class Panel;

} // namespace features::pool

namespace features::compute {

// ============================================================================
// 日流水线四角色 (两档同一骨架, 档只换源 TierFeed<T>, 见 TierFeed.hpp), 统一骨架:
//   for d in dates: wait_open(store.X_try_open(d)) → 干活 → store.X_close
// 分核依据 = 两条一致性契约 (见 core/Ts.hpp / core/Cs.hpp):
// (核按物理核分, 超线程透明, 见 compute::Layout)
//   预取 K 线程: 备源 —— 软源 (Lob: 只暖 page cache, TS 不等它) / 硬源 (Bar: 解码 bar1m 进源格, TS 等 pf_ready); 日间无状态 ⇒ 按日轮转
//   时序 N 线程: TS 是资产局部纯函数 ⇒ 沿 A 维并行; 其余物理核全给它 (每逻辑 CPU 一个; 处置权转移再平衡, 见 TsSchedule)
//   截面 K 线程: CS 只读张量第 t 行, 要整个截面到齐 ⇒ 日内沿 T 逐拍串行; 日间无状态 ⇒ 按日轮转
//   落盘 K 线程: 逐列编码 + 写盘 (见 store::DayFile); 日间无状态 ⇒ 按日轮转
//   (按日轮转 = 日 d 归第 d % K 个, 核内日序递增; 各独占一个物理核)
// 段间握手只经 store::Store 的日窗 (日环, 见 store/write/Store.hpp).
//
// StageCtx = 四角色共有的面; 预取另带 TierFeed, 时序另带 TsContext (见 StagePf.hpp / StageTs.hpp).
// dates = 本库日期轴 (本档源日历 ∩ 上游库日期轴; 见 store/file/Lib.hpp lib_parent), 四角色的 date_idx 都是它的下标.
//   续算: dates = 库末 tail 日 (尾窗) + 新日; 尾窗日张量启动前已读回日环 (store::Store::seed),
//   预取 / 截面对它们只 close, 时序从 tail 起 (核由续算点接回, core::Ts::resume), 落盘照常重写 (标签此轮才结清).
// worker_id = 全局 worker 序号 (TS 0..N−1 在前, 见 compute::Layout), 与 pin 的 CPU 号无关; 用于日志与 TS 处置权。
// ============================================================================
template <class T>
struct StageCtx {
  int worker_id;
  size_t lane, lanes; // 段内序号 / 总数: PF / CS / IO 按日轮转, TS 按资产分组
  store::Store<T> &store;
  const PerTier<store::Lib> &libs; // 本库 libs[T::kId] (A 轴 / 目录) + 同池 CS 旁读档的库 libs[TierSide<T>] (无旁读列时不读); 余档空
  std::span<const base::Ymd> dates;
  size_t tail;                // 尾窗日数 (dates 前 tail 日; 全量 0)
  const pool::Panel &members; // 本库逐日成员 (core::Cs 的 cs_valid; TS 侧不需要)
  const std::atomic<bool> &cancel;
  Stats::Core &stat; // 本核发布槽 (单写者)
};

// 干等原语 (四角色共用): try_open() 为真即返回它; 先短自旋 (_mm_pause, 大多数等待是 µs 级:
// 领养交割 / 段间下一拍 / 格序号翻牌), 再查 cancel → on_idle() (干等时可做的活: 时序 = 领养回填,
// 其余无) → 微秒退避 (kIdleMin 起倍增, 封顶 kIdleMax; 实测睡眠时长记入 idle_us, 日环边那部分另记
// edge_us, on_idle 与自旋都算忙). on_idle 返回 true = 这一轮是日环边干等 (时序: 源已就绪而日环满).
// 先试后查 cancel: 已就绪的照做 —— 落盘靠它在取消后刷完截面已关的日子.
inline constexpr size_t kSpinPauses = 256; // 每轮自旋预算 (≈ 数 µs)
inline constexpr size_t kIdleMin = 32;     // 退避起点 (µs)
inline constexpr size_t kIdleMax = 1000;   // 退避上限 (µs; 段间节拍差 ms 级时按它睡)

template <class TryOpen, class OnIdle>
auto wait_open(const std::atomic<bool> &cancel, Stats::Core &stat, TryOpen &&try_open, OnIdle &&on_idle) {
  size_t backoff = kIdleMin;
  for (;;) {
    for (size_t s = 0; s < kSpinPauses; ++s) {
      if (auto opened = try_open())
        return opened;
      _mm_pause();
    }
    if (cancel.load(std::memory_order_relaxed))
      return decltype(try_open()){};
    const bool edge = on_idle();
    const auto t0 = std::chrono::steady_clock::now();
    std::this_thread::sleep_for(std::chrono::microseconds(backoff));
    const size_t slept = static_cast<size_t>(std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - t0).count());
    stat.idle_us.fetch_add(slept, std::memory_order_relaxed);
    if (edge)
      stat.edge_us.fetch_add(slept, std::memory_order_relaxed);
    backoff = std::min(backoff * 2, kIdleMax);
  }
}

template <class TryOpen>
auto wait_open(const std::atomic<bool> &cancel, Stats::Core &stat, TryOpen &&try_open) {
  return wait_open(cancel, stat, try_open, [] { return false; });
}

// 截面 / 落盘: 第 lane 核 (共 lanes 核) 处理日 lane, lane + lanes, ...
// 截面: cs_try_open 等本日全部 TS 写完, 逐拍 compute_and_store (实盘同一调用), cs_close 交给 IO.
// 落盘: io_try_open 等本日截面写完, 逐层落盘, io_close 清零交还 slot, 直到本核的日期刷完.
// 档无关, 各自 TU 显式实例化两档 (预取 / 时序随档的源进档 TU, 见 StagePf.hpp / StageTs.hpp)
// 截面用时 (特征面板 Node Time): 每截面核一份, 跑完由 pipeline 合并落盘.
//   cols[层][列] = core::Cs::col_cycles; total = 各日 begin_day → end_day 的 TSC 周期 (total − Σ列 = 有效集扫描 / 旁读读入 / 节拍调度)
struct CsClock {
  std::array<std::vector<uint64_t>, kLevelCount> cols;
  uint64_t total = 0;
  uint64_t days = 0;
};
template <class T>
void cs_loop(const StageCtx<T> &ctx, CsClock &clock);
template <class T>
void io_loop(const StageCtx<T> &ctx);

} // namespace features::compute
