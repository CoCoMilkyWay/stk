#include "features/engine/compute/batch/Stages.hpp"

#include "features/engine/graph/Cs.hpp"
#include "features/engine/store/write/Store.hpp"
#include "lib/base/log/Log.hpp"
#include "lib/base/log/Profiler.hpp"

#include <cstdio>

namespace features::compute {

// 本核发布槽 (单写者): work = 累计已扫拍格, idle_us = 累计干等微秒; 天数前沿 = store.query_cs_done(), 渲染线程自取
// 第 lane 核只做日 lane, lane + lanes, ... (core::Cs 日间无状态, 各核一个实例); clock = 本核截面用时 (退出时交出)
template <class T>
void cs_loop(const StageCtx<T> &ctx, CsClock &clock) {
  const size_t lane = ctx.lane, lanes = ctx.lanes;
  assert(lane < lanes);
  const int worker_id = ctx.worker_id;
  store::Store<T> &store = ctx.store;
  const std::span<const base::Ymd> dates = ctx.dates;
  const std::atomic<bool> &cancel = ctx.cancel;
  Stats::Core &stat = ctx.stat;
  TRACE_NS("CSWorker", 5);
  TRACE_VALUE(worker_id);
  TRACE_THREAD(("cs_worker_" + std::to_string(worker_id)).c_str());

  const size_t total_dates = dates.size();
  size_t completed_dates = 0;
  size_t timeslots_done = 0;

  base::log::log("worker_" + std::to_string(worker_id), "Started: " + std::to_string(total_dates) + " dates to process");

  // 本核的截面实例 (各层截面列的缓冲与计算 + cs_valid 成员位)
  using Core = core::Cs<T>;
  Core core(store.query_A(), ctx.members, ctx.libs);

  // Date-first traversal
  for (size_t date_idx = lane; date_idx < total_dates; date_idx += lanes) {
    if (cancel.load(std::memory_order_relaxed))
      break;
    TRACE_N("DateLoop");
    const base::Ymd date = dates[date_idx];
    TRACE_TEXT_S(base::dense(date).c_str());

    // 按日流控: 等全部 TS 写完本日, 返回后本档各层张量整体可读.
    // 数值一致性由输入契约锚定 (CS 只读秒网格张量行, 见 core/Cs.hpp),
    // 与"CS 流式伴随还是整日后扫"的调度形态无关, 结果逐值相同.
    // Cancel 即退 (循环顶): 取消后的截面是弃子, 多算是浪费, 更不能拿退出条件去赌 TS 侧计数的时序.
    typename store::Store<T>::Day day;
    {
      TRACE_N("WaitSync");
      TRACE_COLOR(base::kTraceOrange);
      day = wait_open(cancel, stat, [&] { return store.cs_try_open(date_idx); });
    }
    if (!day)
      break;

    // 尾窗日 (续算): 截面列随张量读回, 照旧有效 (截面只读 TS 列) → 只 close 交给 IO
    if (date_idx < ctx.tail) {
      store.cs_close(day);
      ++completed_dates;
      continue;
    }

    // 有效拍 (Lob = 秒 [0, 15300), Bar = 分钟 [0, 255)): 末行是哨兵 (label lookahead 落点), 不进截面
    const uint64_t t0 = __builtin_ia32_rdtsc();
    core.begin_day(day, store.cs_prev(day), date, date_idx > 0 ? dates[date_idx - 1] : base::Ymd{0});
    const size_t beats = level_valid_rows(Core::kBeatLevel);
    for (size_t t = 0; t < beats; ++t) {
      TRACE_N("TimeslotLoop");
      TRACE_VALUE(t);
      core.compute_and_store(t);
      stat.work.store(++timeslots_done, std::memory_order_relaxed); // 秒格计数 (带宽标定用)
    }
    core.end_day();
    clock.total += __builtin_ia32_rdtsc() - t0;
    ++clock.days;

    ++completed_dates;

    // 本日截面完成, slot 交给 IO 落盘
    store.cs_close(day);

    base::log::log("worker_" + std::to_string(worker_id), std::to_string(date) + " completed: " + std::to_string(beats) + " timeslots");

    TRACE_FRAME;
  }

  clock.cols = core.col_cycles();
  const bool cancelled = cancel.load(std::memory_order_relaxed);

  if (cancelled)
    base::log::log("worker_" + std::to_string(worker_id), "Cancelled after " + std::to_string(completed_dates) + " dates");
  else
    base::log::log("worker_" + std::to_string(worker_id), "Completed: " + std::to_string(total_dates) + " dates processed");
}

#define CS_LOOP_INSTANTIATE(T, ns) template void cs_loop<ns::Tier>(const StageCtx<ns::Tier> &, CsClock &);
ALL_TIERS(CS_LOOP_INSTANTIATE)
#undef CS_LOOP_INSTANTIATE

} // namespace features::compute
