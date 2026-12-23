#include "features/engine/compute/batch/Stages.hpp"
#include "lib/disk/Disk.hpp"

#include "features/engine/store/file/Day.hpp"
#include "features/engine/store/write/Store.hpp"
#include "lib/base/log/Log.hpp"
#include "lib/base/log/Profiler.hpp"

#include <cassert>
#include <cstdio>
#include <string>

namespace features::compute {

// 本核发布槽 (单写者): work = 已落盘字节, idle_us = 累计等截面 close 微秒; 天数前沿 = store.query_io_done()
// 第 lane 核只落日 lane, lane + lanes, ... (store::DayFile::Scratch 各核一份)
template <class T>
void io_loop(const StageCtx<T> &ctx) {
  const size_t lane = ctx.lane, lanes = ctx.lanes;
  assert(lane < lanes);
  const int worker_id = ctx.worker_id;
  store::Store<T> &store = ctx.store;
  const std::span<const base::Ymd> dates = ctx.dates;
  const std::atomic<bool> &cancel = ctx.cancel;
  Stats::Core &stat = ctx.stat;
  size_t cumulative_bytes = 0;

  TRACE_NS("IOWorker", 5);
  TRACE_VALUE(worker_id);
  TRACE_THREAD(("io_worker_" + std::to_string(worker_id)).c_str());

  const size_t total_dates = dates.size();
  const size_t lane_dates = total_dates > lane ? (total_dates - lane + lanes - 1) / lanes : 0;
  size_t completed_dates = 0;

  base::log::log("worker_" + std::to_string(worker_id), "Started: " + std::to_string(lane_dates) + " dates to flush");

  store::DayFile::Scratch scratch; // 跨日复用, 稳态零分配
  // 循环顶不查 cancel (与其余三角色唯一的不同): 截面已 close 的日子刷完再走 ——
  // wait_open 先试后查 cancel, 刷到本核首个未截面 (或次日未截面: 次日截面跨日读本日 slot; 或别核卡住前缀而未轮到 slot) 的日才返回空. 不能拿 cancel 后"TS 不会再计满"当等待条件:
  // CS 按 cancel 即退, 而某个 TS 可能之后才把在飞的一天计满, 等它就是死等.
  for (size_t date_idx = lane; date_idx < total_dates; date_idx += lanes) {
    TRACE_N("FlushLoop");
    TRACE_VALUE(date_idx);

    typename store::Store<T>::Day day;
    {
      TRACE_N("WaitForData");
      TRACE_COLOR(base::kTraceOrange);
      day = wait_open(cancel, stat, [&] { return store.io_try_open(date_idx, date_idx + 1 == total_dates); });
    }
    if (!day)
      break;

    // 按层序落盘 (最后一层 = 本日 commit 标记), 清零交还 slot
    size_t flushed_bytes = 0;
    {
      TRACE_N("FlushDay");
      TRACE_COLOR(base::kTraceRed);
      disk::Key day_key = store::lib_key(store.query_lib());
      day_key.date = dates[date_idx];
      disk::ensure(disk::LibDay, day_key);
      for (size_t level = 0; level < kLevelCount; ++level)
        if (T::has(level))
          flushed_bytes += store::DayFile::write(store::lib_day_file(store.query_lib(), dates[date_idx], level), T::kLevels[level], day.slot->data[level], day.A, store.query_axis_hash(), scratch);
      store.io_close(day);
    }

    ++completed_dates;
    cumulative_bytes += flushed_bytes;
    stat.work.store(cumulative_bytes, std::memory_order_relaxed);
    base::log::log("worker_" + std::to_string(worker_id), "Flushed: " + std::to_string(completed_dates) + "/" + std::to_string(lane_dates));

    TRACE_FRAME;
  }

  if (completed_dates < lane_dates)
    base::log::log("worker_" + std::to_string(worker_id), "Cancelled after " + std::to_string(completed_dates) + " dates");
  else
    base::log::log("worker_" + std::to_string(worker_id), "Completed: " + std::to_string(lane_dates) + " dates flushed");
}

#define IO_LOOP_INSTANTIATE(T, ns) template void io_loop<ns::Tier>(const StageCtx<ns::Tier> &);
ALL_TIERS(IO_LOOP_INSTANTIATE)
#undef IO_LOOP_INSTANTIATE

} // namespace features::compute
