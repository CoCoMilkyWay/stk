#pragma once

#include "features/engine/compute/batch/Stages.hpp"
#include "features/engine/compute/batch/TierFeed.hpp"
#include "features/engine/store/write/Store.hpp"
#include "lib/base/log/Log.hpp"
#include "lib/base/log/Profiler.hpp"

#include <string>

namespace features::compute {

// 预取: 第 lane 核 (共 lanes 核) 备日 lane, lane + lanes, ... 的源 (各日写各自的源格, 互不握手).
// 流控 = store.pf_try_open (源格 d % F 的前主日已计满, 无读者 ⇒ 可复用; 软源同一份流控, 见 store::Ring).
template <class T>
void pf_loop(const StageCtx<T> &ctx, TierFeed<T> &feed) {
  const size_t lane = ctx.lane, lanes = ctx.lanes;
  assert(lane < lanes);
  const int worker_id = ctx.worker_id;
  store::Store<T> &store = ctx.store;
  const std::atomic<bool> &cancel = ctx.cancel;
  // 本核发布槽 (单写者): work = 累计备源字节, idle_us = 累计流控干等微秒
  Stats::Core &stat = ctx.stat;

  TRACE_NS("PrefetchWorker", 5);
  TRACE_VALUE(worker_id);
  TRACE_THREAD(("prefetch_worker_" + std::to_string(worker_id)).c_str());

  const size_t total_dates = ctx.dates.size();

  base::log::log("worker_" + std::to_string(worker_id), "Prefetch started: " + std::to_string(total_dates) + " dates");

  size_t cumulative_bytes = 0;
  size_t completed_dates = 0;

  for (size_t date_idx = lane; date_idx < total_dates; date_idx += lanes) {
    if (cancel.load(std::memory_order_relaxed))
      break;

    TRACE_N("DateLoop");
    TRACE_TEXT_S(base::dense(ctx.dates[date_idx]).c_str());

    bool open;
    {
      TRACE_N("GateWait");
      TRACE_COLOR(base::kTraceOrange);
      open = wait_open(cancel, stat, [&] { return store.pf_try_open(date_idx); });
    }
    if (!open)
      break;

    if (date_idx >= ctx.tail) { // 尾窗日只 close (TS 不读其源)
      TRACE_N("ReadFiles");
      cumulative_bytes += feed.prefetch(date_idx);
      stat.work.store(cumulative_bytes, std::memory_order_relaxed);
    }

    store.pf_close(date_idx, TierFeed<T>::kHardFeed);
    ++completed_dates;

    TRACE_FRAME;
  }

  const bool cancelled = cancel.load(std::memory_order_relaxed);

  if (cancelled)
    base::log::log("worker_" + std::to_string(worker_id), "Prefetch cancelled: " + std::to_string(cumulative_bytes) + " bytes across " + std::to_string(completed_dates) + " dates");
  else
    base::log::log("worker_" + std::to_string(worker_id), "Prefetch completed: " + std::to_string(cumulative_bytes) + " bytes across " + std::to_string(completed_dates) + " dates");
}

} // namespace features::compute
