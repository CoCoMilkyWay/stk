// Lab — 见头文件
#include "agent/app/lab/Lab.hpp"

#include "alpha/engine/Load.hpp"

#include <algorithm>

namespace agent::app {

// =============================================================================
// Lab: 单线程 Async worker (与左翼 Chat 同形; 活面 = 进度面, 同 Chat 的流面)
// =============================================================================
Lab::Lab()
    : Async([](LabReq &r, const Pipe &pipe) -> Commit {
        pipe.face.begin(base::Phase::Loading, 0);
        alpha::engine::FactorFlow flow(pipe.cancel, pipe.face, r.batch ? alpha::engine::Prio::Batch : alpha::engine::Prio::Interactive);
        static const ViewEnv kNoEnv;
        Bay bay{r.env ? *r.env : kNoEnv, flow, pipe};
        Commit done = r.task(bay);
        return bay.cancelled() ? Commit{} : done;
      }) {}

void Lab::live(LabLive &dst) const {
  const size_t tot = face().total.load(std::memory_order_relaxed);
  const size_t dn = face().done.load(std::memory_order_relaxed);
  dst.frac = tot > 0 ? std::clamp(static_cast<double>(dn) / static_cast<double>(tot), 0.0, 1.0) : 0.0;
}

} // namespace agent::app
