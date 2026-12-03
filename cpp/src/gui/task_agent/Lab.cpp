// Lab — 见头文件
#include "gui/task_agent/Lab.hpp"

#include "gui/engine/Load.hpp"
#include "shared/Progress.hpp"

#include <algorithm>

namespace GUI::Agent {

// =============================================================================
// Lab: 单线程 Async worker (与左翼 Chat 同形; 进度面与 worker 同持, 同 Chat 的流面)
// =============================================================================
Lab::Lab() : Lab(std::make_shared<Progress>()) {}

Lab::Lab(std::shared_ptr<Progress> prog)
    : Async([prog](LabReq &r, const Pipe &pipe) -> Commit {
        prog->begin(Phase::Loading, 0);
        Engine::FactorFlow flow(pipe.cancel, *prog, r.batch ? Engine::Prio::Batch : Engine::Prio::Interactive);
        static const ViewEnv kNoEnv;
        Bay bay{r.env ? *r.env : kNoEnv, flow, pipe};
        Commit done = r.task(bay);
        return bay.cancelled() ? Commit{} : done;
      }),
      prog_(std::move(prog)) {}

void Lab::live(LabLive &dst) const {
  const size_t tot = prog_->total.load(std::memory_order_relaxed);
  const size_t dn = prog_->done.load(std::memory_order_relaxed);
  dst.frac = tot > 0 ? std::clamp(static_cast<double>(dn) / static_cast<double>(tot), 0.0, 1.0) : 0.0;
}

} // namespace GUI::Agent
