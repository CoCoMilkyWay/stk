#include "shared/app/TaskStatus.hpp"
#include "lib/base/thread/Progress.hpp"

#include <cassert>
#include <utility>

namespace state {

TaskStatus::Kind phase_kind(base::Phase p) {
  switch (p) {
  case base::Phase::Idle:
  case base::Phase::Cancelled:
    return TaskStatus::Kind::Muted;
  case base::Phase::Scanning:
  case base::Phase::Loading:
  case base::Phase::Running:
    return TaskStatus::Kind::Busy;
  case base::Phase::Done:
    return TaskStatus::Kind::Ready;
  }
  assert(false && "unknown Phase");
  return TaskStatus::Kind::None;
}

TaskStatus progress_status(const base::Progress &p, const char *verb) {
  const base::Phase ph = p.phase.load(std::memory_order_acquire);
  if (ph == base::Phase::Idle)
    return {};
  const TaskStatus::Kind kind = phase_kind(ph);
  const bool busy = kind == TaskStatus::Kind::Busy;
  std::string text = busy && verb ? verb : phase_name(ph);
  const size_t total = p.total.load(std::memory_order_relaxed);
  if (busy && total > 0)
    text += " " + std::to_string(100 * p.done.load(std::memory_order_relaxed) / total) + "%";
  return {kind, std::move(text)};
}

} // namespace state
