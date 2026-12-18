#include "app/state/TaskState.hpp"

#include <cassert>
#include <utility>

TaskStatus::Kind PhaseKind(Phase p) {
  switch (p) {
  case Phase::Idle:
  case Phase::Cancelled:
    return TaskStatus::Kind::Muted;
  case Phase::Scanning:
  case Phase::Loading:
  case Phase::Running:
    return TaskStatus::Kind::Busy;
  case Phase::Done:
    return TaskStatus::Kind::Ready;
  }
  assert(false && "unknown Phase");
  return TaskStatus::Kind::None;
}

TaskStatus ProgressStatus(const Progress &p, const char *verb) {
  const Phase ph = p.phase.load(std::memory_order_acquire);
  if (ph == Phase::Idle)
    return {};
  const TaskStatus::Kind kind = PhaseKind(ph);
  const bool busy = kind == TaskStatus::Kind::Busy;
  std::string text = busy && verb ? verb : PhaseName(ph);
  const size_t total = p.total.load(std::memory_order_relaxed);
  if (busy && total > 0)
    text += " " + std::to_string(100 * p.done.load(std::memory_order_relaxed) / total) + "%";
  return {kind, std::move(text)};
}
