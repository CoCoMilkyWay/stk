#include "shared/gui/task/Task.hpp"
#include "imgui.h"
#include "lib/base/thread/Progress.hpp"
#include "shared/gui/theme/Theme.hpp"

#include <cassert>
#include <string>

namespace kit {

// 全局唯一色表: 颜色只由 Kind 决定, 任务只产出 (Kind, text)
ImVec4 status_color(state::TaskStatus::Kind kind) {
  switch (kind) {
  case state::TaskStatus::Kind::Muted:
    return kit::theme::kDim;
  case state::TaskStatus::Kind::Ready:
    return kit::theme::kOk;
  case state::TaskStatus::Kind::Warn:
    return kit::theme::kWarn;
  case state::TaskStatus::Kind::Error:
    return kit::theme::kBad;
  case state::TaskStatus::Kind::Busy:
    return kit::theme::kBusy;
  case state::TaskStatus::Kind::None:
    break;
  }
  assert(false && "Kind::None 无色");
  return {};
}

void text_phase(base::Phase p) { ImGui::TextColored(status_color(state::phase_kind(p)), "%s", phase_name(p)); }

void text_progress(const base::Progress &p) {
  const base::Phase ph = p.phase.load(std::memory_order_acquire);
  const size_t total = p.total.load(std::memory_order_relaxed);
  if (p.busy() && total > 0)
    ImGui::TextColored(status_color(state::phase_kind(ph)), "%s %zu/%zu", phase_name(ph), p.done.load(std::memory_order_relaxed), total);
  else
    text_phase(ph);
}

state::TaskStatus row_status(const state::SharedData &data, const TaskHandle &t, int idx) {
  if (!t.status)
    return {};
  if (idx >= 0 || t.tabs.empty())
    return t.status(data, idx);
  return span_status(data, t, 0, (int)t.tabs.size());
}

state::TaskStatus span_status(const state::SharedData &data, const TaskHandle &t, int lo, int hi) {
  assert(0 <= lo && lo <= hi && hi <= (int)t.tabs.size());
  if (!t.status)
    return {};
  state::TaskStatus top;
  for (int j = lo; j < hi; j++) {
    state::TaskStatus s = t.status(data, j);
    if (s.kind > top.kind)
      top = std::move(s);
  }
  if (top.kind == state::TaskStatus::Kind::Ready)
    top.text = "done";
  return top;
}

} // namespace kit
