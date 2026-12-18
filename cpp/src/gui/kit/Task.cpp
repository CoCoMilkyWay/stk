#include "gui/kit/Task.hpp"
#include "app/state/SharedData.hpp"
#include "gui/kit/Theme.hpp"
#include "imgui.h"

#include <algorithm>
#include <cassert>
#include <string>

namespace kit {

// 全局唯一色表: 颜色只由 Kind 决定, 任务只产出 (Kind, text)
ImVec4 StatusColor(state::TaskStatus::Kind kind) {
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

void TextPhase(base::Phase p) { ImGui::TextColored(StatusColor(state::PhaseKind(p)), "%s", PhaseName(p)); }

void TextProgress(const base::Progress &p) {
  const base::Phase ph = p.phase.load(std::memory_order_acquire);
  const size_t total = p.total.load(std::memory_order_relaxed);
  if (p.busy() && total > 0)
    ImGui::TextColored(StatusColor(state::PhaseKind(ph)), "%s %zu/%zu", PhaseName(ph), p.done.load(std::memory_order_relaxed), total);
  else
    TextPhase(ph);
}

state::TaskStatus RowStatus(const state::SharedData &data, const TaskHandle &t, int idx) {
  if (!t.Status)
    return {};
  if (idx >= 0 || t.tabs.empty())
    return t.Status(data, idx);
  return SpanStatus(data, t, 0, (int)t.tabs.size());
}

state::TaskStatus SpanStatus(const state::SharedData &data, const TaskHandle &t, int lo, int hi) {
  assert(0 <= lo && lo <= hi && hi <= (int)t.tabs.size());
  if (!t.Status)
    return {};
  state::TaskStatus top;
  for (int j = lo; j < hi; j++) {
    state::TaskStatus s = t.Status(data, j);
    if (s.kind > top.kind)
      top = std::move(s);
  }
  if (top.kind == state::TaskStatus::Kind::Ready)
    top.text = "done";
  return top;
}

} // namespace kit
