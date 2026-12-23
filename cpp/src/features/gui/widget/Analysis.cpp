#include "features/gui/widget/Analysis.hpp"
#include "features/engine/schema/Integrity.hpp"
#include "features/engine/schema/Meta.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "lib/base/text/Format.hpp" // kNa
#include "shared/gui/task/Task.hpp"
#include "shared/gui/theme/Theme.hpp"

#include "imgui.h"
#include "implot.h"
#include "shared/gui/widget/Widget.hpp"

#include <string>

namespace features::gui {

// ============================================================================
// 状态面
// ============================================================================

int render_stream_control(const base::Progress &st, bool can_compute, const char *unit) {
  int action = 0;
  ImGui::BeginDisabled(st.busy() || !can_compute);
  if (kit::primary("重算", kit::btn_size()))
    action = 1;
  ImGui::EndDisabled();
  ImGui::SameLine();
  ImGui::BeginDisabled(!st.busy());
  if (kit::tone("停止", kit::theme::kBad, kit::btn_size()))
    action = -1;
  ImGui::EndDisabled();
  ImGui::SameLine(0, kit::em(1.0f));
  kit::text_phase(st.phase.load(std::memory_order_acquire));
  ImGui::SameLine(0, 0);
  ImGui::Text(" (%s %zu/%zu)", unit, st.done.load(std::memory_order_relaxed), st.total.load(std::memory_order_relaxed));
  return action;
}

std::string col_label(const ColRef &c) {
  return std::string(meta::column(c).code) + "  (" + store::lib_name(c.lib) + " " + level_name(c.level) + ")";
}

// ============================================================================
// 值账目
// ============================================================================

ImVec4 min_max_color(float val) {
  if (val > 100.0f || val < -100.0f)
    return kit::theme::kBad;
  return kit::theme::kOk;
}

ImVec4 zero_pct_color(float pct) {
  if (pct >= 10.0f)
    return kit::theme::kBad;
  if (pct >= 5.0f)
    return kit::theme::kWarn;
  return kit::theme::kOk;
}

ImVec4 nan_inf_pct_color(float pct) {
  if (pct >= 1.0f)
    return kit::theme::kBad;
  if (pct > 0.0f)
    return kit::theme::kWarn;
  return kit::theme::kOk;
}

void render_integrity(const Integrity &it) {
  auto item = [](const char *name, size_t n, const ImVec4 &color, float pct) {
    ImGui::Text("%s: %zu (", name, n);
    ImGui::SameLine(0, 0);
    ImGui::TextColored(color, "%.1f%%", pct);
    ImGui::SameLine(0, 0);
    ImGui::Text(")");
    ImGui::SameLine();
  };
  const float invalid_pct = it.invalid_pct(), zero_pct = it.zero_pct(), nan_pct = it.nan_pct(), inf_pct = it.inf_pct();
  item("无效", it.n_invalid(), nan_inf_pct_color(invalid_pct), invalid_pct);
  item("零", it.n_zero, zero_pct_color(zero_pct), zero_pct);
  item("NaN", it.n_nan, nan_inf_pct_color(nan_pct), nan_pct);
  item("+Inf", it.n_pos_inf, nan_inf_pct_color(inf_pct), inf_pct);
  item("-Inf", it.n_neg_inf, nan_inf_pct_color(inf_pct), inf_pct);

  // 无有效样本时 min/max 恒为 ±inf, 显示 --
  if (it.n_valid == 0) {
    ImGui::Text("最小 %s  最大 %s", base::kNa, base::kNa);
    return;
  }
  ImGui::Text("最小 ");
  ImGui::SameLine(0, 0);
  ImGui::TextColored(min_max_color(it.val_min), "%.2f", it.val_min);
  ImGui::SameLine();
  ImGui::Text("最大 ");
  ImGui::SameLine(0, 0);
  ImGui::TextColored(min_max_color(it.val_max), "%.2f", it.val_max);
}

// ============================================================================
// 绘图
// ============================================================================

void plot_highlight_line(const float *x, const float *y, size_t n) {
  ImPlot::PushStyleVar(ImPlotStyleVar_LineWeight, 5.0f);
  ImPlot::SetNextLineStyle(kit::theme::kHi, 1.0f);
  ImPlot::PlotLine("##hl_outline", x, y, static_cast<int>(n));
  ImPlot::PopStyleVar();
  ImPlot::PushStyleVar(ImPlotStyleVar_LineWeight, 3.0f);
  ImPlot::SetNextLineStyle(kit::theme::kAcc, 1.0f);
  ImPlot::PlotLine("##hl", x, y, static_cast<int>(n));
  ImPlot::PopStyleVar();
}

} // namespace features::gui
