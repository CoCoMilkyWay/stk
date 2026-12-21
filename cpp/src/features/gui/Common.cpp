#include "features/gui/Common.hpp"
#include "features/gui/PoolTip.hpp"
#include "features/schema/Feature.hpp"
#include "features/schema/Integrity.hpp"
#include "features/store/Lib.hpp"   // lib_name / pool_def
#include "lib/base/text/Format.hpp" // kNa
#include "lib/kit/task/Task.hpp"
#include "lib/kit/widget/Reorder.hpp"
#include "lib/state/PoolOrder.hpp"
#include "lib/state/SharedData.hpp"

#include "imgui.h"
#include "implot.h"
#include "lib/kit/widget/Widget.hpp"

#include <cstdio>
#include <optional>
#include <string>

namespace features::gui {

// ============================================================================
// 作用域条
// ============================================================================

void render_scope(state::SharedData &data) {
  Feature &feature = data.feature;
  Feature::Selection &sel = feature.selection;
  ImGui::TextColored(kit::theme::kAcc, "1. 范围");
  ImGui::SameLine(0, kit::em(1.0f));
  ImGui::TextDisabled("池");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(9.0f));
  if (ImGui::BeginCombo("##pool", store::pool_def(sel.pool).name_cn.c_str())) {
    kit::Reorder rd("##pool_order");
    const std::vector<PoolId> &po = state::pool_order();
    for (int i = 0; i < static_cast<int>(po.size()); ++i) {
      const PoolId p = po[i];
      const store::PoolDef &d = store::pool_def(p);
      const bool selected = sel.pool == p;
      if (ImGui::Selectable((d.name_cn + "###" + d.name).c_str(), selected))
        sel.pool = p; // 选中是 ColRef (带库), 切池保留
      rd.item(i, p >= store::kPinnedPools);
      if (ImGui::IsItemHovered())
        pool_tip(p);
      if (selected)
        ImGui::SetItemDefaultFocus();
    }
    if (const std::optional<base::Move> m = rd.end())
      state::move_pool(data, *m);
    ImGui::EndCombo();
  }
  ImGui::SameLine(0, kit::em(1.0f));
  ImGui::TextDisabled("档");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(5.0f));
  if (ImGui::BeginCombo("##tier", tier_name(sel.tier))) {
    for (const TierId t : kTierOrder)
      if (ImGui::Selectable(tier_name(t), sel.tier == t) && sel.tier != t) {
        sel.clear_filters(); // 换档 = 换字段表: 过滤作废
        sel.tier = t;
      }
    ImGui::EndCombo();
  }
  if (!has_level(sel.tier, static_cast<size_t>(sel.selected_level)))
    sel.selected_level = L_1min; // 档缺该层 (Bar 无 L_sec, Lob 无分钟箱层 / L_1day); 两档都有 L_1min

  // 换层只换视图: 选中是 ColRef (带层), 跨层保留. 项带该层特征数
  ImGui::SameLine(0, kit::em(1.0f));
  ImGui::TextDisabled("层");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(9.0f));
  const auto level_label = [&](size_t level) {
    char label[48];
    std::snprintf(label, sizeof(label), "%s (%zu)", level_name(level), feature.meta().features[level].size());
    return std::string(label);
  };
  if (ImGui::BeginCombo("##level", level_label(static_cast<size_t>(sel.selected_level)).c_str())) {
    for (size_t level = 0; level < kLevelCount; ++level) {
      if (!has_level(sel.tier, level))
        continue;
      if (ImGui::Selectable(level_label(level).c_str(), sel.selected_level == static_cast<int>(level)))
        sel.selected_level = static_cast<int>(level);
    }
    ImGui::EndCombo();
  }
  ImGui::Separator();
}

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

std::string col_label(const state::SharedData &data, const ColRef &c) {
  return std::string(data.feature.meta(c).code) + "  (" + store::lib_name(c.lib) + " " + level_name(c.level) + ")";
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
