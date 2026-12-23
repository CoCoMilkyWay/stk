#include "features/gui/widget/Selection.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "features/gui/widget/PoolTip.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <cstdio>
#include <optional>
#include <string>

namespace features::gui {

void Selection::clear_filters() {
  filter_data_type.clear();
  filter_cat_l1.clear();
  filter_cat_l2.clear();
  filter_ts_tf.clear();
  filter_cs_method.clear();
}

void render_scope(state::SharedData &data, Selection &sel) {
  ImGui::TextColored(kit::theme::kAcc, "1. 范围");
  ImGui::SameLine(0, kit::em(1.0f));
  ImGui::TextDisabled("池");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(9.0f));
  if (ImGui::BeginCombo("##pool", store::pool_def(sel.pool).name_cn.c_str())) {
    static PoolMarks marks; // 行标 (GUI 线程; 下拉打开时现数)
    if (ImGui::IsWindowAppearing())
      marks = pool_marks();
    if (const std::optional<PoolId> p = pool_items(data, sel.pool, marks, "##pool_order"))
      sel.pool = *p; // 选中是 ColRef (带库), 切池保留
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
  if (!has_level(sel.tier, static_cast<size_t>(sel.level)))
    sel.level = L_1min; // 档缺该层 (Bar 无 L_sec, Lob 无分钟箱层 / L_1day); 两档都有 L_1min

  // 换层只换视图: 选中是 ColRef (带层), 跨层保留. 项带该层特征数
  ImGui::SameLine(0, kit::em(1.0f));
  ImGui::TextDisabled("层");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(9.0f));
  const auto level_label = [&](size_t level) {
    char label[48];
    std::snprintf(label, sizeof(label), "%s (%zu)", level_name(level), level_info(sel.tier, level).n_fields);
    return std::string(label);
  };
  if (ImGui::BeginCombo("##level", level_label(static_cast<size_t>(sel.level)).c_str())) {
    for (size_t level = 0; level < kLevelCount; ++level) {
      if (!has_level(sel.tier, level))
        continue;
      if (ImGui::Selectable(level_label(level).c_str(), sel.level == static_cast<int>(level)))
        sel.level = static_cast<int>(level);
    }
    ImGui::EndCombo();
  }
  ImGui::Separator();
}

} // namespace features::gui
