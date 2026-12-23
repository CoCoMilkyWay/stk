#include "features/engine/schema/Integrity.hpp"
#include "features/gui/tab/table/Common.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <array>
#include <cstdio>
#include <cstring>
#include <set>
#include <string_view>

namespace features::gui::detail {

namespace {

template <class E>
constexpr auto norm_enum_all() {
  std::array<E, static_cast<size_t>(E::Count)> a{};
  for (size_t i = 0; i < a.size(); ++i)
    a[i] = static_cast<E>(i);
  return a;
}
inline constexpr auto kTsTfIds = norm_enum_all<ts::TfId>();
inline constexpr auto kCsMethodIds = norm_enum_all<cs::MethodId>();

// 多选过滤下拉: 按钮 (全部 / 已选数) → 弹窗逐项勾选; text(v) = 项的显示名
template <class Set, class Items, class Text>
void render_filter(const char *label, Set &selected, const Items &items, Text &&text) {
  ImGui::PushID(label);
  ImGui::TextDisabled("%s", label);
  ImGui::SameLine();
  char btn[32];
  if (selected.empty())
    std::snprintf(btn, sizeof(btn), "全部###button");
  else
    std::snprintf(btn, sizeof(btn), "%zu###button", selected.size());
  if (ImGui::Button(btn, kit::btn_size(4.0f)))
    ImGui::OpenPopup("pick");
  ImGui::SetNextWindowPos(ImVec2(ImGui::GetItemRectMin().x, ImGui::GetItemRectMax().y), ImGuiCond_Appearing); // 贴按钮下沿
  if (ImGui::BeginPopup("pick")) {
    for (const auto &v : items) {
      bool on = selected.contains(v);
      if (ImGui::Checkbox(text(v).c_str(), &on)) {
        if (on)
          selected.insert(v);
        else
          selected.erase(v);
      }
    }
    ImGui::EndPopup();
  }
  ImGui::PopID();
}
std::string enum_text(auto v) {
  const EnumStr s = to_str(v);
  return std::string(s.en) + " (" + s.cn + ")";
}
std::string str_text(const char *v) { return v; }

} // namespace

// Cat2 过滤项 = 探测类 + 字段表人工 token (两档并集; dummy AUTO 不列, 与探测类重名去重)
std::span<const char *const> cat2_items() {
  static const std::vector<const char *> v = [] {
    std::vector<const char *> out(std::begin(kCat2Names), std::end(kCat2Names));
    for (size_t tier = 0; tier < kTierCount; ++tier)
      for (const char *t : meta::cats_l2(static_cast<TierId>(tier)))
        if (std::strcmp(t, kCat2Auto) != 0 && std::none_of(out.begin(), out.end(), [&](const char *u) { return std::strcmp(u, t) == 0; }))
          out.push_back(t);
    return out;
  }();
  return v;
}

void filter_bar(Selection &sel) {
  // ---- 2. 筛选 (各维 = 表的同名列) ----
  ImGui::TextColored(kit::theme::kAcc, "2. 筛选");
  ImGui::SameLine(0, kit::em(1.0f));
  render_filter("类型", sel.filter_data_type, kFeatureDataTypes, enum_text<FeatureDataType>);
  ImGui::SameLine(0, kit::em(1.0f));
  render_filter("一级", sel.filter_cat_l1, meta::cats_l1(sel.tier), str_text);
  ImGui::SameLine(0, kit::em(1.0f));
  render_filter("二级", sel.filter_cat_l2, cat2_items(), str_text);
  ImGui::SameLine(0, kit::em(1.0f));
  render_filter("时序归一", sel.filter_ts_tf, kTsTfIds, enum_text<ts::TfId>);
  ImGui::SameLine(0, kit::em(1.0f));
  render_filter("截面归一", sel.filter_cs_method, kCsMethodIds, enum_text<cs::MethodId>);
  ImGui::SameLine(0, kit::em(1.0f));
  if (ImGui::Button("重置", kit::btn_size()))
    sel.clear_filters();
  ImGui::Separator();
}

} // namespace features::gui::detail
