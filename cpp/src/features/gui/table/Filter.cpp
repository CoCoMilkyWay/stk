#include "features/gui/table/Common.hpp"
#include "features/schema/Integrity.hpp"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <set>
#include <string_view>

namespace features::gui::detail {

namespace {

template <class K, class V>
bool admits(const std::set<K> &s, const V &v) { return s.empty() || s.contains(v); }

bool passes(const Feature::Selection &sel, const ColMeta &f, const char *cat2) {
  return admits(sel.filter_data_type, f.data_type) && admits(sel.filter_cat_l1, std::string_view(f.cat_l1)) &&
         admits(sel.filter_cat_l2, std::string_view(cat2)) && admits(sel.filter_ts_tf, f.ts_tf) &&
         admits(sel.filter_cs_method, f.cs_method); // CS Tf 不参与过滤
}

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

// (需持 preview 锁) 当前层过滤后的行集
void filter_rows(const Feature &feature, const app::Preview &pv, std::vector<int> &out) {
  const Feature::Selection &sel = feature.selection;
  const auto &features = feature.meta().features[sel.selected_level];
  out.clear();
  for (size_t i = 0; i < features.size(); ++i)
    if (passes(sel, features[i], effective_cat2(features[i], pv.cell(sel.tier, sel.selected_level, i))))
      out.push_back(static_cast<int>(i));
}

void filter_bar(Feature::Selection &sel) {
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
