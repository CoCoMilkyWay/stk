// 资产筛选栏控件 (Market → ASSET 与 Features → OrderFlow 共用)
//
// 两页筛选口径同源、数据源不同:
//   ASSET     = asset::Info 全局快照 (StockInfo: 字符串行业码, 静态上市状态)
//   OrderFlow = 锚点日 L_1min 落盘列 (逐日 PIT: 数字 SW2021 行业 ID)
// 所以这里只共享控件本身与 ST / 上市 / 板块 三维的选项表; 行业维 (键类型不同)
// 和尾部统计由各页自绘.
#pragma once

#include "imgui.h"
#include "lib/rule/Sec.hpp"
#include "shared/gui/theme/Theme.hpp"

#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kit::assetfilter {

// ============================================================================
// 多选筛选胶囊
// ============================================================================
// 一枚圆角胶囊「名: 值」(名 = label 里 ## 之前), 宽随字; 没筛 = 控件底淡字, 筛了 = 亮底亮字; 点开 = 勾选列表 (+ 全部 = 清空).
// items: (取值, 显示名); selected 空集 = "全选/不过滤" (与两页的过滤判据一致,
// 而不是"什么都不选"). 值: 空 = "全部"; 少量选中 = 逐项列出; 过长 = "已选 N".
// 返回本帧是否发生变更 (OrderFlow 靠它 bump Filter::epoch).
template <typename T>
bool multi_select_combo(const char *label, const std::vector<std::pair<T, std::string>> &items, std::set<T> &selected) {
  std::string preview;
  if (selected.empty()) {
    preview = "全部";
  } else {
    for (const auto &[value, text] : items) {
      if (selected.count(value)) {
        if (!preview.empty())
          preview += ", ";
        preview += text;
      }
    }
    if (preview.size() > 24)
      preview = "已选 " + std::to_string(selected.size());
  }

  const std::string_view lb(label);
  const std::string name(lb.substr(0, lb.find("##")));
  const std::string text = name.empty() ? preview : name + ": " + preview;
  const bool on = !selected.empty();
  bool changed = false;
  ImGui::PushStyleColor(ImGuiCol_Text, on ? theme::kHi : theme::kSub);
  ImGui::PushStyleColor(ImGuiCol_FrameBg, on ? theme::kFrameOn : theme::kFrame);
  ImGui::PushStyleColor(ImGuiCol_FrameBgHovered, theme::kFrameHi);
  ImGui::PushStyleVar(ImGuiStyleVar_FrameRounding, ImGui::GetFrameHeight() * 0.5f);
  ImGui::SetNextItemWidth(ImGui::CalcTextSize(text.c_str()).x + 2.0f * ImGui::GetStyle().FramePadding.x);
  const bool open = ImGui::BeginCombo(("##" + std::string(label)).c_str(), text.c_str(), ImGuiComboFlags_NoArrowButton);
  ImGui::PopStyleVar();
  ImGui::PopStyleColor(3);
  if (open) {
    for (const auto &[value, text] : items) {
      bool is_selected = selected.count(value) != 0;
      if (ImGui::Checkbox(text.c_str(), &is_selected)) {
        if (is_selected)
          selected.insert(value);
        else
          selected.erase(value);
        changed = true;
      }
    }
    ImGui::Separator();
    if (ImGui::SmallButton("全部")) {
      selected.clear();
      changed = true;
    }
    ImGui::EndCombo();
  }
  return changed;
}

// ============================================================================
// 选项表
// ============================================================================

// ST. with_delist_period: OrderFlow 的 risk_warn 有 3=退市整理期, 而 ASSET 的
// GetStLevel 只产 0..2 —— 传 false 免得列出永不命中的选项.
inline const std::vector<std::pair<int, std::string>> &st_items(bool with_delist_period) {
  static const std::vector<std::pair<int, std::string>> without = {
      {0, "正常"}, {1, "ST"}, {2, "*ST"}};
  static const std::vector<std::pair<int, std::string>> with = {
      {0, "正常"}, {1, "ST"}, {2, "*ST"}, {3, "退市整理"}};
  return with_delist_period ? with : without;
}

inline const std::vector<std::pair<int, std::string>> &listed_items() {
  static const std::vector<std::pair<int, std::string>> items = {{0, "在市"}, {1, "退市"}};
  return items;
}

// 板块 = lib/rule/Sec.hpp 板块表逐行
inline const std::vector<std::pair<rule::Board, std::string>> &board_items() {
  static const std::vector<std::pair<rule::Board, std::string>> items = [] {
    std::vector<std::pair<rule::Board, std::string>> v;
    for (int b = 0; b < rule::kBoardCount; ++b)
      v.emplace_back(static_cast<rule::Board>(b), rule::kBoardDefs[b].name);
    return v;
  }();
  return items;
}

// ============================================================================
// ST + 上市 + 板块 三维
// ============================================================================
// 同一行内画三个下拉. 首个不 SameLine —— 调用方要接在前面内容之后就自己先
// ImGui::SameLine(); 行业维同理由调用方 SameLine 后自绘.
// id_suffix 隔离 ImGui ID (两页可能同帧存在).
inline bool common_filters(const char *id_suffix, bool st_with_delist_period,
                           std::set<int> &st, std::set<int> &listed, std::set<rule::Board> &board) {
  const std::string suffix(id_suffix);
  bool changed = false;

  changed |= multi_select_combo(("ST##st" + suffix).c_str(), st_items(st_with_delist_period), st);
  ImGui::SameLine();
  changed |= multi_select_combo(("上市##listed" + suffix).c_str(), listed_items(), listed);
  ImGui::SameLine();
  changed |= multi_select_combo(("板块##board" + suffix).c_str(), board_items(), board);
  return changed;
}

} // namespace kit::assetfilter
