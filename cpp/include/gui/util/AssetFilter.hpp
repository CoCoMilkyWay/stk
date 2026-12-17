// 资产筛选栏控件 (Market → ASSET 与 Features → OrderFlow 共用)
//
// 两页筛选口径同源、数据源不同:
//   ASSET     = AssetInfo 全局快照 (StockInfo: 字符串行业码, 静态上市状态)
//   OrderFlow = 锚点日 L_1min 落盘列 (逐日 PIT: 数字 SW2021 行业 ID)
// 所以这里只共享控件本身与 ST/Listed/Board 三维的选项表; 行业维 (键类型不同)
// 和尾部统计由各页自绘.
#pragma once

#include "gui/util/Board.hpp" // BoardType (全 GUI 通用口径)
#include "gui/util/Theme.hpp"
#include "imgui.h"

#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace GUI::Filter {

// ============================================================================
// 多选筛选胶囊
// ============================================================================
// 一枚圆角胶囊「名: 值」(名 = label 里 ## 之前), 宽随字; 没筛 = 控件底淡字, 筛了 = 亮底亮字; 点开 = 勾选列表 (+ All 清空).
// items: (取值, 显示名); selected 空集 = "全选/不过滤" (与两页的过滤判据一致,
// 而不是"什么都不选"). 值: 空 = "All"; 少量选中 = 逐项列出; 过长 = "N selected".
// 返回本帧是否发生变更 (OrderFlow 靠它 bump Filter::epoch).
template <typename T>
bool MultiSelectCombo(const char *label, const std::vector<std::pair<T, std::string>> &items, std::set<T> &selected) {
  std::string preview;
  if (selected.empty()) {
    preview = "All";
  } else {
    for (const auto &[value, text] : items) {
      if (selected.count(value)) {
        if (!preview.empty())
          preview += ", ";
        preview += text;
      }
    }
    if (preview.size() > 24)
      preview = std::to_string(selected.size()) + " selected";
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
    if (ImGui::SmallButton("All")) {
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
inline const std::vector<std::pair<int, std::string>> &StItems(bool with_delist_period) {
  static const std::vector<std::pair<int, std::string>> without = {
      {0, "正常"}, {1, "ST"}, {2, "*ST"}};
  static const std::vector<std::pair<int, std::string>> with = {
      {0, "正常"}, {1, "ST"}, {2, "*ST"}, {3, "退市整理"}};
  return with_delist_period ? with : without;
}

inline const std::vector<std::pair<int, std::string>> &ListedItems() {
  static const std::vector<std::pair<int, std::string>> items = {{0, "在市"}, {1, "退市"}};
  return items;
}

// Board. T = BoardType (ASSET 直接存枚举) 或 int (OrderFlow: OrderFlow::Filter::board 存底层值).
// 不含 BoardType::All 哨兵 —— 空集已经等价于全选.
template <typename T>
const std::vector<std::pair<T, std::string>> &BoardItems() {
  static const std::vector<std::pair<T, std::string>> items = {
      {static_cast<T>(BoardType::Unknown), "Unknown"},
      {static_cast<T>(BoardType::SH_Main), "沪主板"},
      {static_cast<T>(BoardType::SZ_Main), "深主板"},
      {static_cast<T>(BoardType::STAR), "科创板"},
      {static_cast<T>(BoardType::ChiNext), "创业板"},
      {static_cast<T>(BoardType::BSE), "北交所"}};
  return items;
}

// ============================================================================
// ST + Listed + Board 三维
// ============================================================================
// 同一行内画三个下拉. 首个不 SameLine —— 调用方要接在前面内容之后就自己先
// ImGui::SameLine(); 行业维同理由调用方 SameLine 后自绘.
// id_suffix 隔离 ImGui ID (两页可能同帧存在).
template <typename BoardT>
bool CommonFilters(const char *id_suffix, bool st_with_delist_period,
                   std::set<int> &st, std::set<int> &listed, std::set<BoardT> &board) {
  const std::string suffix(id_suffix);
  bool changed = false;

  changed |= MultiSelectCombo(("ST##st" + suffix).c_str(), StItems(st_with_delist_period), st);
  ImGui::SameLine();
  changed |= MultiSelectCombo(("Listed##listed" + suffix).c_str(), ListedItems(), listed);
  ImGui::SameLine();
  changed |= MultiSelectCombo(("Board##board" + suffix).c_str(), BoardItems<BoardT>(), board);
  return changed;
}

} // namespace GUI::Filter
