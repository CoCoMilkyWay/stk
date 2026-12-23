#pragma once

#include "features/engine/schema/Feature.hpp"
#include "features/gui/tab/TabTable.hpp"
#include "features/gui/widget/FeatureFilter.hpp"
#include "imgui.h"
#include "nlohmann/json.hpp"
#include "shared/gui/table/Sheet.hpp" // SheetKey / sheet_order: 表头排序
#include "shared/gui/widget/Widget.hpp"

#include <span>
#include <string>
#include <vector>

namespace features::gui::detail {

using Json = nlohmann::ordered_json; // 保插入序: 键序 = 列序
using Cell = app::Preview::Cell;

// 一行的全部输入 (列各函数只读它; sel 仅表格绘制时非空)
struct Row {
  ColRef ref;
  const ColMeta &f;
  const std::string &deps;
  const Cell &cell;
  const char *cat2;
  Feature::Selection *sel;
};
struct Column {
  const char *name;                             // 表头
  const char *tip;                              // 表头悬停
  void (*draw)(const Row &);                    // 格
  float (*width)() = nullptr;                   // 定宽内容 (px); nullptr = 按内容贴合
  kit::SheetKey (*sort)(const Row &) = nullptr; // 排序键; nullptr = 不可排序
  const char *key = nullptr;                    // JSON 键 (nullptr = 不落)
  Json (*dump)(const Row &) = nullptr;          // JSON 值 (null = 该行不落键)
};

inline float text_width(const char *s) { return ImGui::CalcTextSize(s).x; }

extern const std::span<const Column> kColumns;
Row make_row(const Feature &feature, const app::Preview &preview, ColRef ref, Feature::Selection *selection);
std::span<const char *const> cat2_items();
void filter_bar(Feature::Selection &selection);
std::vector<int> base_order(std::vector<int> rows, const std::vector<ColMeta> &features, const std::vector<std::string> &deps);

} // namespace features::gui::detail
