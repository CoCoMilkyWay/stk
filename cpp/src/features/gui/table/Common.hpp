#pragma once

#include "features/gui/TabTable.hpp"
#include "features/schema/Feature.hpp"
#include "imgui.h"
#include "lib/kit/table/Sheet.hpp" // SheetKey / sheet_order: 表头排序
#include "lib/kit/widget/Widget.hpp"
#include "nlohmann/json.hpp"

#include <span>
#include <string>
#include <vector>

namespace features::gui::detail {

using Json = nlohmann::ordered_json; // 保插入序: 键序 = 列序
using Cell = app::Preview::Cell;

// Cat2: 人工赋值 / 按预览账目探测 (features/schema/Integrity.hpp cat2_of; 人工赋值绿字显示); 无预览 (非预览档 / 未就绪 / 无有效样本) → "?"
inline constexpr const char *kCat2Unknown = "?";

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
void filter_rows(const Feature &feature, const app::Preview &preview, std::vector<int> &out);
std::vector<int> base_order(std::vector<int> rows, const std::vector<ColMeta> &features, const std::vector<std::string> &deps);

} // namespace features::gui::detail
