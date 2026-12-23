#pragma once

#include "features/app/analysis/Preview.hpp"

#include <vector>

namespace features {
struct Feature;
struct ColMeta;
} // namespace features

namespace features::gui {

// Cat2: 人工赋值 / 按预览账目探测 (features/engine/schema/Integrity.hpp cat2_of; 人工赋值绿字显示); 无预览 (非预览档 / 未就绪 / 无有效样本) → "?"
inline constexpr const char *kCat2Unknown = "?";

// (需持 preview 锁) 一列的有效 Cat2: 字段表人工 token 覆盖, 否则按预览值域探测 (无预览 = "?"); 指向静态串或字段表串 (稳定).
// Table 页显示 / 过滤 / 排序与 OrderFlow legend 标注 / 轴归类同一口径
const char *effective_cat2(const ColMeta &f, const app::Preview::Cell &cell);

// 当前层过滤后的行集 (metadata 下标, 升序; 与表格 "Showing n / m" 同一口径, 不含排序).
// 内部短锁读 preview cells (Cat2 过滤要有效值). Correlation 热图取同一行集
void filtered_feature_indices(const Feature &feature, const app::Preview &pv, std::vector<int> &out);

// 调用方持 preview 锁, 过滤、排序与展示共用同一帧数据。
void filtered_feature_indices_locked(const Feature &feature, const app::Preview &pv, std::vector<int> &out);

} // namespace features::gui
