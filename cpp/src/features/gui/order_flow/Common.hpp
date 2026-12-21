// Features → OrderFlow 页 (TabOrderFlow) 的内部件 (TabOrderFlow / order_flow/*.cpp 共用): 布局常量 / 价格轴 / 叠加特征 / 事件色 + 各件入口
//   TabOrderFlow = 取件 / 期望态 / 布局; Sec = 图1 秒图 + 深度; Min = 图2 分钟 K + 事件道; Controls = 筛选 / 滑条 / 状态栏 / 热力图与事件控件
#pragma once

#include "base/thread/Service.hpp" // latest
#include "data/fund/Derive.hpp"
#include "features/app/analysis/OrderFlowService.hpp"
#include "features/gui/TabOrderFlow.hpp"
#include "features/gui/TabTable.hpp"  // effective_cat2 (legend 标注)
#include "features/store/Lib.hpp"     // lib_name (legend 库名)
#include "kit/chart/DayAxis.hpp"      // DayAxis (日轴) / ymd_text; 经 Chart.hpp: plot_candles / pin_axis
#include "kit/chart/TodAxis.hpp"      // kTodSec (秒图横轴) / kTodMin (K 线读数)
#include "kit/widget/AssetFilter.hpp" // 筛选控件 (与 ASSET 共用)
#include "state/SharedData.hpp"

#include "imgui.h"
#include "implot.h"
#include "implot_internal.h"
#include "kit/widget/Kit.hpp"
#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <iterator>
#include <limits>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace features::gui::detail {

// 布局 / 绘制
constexpr float kDepthPanelWidth = 160.0f;       // 图1右 深度图宽 (像素)
constexpr float kTopViewRatio = 0.55f;           // 上半 (图1) 高度占比
constexpr float kDepthBarMaxAmount = 1000000.0f; // 深度横条满宽 (100万元)
constexpr double kToWan = 1e-4;                  // 元 → 万元

// ============================================================================
// Formatters
// ============================================================================

// 图1/图2 Y (价格): 刻度区按样板定尺 — 刻度文字宽度决定左侧留白, 换资产时价位数量级一变,
// plot 区域边界跟着挪 → X 像素映射看起来在抖
inline void setup_price_axis() {
  ImPlot::SetupAxisFormat(ImAxis_Y1, "%.2f");
  kit::pin_axis(ImAxis_Y1, {"0000.00"});
}

// 图1右 Y (价格) → 相对锚点 mid/参考价的百分比 (user_data = 基准价 double*)
inline int depth_percent_formatter(double value, char *buff, int size, void *user_data) {
  const double base = *static_cast<const double *>(user_data);
  return std::snprintf(buff, size, "%+.1f%%", (value / base - 1.0) * 100.0);
}

// 选中特征列 (跨库跨层): 多选集合 (ColRef 序) 中不细于图网格 min_level 的列, 截断 MAX_FEATURES.
// 各列读自己的库, 资产不在该库轴 / 该库缺这天 = 无点
inline std::vector<ColRef> collect_features(const Feature::Selection &sel, size_t min_level) {
  std::vector<ColRef> v;
  for (const ColRef &c : sel.picked) {
    if (v.size() >= app::orderflow::kMaxFeatures)
      break;
    if (c.level >= min_level)
      v.push_back(c);
  }
  return v;
}

// 一条 overlay 线的有效 Cat2 + 预览抽样全局值域 (与 FEATURE 表同口径; 无预览 = "?", val_min > val_max)
struct FeatureCat {
  const char *cat2 = "?";
  float val_min = 1.0f, val_max = 0.0f;
};
// cols → [i] FeatureCat (短锁读 preview cells)
inline void collect_feature_cats(const Feature &feature, const app::Preview &pv, const std::vector<ColRef> &cols, std::vector<FeatureCat> &out) {
  std::lock_guard<std::mutex> preview_lock(pv.mutex);
  out.resize(cols.size());
  for (size_t i = 0; i < cols.size(); ++i) {
    const app::Preview::Cell &cell = pv.cell(cols[i]);
    out[i] = FeatureCat{effective_cat2(feature.meta(cols[i]), cell), cell.integrity.val_min, cell.integrity.val_max};
  }
}

// ============================================================================
// Feature Overlay (两图同一套; 仅特征信号, 两图自身的轴行为不受影响)
//   price     → Y1: 与主图价格共轴 (NoFit, 不参与主图自动缩放)
//   rank/flag → Y2: 固定 = 值域两头各留 10% 余量 (贴边线不压轴框); rank 值域 [0,1] → [-0.1, 1.1],
//                flag 值域 = 该特征预览抽样的全局 min/max (换资产/换日不跳; 无预览退回该线自身范围),
//                整数跨度至少按 1 算; 多线同场取并集
//   ratio/ret → Y3: 强制 0 轴居中, limit = max(|min|,|max|) → [-limit, +limit] (0 有语义: 差分/收益)
//   ratio_pos/ratio_neg/raw/? → Y3: 同类共轴, 范围 = 各线 min/max 并集 (自动缩放)
//   Y3 上 center 与 scale 混场 → 取并集后整体对称于 0 (center 主导)
//   Y2 与 Y3 同时在场 → 右轴语义冲突, 两轴隐去刻度 (线照常画)
// 在画线 = cats (与 ov 线 i 对齐; 未就绪传空), 线 i 可画点数 = ov.count(i) (0 = 不在场)
// ============================================================================

enum FeatureAxisKind { kFeatAxisPrice = 0, // Y1
                       kFeatAxisRank,      // Y2
                       kFeatAxisFlag,      // Y2
                       kFeatAxisScale,     // Y3
                       kFeatAxisCenter };  // Y3

inline FeatureAxisKind feature_axis_of(const FeatureCat &cat) {
  const char *c = cat.cat2;
  if (std::strcmp(c, "price") == 0)
    return kFeatAxisPrice;
  if (std::strcmp(c, "rank") == 0)
    return kFeatAxisRank;
  if (std::strcmp(c, "flag") == 0)
    return kFeatAxisFlag;
  if (std::strcmp(c, "ratio") == 0 || std::strcmp(c, "ret") == 0)
    return kFeatAxisCenter;
  return kFeatAxisScale; // ratio_pos / ratio_neg / raw / ?
}

// Setup 阶段 (任何绘制之前): 按在场类别开右轴, Y3 居中则画 0 轴
inline void setup_overlay_axes(const app::OrderFlow::Overlay &ov, const std::vector<FeatureCat> &cats) {
  constexpr float kMax = (std::numeric_limits<float>::max)(), kLow = std::numeric_limits<float>::lowest();
  bool has_fixed = false, has_scale = false, has_center = false;
  float fixed_lo = kMax, fixed_hi = kLow, scale_lo = kMax, scale_hi = kLow;
  for (size_t i = 0; i < cats.size(); ++i) {
    if (ov.count(i) == 0)
      continue;
    const FeatureAxisKind kind = feature_axis_of(cats[i]);
    float lo = ov.y_lo(i), hi = ov.y_hi(i);
    if (kind == kFeatAxisRank) {
      lo = 0.0f;
      hi = 1.0f;
    } else if (kind == kFeatAxisFlag && cats[i].val_min <= cats[i].val_max) { // 有预览: 全局值域
      lo = cats[i].val_min;
      hi = cats[i].val_max;
    }
    if (kind == kFeatAxisRank || kind == kFeatAxisFlag) {
      has_fixed = true;
      fixed_lo = std::min(fixed_lo, lo);
      fixed_hi = std::max(fixed_hi, hi);
    } else if (kind != kFeatAxisPrice) {
      has_scale = true;
      has_center |= kind == kFeatAxisCenter;
      scale_lo = std::min(scale_lo, lo);
      scale_hi = std::max(scale_hi, hi);
    }
  }
  const ImPlotAxisFlags flags = ImPlotAxisFlags_AuxDefault | ImPlotAxisFlags_Opposite | (has_fixed && has_scale ? ImPlotAxisFlags_NoDecorations : 0);
  if (has_fixed) {
    ImPlot::SetupAxis(ImAxis_Y2, nullptr, flags);
    const float margin = 0.1f * std::max(fixed_hi - fixed_lo, 1.0f); // 跨度下限 1 (flag 整数, 恒值线跨度 0 也给一格)
    ImPlot::SetupAxisLimits(ImAxis_Y2, fixed_lo - margin, fixed_hi + margin, ImPlotCond_Always);
  }
  if (has_scale) {
    ImPlot::SetupAxis(ImAxis_Y3, nullptr, flags);
    const float limit = std::max(std::fabs(scale_lo), std::fabs(scale_hi)); // 居中: 并集绝对值上确界, 两头对称
    ImPlot::SetupAxisLimits(ImAxis_Y3, has_center ? -limit : scale_lo, has_center ? limit : scale_hi, ImPlotCond_Always);
  }
  if (has_center) { // 0 轴横线 (灰, 1px)
    const double zero = 0.0;
    ImPlot::SetAxes(ImAxis_X1, ImAxis_Y3);
    ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
    ImPlot::PlotInfLines("##feat_zero", &zero, 1, ImPlotInfLinesFlags_Horizontal);
    ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
  }
}

// 画线: legend = "中文名 (cat2) 库 层" (同列不同库靠库名区分); 线色 = 列在选中集里的序位 (不用 ImPlot 的 item 序 / 线下标:
// 两图各截各的网格, 同一列才能两图同色), 尾挂列 (未选中, 即 vwap) = 紫; price 类共用主图 Y1, NoFit 保证主图自动 / 双击缩放口径不被特征撑大
inline void plot_overlay(const Feature &feature, const app::OrderFlow::Overlay &ov, const std::vector<FeatureCat> &cats) {
  const auto &picked = feature.selection.picked;
  for (size_t i = 0; i < cats.size(); ++i) {
    const size_t n = ov.count(i);
    if (n == 0)
      continue;
    const ColRef &c = ov.refs[i];
    const FeatureAxisKind kind = feature_axis_of(cats[i]);
    const auto it = picked.find(c);
    char label[128];
    std::snprintf(label, sizeof(label), "%s (%s) %s %s", feature.meta(c).name_cn, cats[i].cat2, store::lib_name(c.lib).c_str(), level_name(c.level));
    ImPlot::SetAxes(ImAxis_X1, kind == kFeatAxisPrice ? ImAxis_Y1 : kind <= kFeatAxisFlag ? ImAxis_Y2
                                                                                          : ImAxis_Y3);
    ImPlot::SetNextLineStyle(it == picked.end() ? ImVec4(0.9f, 0.5f, 1.0f, 0.9f) : ImPlot::GetColormapColor(static_cast<int>(std::distance(picked.begin(), it))));
    ImPlot::PlotStairs(label, ov.line[i].x.data(), ov.line[i].y.data(), static_cast<int>(n), kind == kFeatAxisPrice ? ImPlotItemFlags_NoFit : 0);
    ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
  }
}

// 事件种类色 (图2 事件道 / 控件的组勾选同色)
inline const ImU32 kEventColor[] = {
    IM_COL32(90, 220, 120, 255),              // List
    IM_COL32(200, 90, 90, 255),               // Delist
    IM_COL32(170, 170, 170, 255),             // Suspend
    IM_COL32(255, 140, 0, 255),               // Risk
    IM_COL32(120, 180, 255, 255),             // Rename
    IM_COL32(0, 200, 200, 255),               // Industry
    IM_COL32(255, 215, 0, 255),               // ExDiv
    IM_COL32(220, 180, 120, 255),             // Allot
    IM_COL32(180, 130, 255, 255),             // Capital
    ImGui::ColorConvertFloat4ToU32(kit::kUp), // LimitUp (与 K 线同色: 涨红)
    ImGui::ColorConvertFloat4ToU32(kit::kDn), // LimitDn (跌绿)
    IM_COL32(255, 90, 200, 255),              // Dragon
    IM_COL32(230, 230, 230, 255),             // Report
    IM_COL32(100, 200, 255, 255),             // Forecast
    IM_COL32(180, 255, 100, 255),             // Express
    IM_COL32(255, 170, 140, 255),             // Holder
};
static_assert(std::size(kEventColor) == data::asset::kEventKinds, "kEventColor 与 ASSET_EVENT_KINDS 逐行对齐");

// ---- 各件入口 (实现: order_flow/Sec.cpp · Min.cpp · Controls.cpp) ----
void render_depth_panel(app::OrderFlow::UI::SecView &v, const app::OrderFlow::Sec &sc, size_t row);
void render_sec_plot(state::SharedData &data, const app::Preview &pv, app::OrderFlow::UI::SecView &v, const app::OrderFlow::Sec *sec);
void render_min_plot(state::SharedData &data, const app::Preview &pv, app::OrderFlow::UI::MinView &v, const app::OrderFlow::Min &mn, float height);
void render_asset_filter_bar(state::SharedData &data, app::OrderFlow::UI::PickView &v, const app::OrderFlow::Pick *pick);
void render_asset_slider(state::SharedData &data, app::OrderFlow::UI &ui, const app::OrderFlow::Pick *pick);
void render_status_bar(const app::OrderFlow &of, const app::OrderFlow::Sec *sec);
void render_heatmap_controls(app::OrderFlow::UI::SecView &v);
void render_event_controls(app::OrderFlow::UI::MinView &v);

} // namespace features::gui::detail
