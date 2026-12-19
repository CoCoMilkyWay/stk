#include "features/gui/TabDistribution.hpp"
#include "base/Date.hpp"
#include "data/asset/Asset.hpp"
#include "features/gui/Common.hpp"
#include "state/SharedData.hpp"

#include "imgui.h"
#include "implot.h"
#include "kit/Kit.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <map>

namespace features::gui {

// ============================================================================
// 工具
// ============================================================================

// 点到线段的距离 (归一化坐标)
static double point_to_segment_dist_sq(double px, double py, double x1, double y1,
                                       double x2, double y2) {
  double dx = x2 - x1;
  double dy = y2 - y1;
  double len_sq = dx * dx + dy * dy;
  if (len_sq < 1e-10)
    return (px - x1) * (px - x1) + (py - y1) * (py - y1);

  double t = ((px - x1) * dx + (py - y1) * dy) / len_sq;
  t = std::max(0.0, std::min(1.0, t));
  double closest_x = x1 + t * dx;
  double closest_y = y1 + t * dy;
  return (px - closest_x) * (px - closest_x) + (py - closest_y) * (py - closest_y);
}

// Hover 命中阈值 (绘图区归一化坐标的距离平方)
constexpr double kHoverDistSq = 0.001;

// 折线到鼠资产最近段距离平方 (归一化坐标).
// PDF 的 x 网格等距 → x 方向超出命中半径的段不可能入选, 只扫鼠标 x 窗口内的段
// (资产截面 5000 条线 × 127 段, 逐段全扫每帧 ~64 万次, 裁剪后 ~2 段/线)
static double nearest_seg_dist_sq(const float *x, const float *y, size_t n,
                                  const ImPlotPoint &mouse, const ImPlotRect &limits) {
  if (n < 2)
    return 1e9;
  const double x_range = limits.X.Max - limits.X.Min;
  const double y_range = limits.Y.Max - limits.Y.Min;
  const double nmx = (mouse.x - limits.X.Min) / x_range;
  const double nmy = (mouse.y - limits.Y.Min) / y_range;

  size_t j0 = 0, j1 = n - 1; // 扫段 [j0, j1)
  const double dx = (x[n - 1] - x[0]) / static_cast<double>(n - 1);
  if (dx > 0) {
    const double wx = std::sqrt(kHoverDistSq) * x_range; // 命中半径换回 value 域
    const double lo = (mouse.x - wx - x[0]) / dx;
    const double hi = (mouse.x + wx - x[0]) / dx;
    if (hi < 0.0 || lo > static_cast<double>(n - 1))
      return 1e9;
    j0 = lo <= 0.0 ? 0 : static_cast<size_t>(lo);
    j1 = hi >= static_cast<double>(n - 1) ? n - 1 : static_cast<size_t>(hi) + 1;
  }

  double best = 1e9;
  for (size_t j = j0; j < j1; ++j) {
    const double nx1 = (x[j] - limits.X.Min) / x_range;
    const double ny1 = (y[j] - limits.Y.Min) / y_range;
    const double nx2 = (x[j + 1] - limits.X.Min) / x_range;
    const double ny2 = (y[j + 1] - limits.Y.Min) / y_range;
    best = std::min(best, point_to_segment_dist_sq(nmx, nmy, nx1, ny1, nx2, ny2));
  }
  return best;
}

// ============================================================================
// 行业色: 一个行业一个颜色 (资产表静态, 缓存一次; 基本面未就绪时下帧重试)
// ============================================================================

static void ensure_industry_cache(TabDistributionState &ui, const data::asset::Asset &asset, const data::asset::Info &asset_info) {
  if (ui.industry_idx.size() == asset.items.size() && !ui.industry_names.empty())
    return;
  ui.industry_idx.assign(asset.items.size(), -1);
  ui.industry_names.clear();
  std::map<std::string, int> name_to_idx;
  for (size_t a = 0; a < asset.items.size(); ++a) {
    const data::asset::StockInfo *si = asset_info.find(asset.items[a].asset_id);
    if (!si || si->ind_name.empty())
      continue;
    auto [it, inserted] = name_to_idx.try_emplace(si->ind_name, static_cast<int>(ui.industry_names.size()));
    if (inserted)
      ui.industry_names.push_back(si->ind_name);
    ui.industry_idx[a] = it->second;
  }
}

static ImVec4 industry_color(const TabDistributionState &ui, size_t asset_idx) {
  const int idx = asset_idx < ui.industry_idx.size() ? ui.industry_idx[asset_idx] : -1;
  if (idx < 0)
    return ImVec4(0.5f, 0.5f, 0.5f, 1.0f); // 未知行业: 灰
  const int n = static_cast<int>(ui.industry_names.size());
  const float t = n > 1 ? static_cast<float>(idx) / static_cast<float>(n - 1) : 0.5f;
  return ImPlot::SampleColormap(t, ImPlotColormap_Jet);
}

// ============================================================================
// 维度 (四图对仗): 槽数 / 槽 sketch / 槽标签 —— 焦点滑条、PDF 面板、详情面板共用
//   0 月度漂移  1 周内偏移  2 日内偏移 (snap.agg[维])  3 资产截面 (snap.lines)
// ============================================================================

enum Dim : int { kDimMonth = app::Distribution::kMonth,
                 kDimWeekday = app::Distribution::kWeekday,
                 kDimTod = app::Distribution::kTod,
                 kDimAssets = app::Distribution::kAggDims };

static const char *kDimTitles[TabDistributionState::kDims] = {"PDF密度(月度漂移)", "PDF密度(周内偏移)",
                                                              "PDF密度(日内偏移)", "资产截面(分布密度 + 分位数偏移)"};
static const char *kWeekdayNames[7] = {"周一", "周二", "周三", "周四", "周五", "周六", "周日"};

// 月 YYYYMM → "YYYY/MM"
static std::string format_month(base::Ym m) { return base::slash(base::first_day(m)).substr(0, 7); }

// 槽数 (滑条范围): 聚合维取槽表, 资产取池轴 (dist.lines); 都在 run 起手定, 首次构建前为空 → 滑条不显示
static int dim_count(const app::Distribution::Snap &dist, int dim) {
  return static_cast<int>(dim == kDimAssets ? dist.lines.size() : dist.agg[dim].size());
}

// 资产维焦点槽 = lines 下标 (池轴下标); 越界 (构建前 / 池轴变小) 返回 -1.
// 全局资产 (items 查询) 用 lines[槽].asset.
static int focus_asset_of(const app::Distribution::Snap &dist, int focus) {
  return focus >= 0 && static_cast<size_t>(focus) < dist.lines.size() ? focus : -1;
}

// 聚合维度 (0-2) 的槽快照; 数据未就绪 (槽表还没建) 返回 nullptr. 资产维度走 lines 快照
static const math::distribution::AggPdf *dim_slot(const app::Distribution::Snap &dist, int dim, int i) {
  assert(dim != kDimAssets);
  return i < static_cast<int>(dist.agg[dim].size()) ? &dist.agg[dim][i] : nullptr;
}

// 槽名 (不含样本数): "2024/01" / "周一" / "09:15" / "000001 平安银行" (资产维 i = 池轴下标)
static std::string dim_name(const app::Distribution::Snap &dist, const data::asset::Asset &asset, int dim, int i) {
  switch (dim) {
  case kDimMonth:
    return format_month(dist.month_keys[i]);
  case kDimWeekday:
    return kWeekdayNames[i];
  case kDimTod:
    return base::hm(L_1min_to_clock(app::kTodBinStart[i]) / 60);
  case kDimAssets: {
    const int s = focus_asset_of(dist, i);
    assert(s >= 0 && static_cast<size_t>(dist.lines[s].asset) < asset.items.size());
    const auto &item = asset.items[dist.lines[s].asset];
    return item.asset_code + " " + item.asset_name;
  }
  }
  return "";
}

// 槽样本数 (0 = 尚无数据; 资产维 i = 池轴下标)
static uint64_t dim_samples(const app::Distribution::Snap &dist, int dim, int i) {
  if (dim == kDimAssets) {
    const int s = focus_asset_of(dist, i);
    return s >= 0 ? dist.lines[s].n : 0;
  }
  const math::distribution::AggPdf *p = dim_slot(dist, dim, i);
  return p ? p->n : 0;
}

// 滑条标签: "槽名 (n)" / "槽名"
static std::string dim_label(const app::Distribution::Snap &dist, const data::asset::Asset &asset, int dim, int i) {
  std::string label = dim_name(dist, asset, dim, i);
  const uint64_t n = dim_samples(dist, dim, i);
  if (n > 0)
    label += " (" + std::to_string(n) + ")";
  return label;
}

// ============================================================================
// 控制面板
// 第 1 行: 计算 | 取消 | 状态 (n/m)
// 第 2 行: 通用焦点滑条: 作用于 selected_dimension, 各维度焦点独立记忆
// ============================================================================

static void render_window_control(app::DistributionService &service, state::SharedData &data, TabDistributionState &ui) {
  const app::Distribution &dist = service.target;

  // 第 1 行: 计算 | 取消 | 状态 (天是唯一流式维度: 每批扫全部资产, 全资产逐批收敛) | 特征
  const ColRef *feat = data.feature.selection.primary();
  const int action = render_stream_control(dist, feat != nullptr, "天");
  if (action > 0)
    service.request_compute(data);
  else if (action < 0)
    service.request_cancel();
  if (feat) {
    ImGui::SameLine();
    ImGui::TextDisabled("%s", col_label(data, *feat).c_str());
  }

  // 第 2 行: 焦点滑条
  const int dim = ui.selected_dimension;
  const int n = dim_count(dist.snap, dim);
  if (n > 0) {
    int &focus = ui.focus[dim];
    focus = std::clamp(focus, 0, n - 1);
    const std::string label = dim_label(dist.snap, data.asset, dim, focus);
    ImGui::SetNextItemWidth(-1);
    ImGui::SliderInt("##Focus", &focus, 0, n - 1, label.c_str());
    ui.focus_active = ImGui::IsItemActive(); // 按住拖动中 → 该维度的图高亮焦点
  } else {
    ui.focus_active = false;
  }
}

// ============================================================================
// 统一高亮 (四图 + 图4 hover 共用): 目标线 白描边 + cyan 置顶; 高亮模式下其余线压到 kDimAlpha
// ============================================================================

constexpr float kDimAlpha = 0.1f;

// 该维度是否处于"滑条拖动高亮"模式
static bool focus_highlighting(const TabDistributionState &ui, int dim) {
  return ui.focus_active && ui.selected_dimension == dim;
}

// ============================================================================
// 资产着色 (资产截面图 顶部散点 + PDF 折线)
// 模式: 0=行业(Jet), 1=市值, 2=PE, 3=PB, 4=PS, 5=PCF, 6=股息率(Viridis)
// 连续值按 5/95 分位 winsorize 后线性映射到 colormap, 离群值饱和
// ============================================================================

// 取连续值字段; 缺失 → NaN
static float asset_color_value(const data::asset::StockInfo &si, int mode) {
  switch (mode) {
  case 1:
    return si.mcap;
  case 2:
    return si.pe_ttm;
  case 3:
    return si.pb_mrq;
  case 4:
    return si.ps_ttm;
  case 5:
    return si.pcf_ttm;
  case 6:
    return si.dy1y;
  default:
    return std::nanf("");
  }
}

// 构建连续值缓存 (资产表静态, 每模式一次): [A] + 5/95 分位范围
static void ensure_color_cache(TabDistributionState &ui, const data::asset::Asset &asset, const data::asset::Info &asset_info) {
  if (ui.color_cache_mode == ui.color_mode && !ui.color_values.empty())
    return;
  ui.color_cache_mode = ui.color_mode;
  ui.color_values.assign(asset.items.size(), std::nanf(""));
  std::vector<float> valid;
  valid.reserve(asset.items.size());
  for (size_t a = 0; a < asset.items.size(); ++a) {
    const data::asset::StockInfo *si = asset_info.find(asset.items[a].asset_id);
    float v = si ? asset_color_value(*si, ui.color_mode) : std::nanf("");
    ui.color_values[a] = v;
    if (!std::isnan(v))
      valid.push_back(v);
  }
  if (valid.size() >= 2) {
    std::sort(valid.begin(), valid.end());
    size_t n = valid.size();
    ui.color_lo = valid[static_cast<size_t>(0.05f * n)];
    ui.color_hi = valid[static_cast<size_t>(0.95f * n)];
    if (ui.color_hi <= ui.color_lo)
      ui.color_hi = ui.color_lo + 1e-6f;
  } else {
    ui.color_lo = 0.0f;
    ui.color_hi = 1.0f;
  }
}

// 统一取色: 行业 → Jet; 连续值 → Viridis (5/95 winsorize)
static ImVec4 asset_color(const TabDistributionState &ui, size_t asset_idx) {
  if (ui.color_mode == 0)
    return industry_color(ui, asset_idx);
  if (asset_idx >= ui.color_values.size())
    return ImVec4(0.5f, 0.5f, 0.5f, 1.0f);
  float v = ui.color_values[asset_idx];
  if (std::isnan(v))
    return ImVec4(0.5f, 0.5f, 0.5f, 1.0f);
  float t = (ui.color_hi > ui.color_lo)
                ? std::clamp((v - ui.color_lo) / (ui.color_hi - ui.color_lo), 0.0f, 1.0f)
                : 0.5f;
  return ImPlot::SampleColormap(t, ImPlotColormap_Viridis);
}

// ============================================================================
// 着色模式选择 (左栏, 悬停详情上方)
// ============================================================================

static const char *kColorModeNames[] = {"行业", "市值", "PE", "PB",
                                        "PS", "PCF", "股息率"};

static void render_color_mode_selector(TabDistributionState &ui, const data::asset::Asset &asset,
                                       const data::asset::Info &asset_info) {
  ImGui::PushFont(ImGui::GetIO().Fonts->Fonts[0]);
  ImGui::TextUnformatted("[染色]");
  ImGui::PopFont();
  ImGui::SameLine();
  ImGui::SetNextItemWidth(-1);
  ImGui::Combo("##ColorMode", &ui.color_mode, kColorModeNames,
               IM_ARRAYSIZE(kColorModeNames));
  ensure_color_cache(ui, asset, asset_info);
  // 连续模式显示当前 winsorize 范围
  if (ui.color_mode != 0 && ui.color_hi > ui.color_lo) {
    ImGui::TextDisabled("范围 [%.3g, %.3g]", ui.color_lo, ui.color_hi);
  }
}

// ============================================================================
// PDF 面板: 多视图 + 悬停提示
// ============================================================================

// 选中维度的边框高亮 (四图共用)
static void draw_selected_border() {
  ImDrawList *draw = ImGui::GetWindowDrawList();
  draw->AddRect(ImGui::GetItemRectMin(), ImGui::GetItemRectMax(), IM_COL32(0, 255, 255, 255), 0.0f, 0, 3.0f);
}

// 聚合维度 (月/周/日内) PDF 面板: 每槽一条线, 离焦点越近越亮 (Hot colormap), 焦点线加粗置顶.
// 消费 AggPdf 发布快照 (worker 批末导出成品), 零计算只画. 点击图 → 选中该维度 (滑条切过去).
static void render_pdf_by_dim(const app::Distribution::Snap &dist, TabDistributionState &ui, const data::asset::Asset &asset, int dim,
                              int &clicked_dimension) {
  char child_id[16];
  snprintf(child_id, sizeof(child_id), "PDFDim%d", dim);
  ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(2, 2));
  ImGui::BeginChild(child_id, ImVec2(0, 0), false);
  ImGui::PopStyleVar();
  ImGui::TextUnformatted(kDimTitles[dim]);
  ImGui::Separator();

  const int n_items = dim_count(dist, dim);
  if (n_items == 0 || dim_slot(dist, dim, 0) == nullptr) {
    ImGui::TextDisabled("无数据");
    ImGui::EndChild();
    return;
  }

  // 流式: 槽随批次增长, 样本够了 (n_pts > 0) 就画
  auto line_of = [&](int i) -> const math::distribution::AggPdf * {
    const math::distribution::AggPdf *p = dim_slot(dist, dim, i);
    return p && p->n_pts > 0 ? p : nullptr;
  };
  int max_dist = 0;
  bool any_line = false;
  const int focus = ui.focus[dim];
  for (int i = 0; i < n_items; ++i)
    if (line_of(i)) {
      any_line = true;
      max_dist = std::max(max_dist, std::abs(i - focus));
    }

  int hovered_idx = -1;
  double min_dist_sq = 1e9;
  bool plot_clicked = false;

  const bool fit = ui.fit.want(dim, any_line);
  if (fit)
    ImPlot::SetNextAxesToFit();

  char plot_id[16];
  snprintf(plot_id, sizeof(plot_id), "##PDF%d", dim);
  if (ImPlot::BeginPlot(plot_id, ImVec2(-1, -1))) {
    if (fit)
      ui.fit.done(dim);
    ImPlot::SetupAxes(nullptr, nullptr,
                      ImPlotAxisFlags_NoLabel | ImPlotAxisFlags_NoTickLabels,
                      ImPlotAxisFlags_NoLabel | ImPlotAxisFlags_NoTickLabels);

    // 亮度 = 与焦点的距离 (越近越亮); 滑条拖动中: 其余压暗, 焦点线置顶高亮 (松手即恢复)
    const bool dimmed = focus_highlighting(ui, dim);
    ImPlot::PushStyleVar(ImPlotStyleVar_LineWeight, 2.0f);
    for (int i = 0; i < n_items; ++i) {
      const math::distribution::AggPdf *p = line_of(i);
      if (!p || (dimmed && i == focus))
        continue;
      const float t = max_dist > 0 ? 1.0f - static_cast<float>(std::abs(i - focus)) / static_cast<float>(max_dist) : 0.5f;
      ImVec4 color = ImPlot::SampleColormap(t, ImPlotColormap_Hot);
      if (dimmed)
        color.w = kDimAlpha;
      ImPlot::SetNextLineStyle(color, 1.0f);
      ImPlot::PlotLine("##pdf", p->x.data(), p->y.data(), static_cast<int>(p->n_pts));
    }
    ImPlot::PopStyleVar();

    if (dimmed && focus < n_items)
      if (const math::distribution::AggPdf *p = line_of(focus))
        plot_highlight_line(*p);

    // Hover (x 窗口裁剪, 只扫鼠标附近的段)
    if (ImPlot::IsPlotHovered()) {
      const ImPlotPoint mouse = ImPlot::GetPlotMousePos();
      const ImPlotRect limits = ImPlot::GetPlotLimits();
      for (int i = 0; i < n_items; ++i) {
        const math::distribution::AggPdf *p = line_of(i);
        if (!p)
          continue;
        const double d_sq = nearest_seg_dist_sq(p->x.data(), p->y.data(), p->n_pts, mouse, limits);
        if (d_sq < min_dist_sq) {
          min_dist_sq = d_sq;
          hovered_idx = i;
        }
      }
      plot_clicked = ImGui::IsMouseClicked(0);
    }

    ImPlot::EndPlot();
  }

  // Tooltip (无视觉高亮, 不与焦点线打架)
  if (hovered_idx >= 0 && min_dist_sq < kHoverDistSq) {
    const math::distribution::AggPdf &p = *dim_slot(dist, dim, hovered_idx);
    char b[4][32];
    std::snprintf(b[0], sizeof(b[0]), "%llu", static_cast<unsigned long long>(p.n));
    std::snprintf(b[1], sizeof(b[1]), "%.4f", p.mean);
    std::snprintf(b[2], sizeof(b[2]), "%.4f", p.sd());
    std::snprintf(b[3], sizeof(b[3]), "%.4f / %.4f", p.skew, p.kurt);
    kit::Card{.title = dim_name(dist, asset, dim, hovered_idx)}.row("n", b[0]).row("mean", b[1]).row("std", b[2]).row("skew / kurt", b[3]).show();
  }

  if (plot_clicked)
    clicked_dimension = dim;
  if (ui.selected_dimension == dim)
    draw_selected_border();

  ImGui::EndChild();
}

// ============================================================================
// 资产 PDF 图
// ============================================================================

// 资产截面: 高亮模式 = hover 到线/点, 或滑条按住中 (焦点 = ui.focus[kDimAssets]); 高亮线置顶,
// 其余线全资产压暗作背景; 松手/移开即恢复常态. 输出 hovered_line_out (无 hover → -1,
// 详情面板回落到焦点资产)
static void render_assets_pdf(const app::Distribution::Snap &dist, const data::asset::Asset &asset, const data::asset::Info &asset_info,
                              TabDistributionState &ui, int &clicked_dimension, int &hovered_line_out) {
  // 标题 + 提示
  ImGui::TextUnformatted(kDimTitles[kDimAssets]);
  ImGui::SameLine();
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered()) {
    ImGui::BeginTooltip();
    ImGui::PushTextWrapPos(350.0f);
    ImGui::TextUnformatted(
        "资产截面: 分布密度 + 分位数偏移\n"
        "• 分位数一致性尤为重要\n"
        "    ◦ 不同资产的分位数取值 (ICDF) 应尽量靠近\n"
        "    ◦ 以保证因子组合阶段分位数的截面一致性\n"
        "• 符号: F_i = CDF; Q_i = 逆 CDF; X_i = Feature i\n"
        "• 偏移散点 (强调全局差异)\n"
        "    ◦ 均值校准 (最优中心化) 的 Wasserstein-L2 偏移距离 (积分)\n"
        "    ◦ 相对上一批末的全局分位, 在发布侧算好, 随构建逐批收敛");
    ImGui::TextColored(kit::theme::kAcc,
                       "        W2(F_i, F_μ) = || (Q_i - E[X_i]) - (Q_μ - E[X_μ]) ||_2 = || ΔW2_i ||_2");
    ImGui::TextUnformatted(
        "• 颜色 = 左栏 [染色] 选项 (行业 / 市值 / 估值 / 股息率)\n"
        "• 覆盖\n"
        "    ◦ W2 散点 / hover: 全资产\n"
        "    ◦ PDF 细线: 只画固定随机子集 (纯顶点预算, 即全市场无偏抽样)\n"
        "• 高亮\n"
        "    ◦ 按住顶部滑条 / hover 时高亮该资产, 其余压暗\n"
        "    ◦ 松手即恢复");
    ImGui::PopTextWrapPos();
    ImGui::EndTooltip();
  }
  ImGui::Separator();

  // 发布快照: worker 批末算好整条线 (PDF/矩/W2), UI 零计算零重建只画
  ensure_industry_cache(ui, asset, asset_info);
  ensure_color_cache(ui, asset, asset_info);

  auto &line_indices = ui.line_indices;
  line_indices.clear();
  line_indices.reserve(dist.lines.size());
  for (size_t i = 0; i < dist.lines.size(); ++i) {
    if (dist.lines[i].n_pts > 0)
      line_indices.push_back(i);
  }
  const size_t n_valid = line_indices.size();

  if (n_valid == 0) {
    ImGui::TextDisabled("无数据 (需资产样本 ≥ %zu)", app::analysis::kMinAssetSamples);
    return;
  }

  // W2 偏移散点: 发布侧算好原始值, 每帧只做 max 归一化. 不 gate: 有值的就画, 无值 (<0,
  // 首批参考未就绪) 的跳过, 随批次增量出现
  auto &x_norm = ui.w2_norm;
  x_norm.resize(n_valid);
  float w2_max = 0.0f;
  for (size_t i = 0; i < n_valid; ++i) {
    x_norm[i] = dist.lines[line_indices[i]].w2;
    w2_max = std::max(w2_max, x_norm[i]);
  }
  const float inv = w2_max > 1e-9f ? 1.0f / w2_max : 1.0f;
  for (float &v : x_norm)
    if (v >= 0.0f)
      v *= inv;

  // 到这里 n_valid > 0 (无线的 No data 路径已提前 return, pending 留到下批)
  const bool fit = ui.fit.want(kDimAssets, true);
  if (fit)
    ImPlot::SetNextAxesToFit();

  int hovered_idx = -1; // line_indices 的下标
  double min_dist_sq = 1e9;
  bool plot_clicked = false;

  // 焦点资产: 只在滑条按住时高亮 (松手即恢复常态, 与 hover 同待遇); 无高亮时视为无焦点
  const bool focus_hl = focus_highlighting(ui, kDimAssets);
  const int focus_asset = focus_hl ? focus_asset_of(dist, ui.focus[kDimAssets]) : -1; // 滑条槽 = lines 下标
  const bool focus_drawable = focus_asset >= 0 && static_cast<size_t>(focus_asset) < dist.lines.size() &&
                              dist.lines[focus_asset].n_pts > 0;

  if (ImPlot::BeginPlot("##AssetsPDF", ImVec2(-1, -1))) {
    if (fit)
      ui.fit.done(kDimAssets);
    // x 轴显示刻度 (特征取值), y 轴隐藏 (密度无具体值意义)
    ImPlot::SetupAxes(nullptr, nullptr,
                      ImPlotAxisFlags_NoLabel,
                      ImPlotAxisFlags_NoLabel | ImPlotAxisFlags_NoTickLabels);

    ImPlotRect limits = ImPlot::GetPlotLimits();

    // ========================================================================
    // 1. 悬停探测 (PDF 线与 W2 点)
    // ========================================================================
    if (ImPlot::IsPlotHovered()) {
      ImPlotPoint mouse = ImPlot::GetPlotMousePos();

      // 鼠标像素坐标 (点探测用)
      ImVec2 mouse_pixels = ImGui::GetMousePos();

      // 图区像素边界 (与缩放无关)
      ImVec2 plot_pos = ImPlot::GetPlotPos();
      ImVec2 plot_size = ImPlot::GetPlotSize();
      float dot_y_screen = plot_pos.y + 15.0f; // 固定: 图顶下 15px

      // 先查 W2 点 (顶带优先), 按像素
      if (std::abs(mouse_pixels.y - dot_y_screen) < 20.0f) {
        float best_dist_px = 15.0f; // 15 像素内
        for (size_t i = 0; i < n_valid; ++i) {
          if (x_norm[i] < 0.0f)
            continue;
          float dot_x_screen = plot_pos.x + x_norm[i] * plot_size.x;

          float dx_px = std::abs(mouse_pixels.x - dot_x_screen);
          if (dx_px < best_dist_px) {
            best_dist_px = dx_px;
            hovered_idx = static_cast<int>(i);
            min_dist_sq = 0.0;
          }
        }
      }

      // 再查 PDF 线 (不在点上时; x 窗口裁剪, 只扫鼠标附近的段; 只有画出来的线可 hover)
      if (hovered_idx < 0) {
        for (size_t i = 0; i < n_valid; ++i) {
          const auto &ln = dist.lines[line_indices[i]];
          if (!ln.draw && static_cast<int>(line_indices[i]) != focus_asset)
            continue;
          double d_sq = nearest_seg_dist_sq(ln.x.data(), ln.y.data(), ln.n_pts, mouse, limits);
          if (d_sq < min_dist_sq) {
            min_dist_sq = d_sq;
            hovered_idx = static_cast<int>(i);
          }
        }
      }
    }

    // ========================================================================
    // 2. 画 PDF 线
    // 底层: 常态只画绘制子集 (0.75); 高亮模式 (hover 或滑条拖动) 全资产压到 kDimAlpha 作背景
    // 置顶: 焦点资产线 (常亮), 再 hover 线 (临时) —— 统一高亮画法, hover 盖在焦点上
    // ========================================================================
    if (hovered_idx >= 0 && min_dist_sq >= kHoverDistSq)
      hovered_idx = -1; // 最近线也够不着: 不算 hover
    const int hovered_line = hovered_idx >= 0 ? static_cast<int>(line_indices[hovered_idx]) : -1;
    const bool dimmed = hovered_line >= 0 || focus_hl;
    ImPlot::PushStyleVar(ImPlotStyleVar_LineWeight, 1.5f);
    for (size_t i = 0; i < n_valid; ++i) {
      const int line = static_cast<int>(line_indices[i]);
      if (line == hovered_line || line == focus_asset)
        continue; // 置顶层单独画
      const auto &ln = dist.lines[line];
      if (!ln.draw && !dimmed)
        continue;
      ImVec4 color = asset_color(ui, ln.asset);
      color.w = dimmed ? kDimAlpha : 0.75f;
      ImPlot::SetNextLineStyle(color, 1.0f);
      ImPlot::PlotLine("##pdf", ln.x.data(), ln.y.data(), static_cast<int>(ln.n_pts));
    }
    ImPlot::PopStyleVar();
    if (focus_drawable && focus_asset != hovered_line)
      plot_highlight_line(dist.lines[focus_asset]);
    if (hovered_line >= 0)
      plot_highlight_line(dist.lines[hovered_line]);

    // ========================================================================
    // 3. 画 W2 偏移散点 (叠在上层, 与缩放无关)
    // 发布侧算好的 W2, 随全局分位逐批收敛; 颜色 = 左栏 [染色] 选项
    // ========================================================================
    {
      ImDrawList *draw = ImPlot::GetPlotDrawList();

      // 图区像素边界 (与缩放无关)
      ImVec2 plot_pos = ImPlot::GetPlotPos();
      ImVec2 plot_size = ImPlot::GetPlotSize();
      float y_screen = plot_pos.y + 15.0f; // 固定: 图顶下 15px

      // 画资产点 (无 W2 的跳过; 焦点 / hover 点放大置顶, 与折线同一高亮色)
      int top_a = -1, top_b = -1; // 置顶的 line_indices 下标: 焦点, hover
      for (size_t i = 0; i < n_valid; ++i) {
        if (x_norm[i] < 0.0f)
          continue;
        const int line = static_cast<int>(line_indices[i]);
        if (line == focus_asset)
          top_a = static_cast<int>(i);
        if (static_cast<int>(i) == hovered_idx)
          top_b = static_cast<int>(i);
        if (line == focus_asset || static_cast<int>(i) == hovered_idx)
          continue;
        ImVec2 center(plot_pos.x + x_norm[i] * plot_size.x, y_screen);
        ImU32 color = ImGui::ColorConvertFloat4ToU32(asset_color(ui, dist.lines[line].asset));
        draw->AddCircleFilled(center, 2.5f, color);
      }
      for (int top : {top_a, top_b}) {
        if (top < 0)
          continue;
        ImVec2 center(plot_pos.x + x_norm[top] * plot_size.x, y_screen);
        draw->AddCircleFilled(center, 5.0f, IM_COL32(255, 255, 255, 255));
        draw->AddCircleFilled(center, 4.0f, IM_COL32(0, 255, 255, 255));
      }
    }

    // 点击
    if (ImPlot::IsPlotHovered() && ImGui::IsMouseClicked(0)) {
      plot_clicked = true;
    }

    ImPlot::EndPlot();
  }

  // Output: convert draw index to dist.lines index (hovered_idx 已按阈值过滤)
  hovered_line_out = hovered_idx >= 0 ? static_cast<int>(line_indices[hovered_idx]) : -1;

  if (plot_clicked)
    clicked_dimension = kDimAssets;
  if (ui.selected_dimension == kDimAssets)
    draw_selected_border();
}

// ============================================================================
// Asset Info Panel (left column): hover 优先, 否则焦点资产 (滑条)
// ============================================================================

static void render_asset_info(const app::Distribution::Snap &dist, const data::asset::Asset &asset,
                              const data::asset::Info &asset_info, int hovered_line, int focus_asset) {
  // 占满父区余高
  float remaining_height = ImGui::GetContentRegionAvail().y;
  kit::begin_panel("AssetInfoPanel", kit::Tone::Mid, ImVec2(kit::em(22.0f), remaining_height));

  ImGui::PushFont(ImGui::GetIO().Fonts->Fonts[0]);
  ImGui::TextUnformatted(hovered_line >= 0 ? "[资产详情: hover]" : "[资产详情: 焦点]");
  ImGui::PopFont();
  ImGui::Separator();

  // 重算后 lines 被整体换新, hover 残留下标可能指向未发布的线 → 一并挡掉
  auto showable = [&](int line) {
    return line >= 0 && static_cast<size_t>(line) < dist.lines.size() &&
           dist.lines[line].n_pts > 0 &&
           static_cast<size_t>(dist.lines[line].asset) < asset.items.size();
  };
  const int line = showable(hovered_line) ? hovered_line : (showable(focus_asset) ? focus_asset : -1);
  if (line < 0) {
    ImGui::TextDisabled("(悬停 PDF 线 / 散点, 或用顶部滑条选资产)");
    kit::end_panel();
    return;
  }

  const auto &ln = dist.lines[line];
  const auto &asset_item = asset.items[ln.asset];

  // asset::Info 的实时信息
  const data::asset::StockInfo *stock_info = asset_info.find(asset_item.asset_id);

  // 资产名与代码
  if (stock_info && !stock_info->name.empty()) {
    ImGui::Text("%s (%s)", stock_info->name.c_str(), asset_item.code_ex().c_str());
  } else {
    ImGui::TextUnformatted(asset_item.code_ex().c_str());
  }

  // 日期区间 + 市值同一行
  const float market_cap = stock_info && std::isfinite(stock_info->mcap) ? stock_info->mcap : 0.0f;
  if (stock_info && stock_info->ipo_date) {
    std::string end_str = stock_info->out_date ? base::slash(stock_info->out_date) : "至今";
    ImGui::Text("%s-%s  %.1f亿", base::slash(stock_info->ipo_date).c_str(), end_str.c_str(), market_cap);
  } else {
    ImGui::Text("市值: %.1f亿", market_cap);
  }

  ImGui::Separator();

  // 两栏紧凑排布: 估值 | 统计
  auto fmt_val = [](float v) -> std::string {
    if (!std::isfinite(v))
      return "--";
    char buf[12];
    std::snprintf(buf, sizeof(buf), "%+.1f", v);
    return buf;
  };

  if (ImGui::BeginTable("StatsTable", 2,
                        ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Resizable |
                            ImGuiTableFlags_NoSavedSettings)) {
    ImGui::TableSetupColumn("Col1", ImGuiTableColumnFlags_WidthFixed, kit::em(10.0f));
    ImGui::TableSetupColumn("Col2", ImGuiTableColumnFlags_WidthFixed, kit::em(10.0f));

    // 第 1 行: n | PE
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::Text("样本数 = %llu", static_cast<unsigned long long>(ln.n));
    ImGui::TableSetColumnIndex(1);
    ImGui::Text("PE = %s", stock_info ? fmt_val(stock_info->pe_ttm).c_str() : "--");

    // 第 2 行: 均值 | PB
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::Text("均值 = %.4f", ln.mean);
    ImGui::TableSetColumnIndex(1);
    ImGui::Text("PB = %s", stock_info ? fmt_val(stock_info->pb_mrq).c_str() : "--");

    // 第 3 行: 方差 | PS
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::Text("方差 = %.4f", ln.var);
    ImGui::TableSetColumnIndex(1);
    ImGui::Text("PS = %s", stock_info ? fmt_val(stock_info->ps_ttm).c_str() : "--");

    // 第 4 行: 偏度 | PCF
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::Text("偏度 = %.3f", ln.skew);
    ImGui::TableSetColumnIndex(1);
    ImGui::Text("PCF = %s", stock_info ? fmt_val(stock_info->pcf_ttm).c_str() : "--");

    // 第 5 行: 峰度 | 行业
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::Text("峰度 = %.3f", ln.kurt);
    ImGui::TableSetColumnIndex(1);
    ImGui::Text("行业 = %s",
                stock_info && !stock_info->ind_name.empty() ? stock_info->ind_name.c_str() : "--");

    ImGui::EndTable();
  }

  ImGui::EndChild();
}

// ============================================================================
// 页入口
// ============================================================================

void render_tab_distribution(app::DistributionService &service, state::SharedData &data, TabDistributionState &ui) {
  const app::Distribution &dist = service.target;
  const app::Distribution::Snap &snap = dist.snap;
  ui.fit.watch(dist);

  // 渲染帧内持锁: worker 块末/批末短锁发布, UI 读快照与聚合槽与其互斥
  std::lock_guard<std::mutex> dist_lock(dist.mutex);

  // 完整性 (高度自适应)
  float integrity_height = ImGui::GetTextLineHeightWithSpacing() + ImGui::GetStyle().WindowPadding.y * 1.5;
  kit::begin_panel("IntegrityBar", kit::Tone::Mid, ImVec2(0, integrity_height));
  render_integrity(snap.integrity);
  kit::end_panel();

  // 控制面板 (高度自适应: 2 行 + 边距)
  float ctrl_height = ImGui::GetFrameHeightWithSpacing() * 2 + ImGui::GetStyle().WindowPadding.y * 1.5;
  kit::begin_panel("WindowCtrl", kit::Tone::Mid, ImVec2(0, ctrl_height));
  render_window_control(service, data, ui);
  kit::end_panel();

  // 主体: 左 (着色模式 + 资产信息) | 右 (PDF)
  float content_height = ImGui::GetContentRegionAvail().y;
  ImGui::Columns(2, "MainCols", true);
  ImGui::SetColumnWidth(0, 350);

  // 左栏: 着色模式 + 资产信息 (悬停优先, 否则焦点资产; 剩余空间)
  ImGui::BeginChild("LeftSection", ImVec2(0, content_height), false);
  render_color_mode_selector(ui, data.asset, data.asset_info);
  render_asset_info(snap, data.asset, data.asset_info, ui.hovered_line, focus_asset_of(snap, ui.focus[kDimAssets]));
  ImGui::EndChild();

  ImGui::NextColumn();

  // 右栏: PDF 面板
  ImGui::BeginChild("RightSection", ImVec2(0, content_height), false);

  // 上: 三个 PDF 面板一行 (紧排)
  float pdf_height = content_height * 0.5f;
  ImGui::BeginChild("PDFRow", ImVec2(0, pdf_height), false);

  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(0, 0));
  ImGui::Columns(3, "PDFCols", false);

  // 点中的维 (−1 = 无)
  int clicked_dimension = -1;

  // 三个聚合维度: 月度漂移 | 周内偏移 | 日内偏移 (同一渲染, 各自焦点)
  for (int dim = kDimMonth; dim <= kDimTod; ++dim) {
    if (dim != kDimMonth)
      ImGui::NextColumn();
    render_pdf_by_dim(snap, ui, data.asset, dim, clicked_dimension);
  }

  ImGui::Columns(1);
  ImGui::PopStyleVar();
  ImGui::EndChild();

  // 下: 资产 PDF (出 ui.hovered_line)
  kit::begin_panel("AssetsPDFSection", kit::Tone::Mid, ImVec2(0, 0));
  render_assets_pdf(snap, data.asset, data.asset_info, ui, clicked_dimension, ui.hovered_line);
  kit::end_panel();

  // 点图 → 选中该维度 (顶部滑条切到它的焦点)
  if (clicked_dimension >= 0) {
    ui.selected_dimension = clicked_dimension;
  }

  ImGui::EndChild();

  ImGui::Columns(1);
}

} // namespace features::gui
