#include "features/gui/tab/TabTransform.hpp"
#include "data/engine/asset/Asset.hpp"
#include "features/engine/schema/Feature.hpp"
#include "features/engine/schema/Integrity.hpp"
#include "features/gui/widget/Analysis.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/text/Format.hpp"
#include "shared/app/SharedData.hpp"

#include "imgui.h"
#include "implot.h"
#include "shared/gui/chart/Palette.hpp" // kRefLine
#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cfloat>
#include <cmath>
#include <cstdio>
#include <vector>

namespace features::gui {

// ============================================================================
// Helpers
// ============================================================================

namespace {

// 通过率 → 颜色: 红 (0) → 黄 (0.5) → 绿 (1); < 0 = 无数据 (灰)
ImU32 rate_color(float r) {
  if (r < 0.0f)
    return IM_COL32(70, 70, 70, 255);
  const float g = std::min(1.0f, 2.0f * r);
  const float rd = std::min(1.0f, 2.0f * (1.0f - r));
  return IM_COL32(static_cast<int>(200 * rd + 40), static_cast<int>(200 * g + 40), 60, 255);
}

ImVec4 asset_color(size_t idx, size_t total) {
  const float t = total > 1 ? static_cast<float>(idx) / static_cast<float>(total - 1) : 0.0f;
  return ImPlot::SampleColormap(t, ImPlotColormap_Spectral);
}

// 平稳化参数滑条 (Transform::kStationary 该行驱动)
bool render_knobs(app::Transform::Params &p) {
  bool changed = false;
  const app::Transform::StationaryDef &d = app::Transform::kStationary[static_cast<size_t>(p.stationary)];
  for (size_t i = 0; i < app::Transform::kKnobs && d.knobs[i].name; ++i) {
    const app::Transform::Knob &k = d.knobs[i];
    ImGui::SameLine();
    ImGui::SetNextItemWidth(kit::em(5.5f));
    changed |= ImGui::SliderFloat(base::strf("%s##st%zu", k.name, i).c_str(), &p.st[i], k.lo, k.hi, "%.2f");
  }
  return changed;
}

// ============================================================================
// Row 1: Recompute | Cancel | Status | 特征 | 完整性
// ============================================================================

void render_control(app::TransformService &service, state::SharedData &data, TabTransformState &ui) {
  const ColRef *feature = data.feature.selection.primary();
  const int action = render_stream_control(service.target, feature != nullptr, "天");
  if (action > 0)
    service.request_compute(data, ui.params, ui.focus);
  else if (action < 0)
    service.request_cancel();
  ImGui::SameLine(0, 20);
  if (feature)
    ImGui::Text("%s", col_label(data, *feature).c_str());
  else
    ImGui::TextDisabled("无特征");
}

// 链路账目 (输入 → 链末输出), 与 Common 的值账目 render_integrity 语义不同
void render_chain_integrity(const Integrity &in, const Integrity &out) {
  if (in.n_total == 0) {
    ImGui::TextDisabled("完整性: --");
    return;
  }
  assert(out.n_total == in.n_total);
  const float nan_pct = in.nan_pct();
  ImGui::Text("完整性: 输入有效 %.1f%%  输出有效 %.1f%%  ", in.valid_pct(), out.valid_pct());
  ImGui::SameLine(0, 0);
  ImGui::TextColored(nan_pct > 0.0f ? kit::theme::kWarn : kit::theme::kOk,
                     "NaN %.2f%%", nan_pct);
  if (ImGui::IsItemHovered())
    kit::tip("输出有效 < 输入有效 的差, 来源:\n"
             "• 差分预热\n"
             "• TOD 轮廓未成形\n"
             "• 常数槽");
}

} // namespace

// ============================================================================
// Row 2: 变换链参数 (顺序 == 计算顺序). 返回 true = 有改动
// ============================================================================

namespace {

template <class E, size_t N>
bool enum_combo(const char *id, E &v, const char *const (&names)[N], float width) {
  bool changed = false;
  ImGui::SetNextItemWidth(width);
  if (ImGui::BeginCombo(id, names[static_cast<size_t>(v)])) {
    for (size_t i = 0; i < N; ++i) {
      const E e = static_cast<E>(i);
      if (ImGui::Selectable(names[i], v == e) && v != e) {
        v = e;
        changed = true;
      }
    }
    ImGui::EndCombo();
  }
  return changed;
}

bool render_pipeline(app::Transform::Params &p, size_t level) {
  TRACE_N("UI:Pipeline");
  bool changed = false;
  const char *unit = level_unit(level);

  // 1. 季节 (L_1day 段内无日内轴, 不去季节)
  ImGui::Text("季节");
  ImGui::SameLine();
  ImGui::BeginDisabled(level == L_1day);
  changed |= enum_combo("##season", p.season, math::stationary::TodProfile::kModeNames, kit::em(7.0f));
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered())
    kit::tip("日内轮廓去季节\n"
             "• 每资产每分钟槽的 expanding 均值 / 标准差 (截至昨日, 因果)\n"
             "• 为什么先做\n"
             "    ◦ 日内 U 形是确定性周期, 不是单位根\n"
             "    ◦ 差分 / MA 不对症, 先减轮廓");

  // 2. 平稳化
  ImGui::SameLine(0, 16);
  ImGui::Text("平稳化");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(7.0f));
  if (ImGui::BeginCombo("##st", app::Transform::kStationary[static_cast<size_t>(p.stationary)].name)) {
    for (size_t i = 0; i < std::size(app::Transform::kStationary); ++i) {
      const auto m = static_cast<app::Transform::Stationary>(i);
      if (ImGui::Selectable(app::Transform::kStationary[i].name, p.stationary == m) && p.stationary != m) {
        p.stationary = m;
        p.reset_stationary();
        changed = true;
      }
    }
    ImGui::EndCombo();
  }
  if (ImGui::IsItemHovered())
    kit::tip("平稳化\n"
             "• 按天分段, 天首从零起 (隔夜跳空不进差分 / 滤波)\n"
             "• 差分预热段输出 NaN");
  changed |= render_knobs(p);

  // 3. 带通
  ImGui::SameLine(0, 16);
  changed |= ImGui::Checkbox("带通", &p.bandpass);
  if (ImGui::IsItemHovered())
    kit::tip("带通: IIR 因果前向滤波\n"
             "• 天首复位\n"
             "• 通带 = PSD 图上两根光标之间的周期 [%.1f, %.1f] %s",
             p.bp_lo_period, p.bp_hi_period, unit);
  if (p.bandpass) {
    ImGui::SameLine();
    changed |= enum_combo("##iir", p.iir_type, app::Transform::kIirTypeNames, kit::em(7.0f));
    ImGui::SameLine();
    ImGui::SetNextItemWidth(kit::em(4.5f));
    changed |= ImGui::SliderInt("阶##iir", &p.iir_order, 1, 8);
    ImGui::SameLine();
    ImGui::TextDisabled("[%.0f-%.0f %s]", p.bp_lo_period, p.bp_hi_period, unit);
  }

  // 4. TS 元素预变换 (生产同一套 ts::Tf)
  ImGui::SameLine(0, 16);
  ImGui::Text("TS");
  ImGui::SameLine();
  changed |= enum_combo("##tstf", p.ts_tf, ts::kTfNames, kit::em(4.5f));
  if (ImGui::IsItemHovered())
    kit::tip("TS: 元素预变换 Tf\n"
             "• 与字段表 TS(node, port, Tf) 同一份代码 (features/engine/method/Ts.hpp)\n"
             "• 逐值, 单调, 无状态");

  // 5. 截面 (生产同一套 cs::{Tf, Method})
  ImGui::SameLine(0, 16);
  ImGui::Text("截面");
  ImGui::SameLine();
  changed |= enum_combo("##cstf", p.cs_tf, cs::kTfNames, kit::em(4.5f));
  ImGui::SameLine();
  changed |= enum_combo("##csm", p.cs_method, cs::kMethodNames, kit::em(7.0f));
  if (ImGui::IsItemHovered())
    kit::tip("截面: 每 (天, 分钟) 一个截面\n"
             "• 流程: Tf 元素预变换 → Method\n"
             "• 与回测 / 实盘 features/engine/method/Cs.hpp 同一份代码\n"
             "• NeutralRank 需 mcap + ind_l1 上下文列 (行业 + log 市值中性化)");

  // 6. 构建天数预设: 只算区间头 N 天 (快速迭代), 不往后算
  ImGui::SameLine(0, 16);
  ImGui::Text("天数");
  ImGui::SameLine();
  {
    static constexpr size_t kDays[] = {1, 5, 30, 0};
    static constexpr const char *kDayNames[] = {"1", "5", "30", "全部"};
    size_t cur = 3;
    for (size_t i = 0; i < 4; ++i)
      if (p.max_days == kDays[i])
        cur = i;
    ImGui::SetNextItemWidth(kit::em(4.5f));
    if (ImGui::BeginCombo("##days", kDayNames[cur])) {
      for (size_t i = 0; i < 4; ++i)
        if (ImGui::Selectable(kDayNames[i], cur == i) && cur != i) {
          p.max_days = kDays[i];
          changed = true;
        }
      ImGui::EndCombo();
    }
    if (ImGui::IsItemHovered())
      kit::tip("构建天数\n"
               "• N: 重算只算区间头 N 天, 不往后算\n"
               "    ◦ 统计 / 分布 / 序列都只覆盖头 N 天\n"
               "• 全部 = 全区间");
  }

  return changed;
}

// ============================================================================
// Row 3: 统计子集焦点滑条 + ADF/KPSS 通过率热力条
// ============================================================================

void render_focus_and_heatmap(const app::Transform &tf, const data::asset::Asset &asset, TabTransformState &ui) {
  TRACE_N("UI:Heatmap");
  const size_t n = tf.snap.stat_lines.size(); // 全资产 (槽位 == 池轴下标, 与 lines 同轴: 资产身份查 lines)
  assert(tf.snap.lines.size() == n);
  if (n == 0) {
    ImGui::TextDisabled("资产: --");
    ImGui::Dummy(ImVec2(0, 34));
    return;
  }
  ui.focus = std::clamp(ui.focus, 0, static_cast<int>(n) - 1);

  // 滑条: 标签 = 全局资产下标.交易所.名字 (n_days 检验天数)
  {
    const auto &st = tf.snap.stat_lines[ui.focus];
    const uint32_t a = tf.snap.lines[ui.focus].asset; // 全局轴下标 (items 查询)
    char label[128];
    if (a < asset.items.size()) {
      const auto &it = asset.items[a];
      snprintf(label, sizeof(label), "%u.%s.%s (%u 天)", a, rule::kExchDefs[it.exch].name, it.asset_name.c_str(), st.n_days);
    } else {
      snprintf(label, sizeof(label), "%u (%u 天)", a, st.n_days);
    }
    ImGui::Text("资产 (%zu)", n);
    ImGui::SameLine();
    ImGui::SetNextItemWidth(-1);
    ImGui::SliderInt("##focus", &ui.focus, 0, static_cast<int>(n) - 1, label);
  }

  // 热力条: 两行 (ADF 通过率 / KPSS 通过率), 每列一个资产 (全市场时 1px 起)
  const float label_w = 44.0f, cell_h = 12.0f;
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const float cell_w = std::max(1.0f, (avail.x - label_w) / static_cast<float>(n));
  ImDrawList *draw = ImGui::GetWindowDrawList();
  const ImVec2 pos = ImGui::GetCursorScreenPos();
  const float x0 = pos.x + label_w;
  draw->AddText(ImVec2(pos.x, pos.y), ImGui::GetColorU32(kit::theme::kSub), "ADF");
  draw->AddText(ImVec2(pos.x, pos.y + cell_h + 2), ImGui::GetColorU32(kit::theme::kSub), "KPSS");
  for (size_t s = 0; s < n; ++s) {
    const auto &st = tf.snap.stat_lines[s];
    const float x = x0 + s * cell_w;
    draw->AddRectFilled(ImVec2(x, pos.y), ImVec2(x + cell_w - 1, pos.y + cell_h), rate_color(st.adf_rate()));
    draw->AddRectFilled(ImVec2(x, pos.y + cell_h + 2), ImVec2(x + cell_w - 1, pos.y + 2 * cell_h + 2), rate_color(st.kpss_rate()));
  }
  // 焦点列描边
  {
    const float x = x0 + ui.focus * cell_w;
    draw->AddRect(ImVec2(x - 1, pos.y - 1), ImVec2(x + cell_w, pos.y + 2 * cell_h + 3), IM_COL32(0, 255, 255, 255));
  }
  ImGui::Dummy(ImVec2(avail.x, 2 * cell_h + 4));

  // 悬停 / 点选
  ui.hovered_stat = -1;
  if (ImGui::IsItemHovered()) {
    const ImVec2 m = ImGui::GetMousePos();
    if (m.x >= x0) {
      const int s = static_cast<int>((m.x - x0) / cell_w);
      if (s >= 0 && s < static_cast<int>(n)) {
        ui.hovered_stat = s;
        const auto &st = tf.snap.stat_lines[s];
        const uint32_t a = tf.snap.lines[s].asset; // 全局轴下标 (items 查询)
        kit::Card card{.title = a < asset.items.size() ? std::to_string(a) + " " + rule::kExchDefs[asset.items[a].exch].name + "." + asset.items[a].asset_name : std::to_string(a)};
        if (st.n_days > 0) {
          char adf[48], kpss[48];
          std::snprintf(adf, sizeof(adf), "通过 %.0f%% · 均值统计量 %.2f", 100.0f * st.adf_rate(), st.adf_sum / st.n_days);
          std::snprintf(kpss, sizeof(kpss), "通过 %.0f%% · 均值统计量 %.3f", 100.0f * st.kpss_rate(), st.kpss_sum / st.n_days);
          card.row("检验天数", std::to_string(st.n_days)).row("ADF", adf).row("KPSS", kpss);
        } else {
          card.note("无有效天");
        }
        card.show();
        if (ImGui::IsMouseClicked(0))
          ui.focus = s;
      }
    }
  }
}

// ============================================================================
// 序列视图: 焦点资产全程 (逐批增长) 原始 (+TOD 轮廓) | 链末输出
// 快照只存焦点资产 (内存与 池轴大小无关); 换焦点 = 重跑构建 (与改参数同流程)
// 两图轴永远互锁 (SetupAxisLinks): 任一图缩放/平移另一图跟随;
// autofit 不能各图各 fit —— 手动求 原始/TOD/输出 数据并集写进链接值, 两图同视野
// ============================================================================

void render_series(const app::Transform &tf, const data::asset::Asset &asset, TabTransformState &ui, float height) {
  TRACE_N("UI:Series");
  const auto &sn = tf.series;
  const bool has = sn.n_segs > 0;
  const size_t n_pts = sn.n_segs * sn.R;
  static std::vector<float> tod_tile;

  // 有数据才 fit. pending 只在"并集范围真写进了链接值 且 至少一图真画了"那帧消费:
  // 焦点资产首批可能全 NaN (lo > hi, 无可 fit), 或子窗被裁剪 BeginPlot 失败 —— 都留到下帧
  bool fitted = false;
  if (ui.fit.want(TabTransformState::kFitSeries, has)) {
    float lo = FLT_MAX, hi = -FLT_MAX;
    auto scan = [&](const float *v, size_t n) {
      for (size_t i = 0; i < n; ++i)
        if (v[i] == v[i]) {
          lo = std::min(lo, v[i]);
          hi = std::max(hi, v[i]);
        }
    };
    scan(sn.raw.data(), n_pts);
    scan(sn.out.data(), n_pts);
    if (tf.spec.params.season != app::Transform::Season::None)
      scan(sn.tod_mean.data(), sn.R);
    if (lo <= hi) {
      const double margin = hi > lo ? 0.05 * (hi - lo) : 1.0;
      ui.series_y_min = lo - margin;
      ui.series_y_max = hi + margin;
      ui.series_x_min = 0.0;
      ui.series_x_max = static_cast<double>(n_pts);
      fitted = true;
    }
  }
  bool drawn = false;   // 本帧至少一图 BeginPlot 成功
  bool dbl_fit = false; // 双击任一图/轴: ImPlot 自带 fit 只看本图数据 → 改走两图并集 (下帧 autofit)
  auto poll_dbl = [&] { // BeginPlot 内调用
    if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) &&
        (ImPlot::IsPlotHovered() || ImPlot::IsAxisHovered(ImAxis_X1) || ImPlot::IsAxisHovered(ImAxis_Y1)))
      dbl_fit = true;
  };

  kit::begin_panel("RawPlot", kit::Tone::Mid, ImVec2(ImGui::GetContentRegionAvail().x * 0.5f, height));
  if (has) {
    const char *name = sn.asset < asset.items.size() ? asset.items[sn.asset].asset_name.c_str() : "?";
    ImGui::Text("原始 %u.%s  %s ~ %s (%zu 段 × %zu %s)", sn.asset, name, base::dense(sn.date_begin).c_str(),
                base::dense(sn.date_end).c_str(), sn.n_segs, sn.R, level_unit(sn.level));
  } else {
    ImGui::TextDisabled("原始");
  }
  if (ImPlot::BeginPlot("##Raw", ImVec2(-1, -1), ImPlotFlags_NoLegend)) {
    drawn = true;
    ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_NoLabel, ImPlotAxisFlags_NoLabel);
    ImPlot::SetupAxisLinks(ImAxis_X1, &ui.series_x_min, &ui.series_x_max);
    ImPlot::SetupAxisLinks(ImAxis_Y1, &ui.series_y_min, &ui.series_y_max);
    poll_dbl();
    if (has) {
      ImPlot::SetNextLineStyle(ImVec4(1.0f, 0.85f, 0.3f, 1.0f), 1.0f);
      ImPlot::PlotLine("##raw", sn.raw.data(), static_cast<int>(n_pts), 1.0, 0.0, ImPlotLineFlags_SkipNaN);
      if (tf.spec.params.season != app::Transform::Season::None) {
        // TOD 均值轮廓按天平铺叠在原始上 (截至末批的轮廓)
        tod_tile.resize(n_pts);
        const float *tm = sn.tod_mean.data();
        for (size_t d = 0; d < sn.n_segs; ++d)
          std::copy_n(tm, sn.R, tod_tile.data() + d * sn.R);
        ImPlot::SetNextLineStyle(ImVec4(0.3f, 0.9f, 1.0f, 0.9f), 1.5f);
        ImPlot::PlotLine("##tod", tod_tile.data(), static_cast<int>(n_pts), 1.0, 0.0, ImPlotLineFlags_SkipNaN);
      }
    }
    ImPlot::EndPlot();
  }
  kit::end_panel();

  ImGui::SameLine();
  kit::begin_panel("OutPlot", kit::Tone::Mid, ImVec2(0, height));
  ImGui::Text("链末输出");
  if (ImPlot::BeginPlot("##Out", ImVec2(-1, -1), ImPlotFlags_NoLegend)) {
    drawn = true;
    ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_NoLabel, ImPlotAxisFlags_NoLabel);
    ImPlot::SetupAxisLinks(ImAxis_X1, &ui.series_x_min, &ui.series_x_max);
    ImPlot::SetupAxisLinks(ImAxis_Y1, &ui.series_y_min, &ui.series_y_max);
    poll_dbl();
    if (has) {
      ImPlot::SetNextLineStyle(ImVec4(0.3f, 0.9f, 0.5f, 1.0f), 1.0f);
      ImPlot::PlotLine("##out", sn.out.data(), static_cast<int>(n_pts), 1.0, 0.0, ImPlotLineFlags_SkipNaN);
    }
    ImPlot::EndPlot();
  }
  kit::end_panel();

  if (fitted && drawn)
    ui.fit.done(TabTransformState::kFitSeries);
  if (dbl_fit) // 本帧 ImPlot 已按单图数据 fit 并推进链接值; 下帧用两图并集覆盖 (与 autofit 同一路径)
    ui.fit.arm(TabTransformState::kFitSeries);
}

// ============================================================================
// 输出分布 (全局 + 绘制子集 + 焦点) | 单日 PSD 均值 (周期轴 + 带通光标) | 单日 ACF/PACF 均值
// ============================================================================

void render_dist_and_psd(const app::Transform &tf, TabTransformState &ui, float height, bool &bp_changed) {
  TRACE_N("UI:DistributionPSD");
  const float col_w = ImGui::GetContentRegionAvail().x / 3.0f;
  const size_t A = tf.snap.lines.size();
  // 焦点槽位 == 池轴下标 (统计无子集, 与 lines 同轴)
  const uint32_t focus_asset = ui.focus >= 0 && ui.focus < static_cast<int>(A) ? static_cast<uint32_t>(ui.focus) : UINT32_MAX;

  // 有数据才 fit (PDF 画的是总体线 + 绘制子集线, 二者任一就绪即算有). pending 只在 BeginPlot
  // 成功那帧消费: SetNextAxesToFit 在 BeginPlot 失败 (子窗 SkipItems / 被裁剪) 时会被 ImPlot 静默丢弃
  bool pdf_has = tf.snap.global.n_pts > 0;
  if (ui.fit.armed[TabTransformState::kFitPdf] && !pdf_has)
    pdf_has = std::ranges::any_of(tf.snap.lines, [](const auto &ln) { return ln.draw && ln.n_pts > 0; });
  const bool fit_pdf = ui.fit.want(TabTransformState::kFitPdf, pdf_has);
  const bool fit_acf = ui.fit.want(TabTransformState::kFitAcf, tf.snap.acf_n > 0);

  // 左: 分布 (全局 + 绘制子集 + 焦点; 全部是 PdfSnap 成品, 零计算只画)
  kit::begin_panel("PDFPlot", kit::Tone::Mid, ImVec2(col_w, height));
  ImGui::Text("链末输出分布  n=%llu", static_cast<unsigned long long>(tf.snap.global.n));
  if (tf.snap.global.n_pts > 0) {
    ImGui::SameLine();
    ImGui::TextDisabled("mean %.3g  sd %.3g  skew %.2f  kurt %.2f", tf.snap.global.mean, tf.snap.global.sd(),
                        tf.snap.global.skew, tf.snap.global.kurt);
  }
  if (fit_pdf)
    ImPlot::SetNextAxesToFit();
  if (ImPlot::BeginPlot("##PDF", ImVec2(-1, -1), ImPlotFlags_NoLegend)) {
    if (fit_pdf)
      ui.fit.done(TabTransformState::kFitPdf);
    ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_NoLabel, ImPlotAxisFlags_NoLabel);
    for (size_t a = 0; a < A; ++a) {
      const auto &ln = tf.snap.lines[a];
      if (!ln.draw || ln.n_pts == 0 || a == focus_asset)
        continue;
      ImVec4 c = asset_color(a, A);
      c.w = 0.35f;
      ImPlot::SetNextLineStyle(c, 0.8f);
      ImPlot::PlotLine("##a", ln.x.data(), ln.y.data(), static_cast<int>(ln.n_pts));
    }
    if (tf.snap.global.n_pts > 0) {
      ImPlot::SetNextLineStyle(ImVec4(1, 1, 1, 1), 2.5f);
      ImPlot::PlotLine("##global", tf.snap.global.x.data(), tf.snap.global.y.data(), static_cast<int>(tf.snap.global.n_pts));
    }
    if (focus_asset < A && tf.snap.lines[focus_asset].n_pts > 0)
      plot_highlight_line(tf.snap.lines[focus_asset]);
    ImPlot::EndPlot();
  }
  kit::end_panel();

  ImGui::SameLine();

  // 中: PSD (x = 周期 网格行, log; y = log10 功率)
  const size_t level = tf.spec.plan.level;
  const char *unit = level_unit(level);
  const float max_period = app::Transform::Params::max_period(level);
  kit::begin_panel("PSDPlot", kit::Tone::Mid, ImVec2(col_w, height));
  ImGui::Text("单段 PSD 均值  (%llu 资产·段)", static_cast<unsigned long long>(tf.snap.psd_n));
  const size_t N = tf.snap.psd_N, NF = tf.snap.psd_mean.size();
  assert(NF == (N ? N / 2 + 1 : 0));
  static std::vector<float> px, py;
  px.resize(NF ? NF - 1 : 0);
  py.resize(px.size());
  for (size_t k = 1; k < NF; ++k) { // 跳 DC
    px[k - 1] = static_cast<float>(N) / static_cast<float>(k);
    const float v = tf.snap.psd_mean[k];
    py[k - 1] = v > 1e-20f ? std::log10(v) : -20.0f;
  }
  // PSD 只 autofit y: x 是光标所在轴, 带通光标拖动 → 重算 → epoch 变 → x refit 会和光标共振
  // (轴跳光标跟着跳), 所以 x 固定默认视野 [2, N] 只由用户缩放 (N 变 = 换层, 重设一次); y 与其他图同规则 (BeginPlot 成功才消费).
  // 拖动中 (任一控件 active, 与下方请求节流的 released 同判据) 也不 fit y: y 每批 refit → y 刻度
  // 文本宽度变 → PlotRect 左边界横移 → x 刻度/光标像素位置抖 (x 范围其实没变). 松手后再消费 pending.
  const bool fit_psd = ui.fit.want(TabTransformState::kFitPsd, tf.snap.psd_n > 0) && !ImGui::IsAnyItemActive();
  if (fit_psd)
    ImPlot::SetNextAxisToFit(ImAxis_Y1);
  // NoBoxSelect: 左键 (MapInputReverse 后 = box-select) 与带通光标 DragLineX 共用,
  // 释放时会把 X 范围 zoom 到拖动跨度 (与光标共振 → flicker). PSD 是诊断图, 缩放靠光标/滚轮即可.
  if (ImPlot::BeginPlot("##PSD", ImVec2(-1, -1), ImPlotFlags_NoLegend | ImPlotFlags_NoBoxSelect)) {
    if (fit_psd)
      ui.fit.done(TabTransformState::kFitPsd);
    char xlabel[32];
    std::snprintf(xlabel, sizeof(xlabel), "周期 (%s)", unit);
    ImPlot::SetupAxes(xlabel, "log10 P");
    ImPlot::SetupAxisScale(ImAxis_X1, ImPlotScale_Log10);
    static size_t s_axis_N = 0; // 上次设 x 视野时的 N
    if (N > 0 && N != s_axis_N) {
      ImPlot::SetupAxisLimits(ImAxis_X1, 2.0, static_cast<double>(N), ImGuiCond_Always);
      s_axis_N = N;
    }
    ImPlot::SetupAxisLimits(ImAxis_Y1, -10.0, 0.0, ImGuiCond_Once);

    // 通带阴影
    const ImPlotRect lim = ImPlot::GetPlotLimits();
    ImPlot::PushPlotClipRect();
    {
      ImVec2 p0 = ImPlot::PlotToPixels(ui.params.bp_lo_period, lim.Y.Max);
      ImVec2 p1 = ImPlot::PlotToPixels(ui.params.bp_hi_period, lim.Y.Min);
      ImPlot::GetPlotDrawList()->AddRectFilled(p0, p1, ui.params.bandpass ? IM_COL32(100, 200, 100, 60) : IM_COL32(150, 150, 150, 40));
    }
    ImPlot::PopPlotClipRect();

    if (tf.snap.psd_n > 0) {
      ImPlot::SetNextLineStyle(ImVec4(1.0f, 0.8f, 0.2f, 1.0f), 2.0f);
      ImPlot::PlotLine("##psd", px.data(), py.data(), static_cast<int>(px.size()));
    }

    // 带通光标 (周期): lo < hi. DragLineX 按住不动也返回 true (IsMouseDragging 粘滞), 值真变了才算改动
    double lo = ui.params.bp_lo_period, hi = ui.params.bp_hi_period;
    constexpr double kMinRatio = 1.2;
    bool moved = false;
    moved |= ImPlot::DragLineX(100, &lo, ImVec4(0.3f, 0.9f, 0.3f, 1.0f), 2.0f);
    if (ImGui::IsItemActive() || ImGui::IsItemHovered())
      ImPlot::Annotation(lo, lim.Y.Max, ImVec4(0.3f, 0.9f, 0.3f, 1.0f), ImVec2(5, -10), false, "%.1f %s", lo, unit);
    moved |= ImPlot::DragLineX(101, &hi, ImVec4(0.9f, 0.3f, 0.3f, 1.0f), 2.0f);
    if (ImGui::IsItemActive() || ImGui::IsItemHovered())
      ImPlot::Annotation(hi, lim.Y.Max, ImVec4(0.9f, 0.3f, 0.3f, 1.0f), ImVec2(5, -10), false, "%.1f %s", hi, unit);
    if (moved) {
      lo = std::clamp(lo, static_cast<double>(app::Transform::Params::kMinPeriod), static_cast<double>(max_period) / kMinRatio);
      hi = std::clamp(hi, lo * kMinRatio, static_cast<double>(max_period));
      const float new_lo = static_cast<float>(lo), new_hi = static_cast<float>(hi);
      if (new_lo != ui.params.bp_lo_period || new_hi != ui.params.bp_hi_period) {
        ui.params.bp_lo_period = new_lo;
        ui.params.bp_hi_period = new_hi;
        bp_changed = ui.params.bandpass; // 带通关着时光标只是预览, 不触发重算
      }
    }
    ImPlot::EndPlot();
  }
  kit::end_panel();

  ImGui::SameLine();

  // 右: ACF / PACF (上下两图, 跳 lag 0; 参考带 = 单段 Bartlett ±1.96/√R)
  kit::begin_panel("ACFPlot", kit::Tone::Mid, ImVec2(0, height));
  {
    constexpr int kNl = static_cast<int>(app::kTfMaxLag);
    const size_t R = store::seg_rows(level);
    const float cb = 1.96f / std::sqrt(static_cast<float>(R));
    const float cb_neg = -cb;
    ImGui::Text("单段 ACF / PACF 均值  (%llu 资产·段)  参考带 ±%.3f", static_cast<unsigned long long>(tf.snap.acf_n), cb);
    char lag_label[32];
    std::snprintf(lag_label, sizeof(lag_label), "lag (%s)", unit);
    static std::array<float, app::kTfMaxLag> lags = [] {
      std::array<float, app::kTfMaxLag> l{};
      for (size_t i = 0; i < app::kTfMaxLag; ++i)
        l[i] = static_cast<float>(i + 1);
      return l;
    }();
    const float sub_h = (ImGui::GetContentRegionAvail().y - ImGui::GetStyle().ItemSpacing.y) * 0.5f;
    int acf_drawn = 0; // 上下两图都画上了才消费 pending
    auto plot = [&](const char *id, const char *ylabel, const std::array<float, app::kTfMaxLag + 1> &v, ImVec4 color) {
      if (fit_acf)
        ImPlot::SetNextAxisToFit(ImAxis_Y1);
      if (ImPlot::BeginPlot(id, ImVec2(-1, sub_h), ImPlotFlags_NoLegend)) {
        ++acf_drawn;
        ImPlot::SetupAxes(lag_label, ylabel);
        ImPlot::SetupAxisLimits(ImAxis_X1, 0.0, static_cast<double>(kNl) + 1.0, ImGuiCond_Once);
        ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
        ImPlot::PlotInfLines("##cbp", &cb, 1, ImPlotInfLinesFlags_Horizontal);
        ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
        ImPlot::PlotInfLines("##cbn", &cb_neg, 1, ImPlotInfLinesFlags_Horizontal);
        if (tf.snap.acf_n > 0) {
          ImPlot::SetNextFillStyle(color);
          ImPlot::PlotBars("##v", lags.data(), v.data() + 1, kNl, 0.6);
        }
        ImPlot::EndPlot();
      }
    };
    plot("##ACF", "ACF", tf.snap.acf_mean, ImVec4(0.3f, 0.7f, 1.0f, 0.9f));
    plot("##PACF", "PACF", tf.snap.pacf_mean, ImVec4(1.0f, 0.6f, 0.3f, 0.9f));
    if (fit_acf && acf_drawn == 2)
      ui.fit.done(TabTransformState::kFitAcf);
  }
  kit::end_panel();
}

} // namespace

// ============================================================================
// Main
// ============================================================================

void render_tab_transform(app::TransformService &service, state::SharedData &data, TabTransformState &ui) {
  TRACE_N("UI:render_tab_transform");
  const app::Transform &tf = service.target;

  // 控件 (不持锁)
  render_control(service, data, ui);
  const ColRef *feature = data.feature.selection.primary();
  bool changed = render_pipeline(ui.params, feature ? feature->level : L_1min);

  // 数据 / 焦点变了 → 各图 autofit. focus 快照必须在渲染前比 (滑条/热力条点选在下面的渲染里改 ui.focus):
  // 若帧末才记, 改动帧就被覆盖, 焦点变化永远检测不到 → 不 autofit 也不触发重算
  const bool focus_changed = ui.focus != ui.last_focus;
  ui.fit.watch(tf, focus_changed);
  ui.last_focus = ui.focus;

  const float avail_h = ImGui::GetContentRegionAvail().y - 3 * ImGui::GetTextLineHeightWithSpacing() - 40.0f;
  const float plot_h = std::max(100.0f, avail_h * 0.5f);

  bool bp_changed = false;
  {
    std::lock_guard<std::mutex> lock(tf.mutex);
    render_chain_integrity(tf.snap.in, tf.snap.out);
    render_focus_and_heatmap(tf, data.asset, ui);
    render_series(tf, data.asset, ui, plot_h);
    render_dist_and_psd(tf, ui, plot_h, bp_changed);
  }

  // 参数/焦点改动: 记 dirty, 拖动中按时间 gate 节流发请求, 松手必发 —— 边拖边算
  // (序列快照只存焦点资产全程, 换焦点必须重跑构建, 与改参数同流程)
  ui.dirty |= changed || bp_changed || focus_changed;
  if (ui.dirty) {
    const float now = static_cast<float>(ImGui::GetTime());
    constexpr float kDragGate = 0.15f; // 拖动中至少隔 150ms 才发新请求 (取消在跑, 从头重来)
    const bool released = !ImGui::IsAnyItemActive();
    const bool due = ui.last_req_time < 0.0f || (now - ui.last_req_time) >= kDragGate;
    if (released || due) {
      ui.dirty = false;
      ui.last_req_time = now;
      service.request_compute(data, ui.params, ui.focus);
    }
  }
}

} // namespace features::gui
