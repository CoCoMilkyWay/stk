// Tab Cost — 见头文件
#include "gui/task_alpha/ui/TabCost.hpp"
#include "gui/Tasks.hpp"          // TextPhase
#include "gui/util/Sparkline.hpp" // kSparkWidth / 两侧色
#include "gui/util/Tip.hpp"       // tip

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <memory>

namespace GUI::Alpha {

namespace {

constexpr int kDims = 1 + cost::kInputs; // 行 0 = 吃单金额, 行 1 + i = 输入 i
constexpr int kPts = 64;                 // 曲线点数
constexpr int kHeat = 48;                // 热力图每边格数

// 一维: 显示名 / 单位 / 对数轴 / 显示倍率 + 取值范围 (曲线 = 样本 1%–99%, 成本变化 = 5%–95%; 金额 = 网格首末)
struct Dim {
  const char *label, *unit;
  bool log;
  double scale, lo, hi, p5, p95;
};
Dim dim_of(const cost::Model &m, int d) {
  if (d == 0) {
    const double a = cost::kWan[0] * 1e4, b = cost::kWan[cost::kAmts - 1] * 1e4;
    return {"吃单金额", "万", true, 1e-4, a, b, a, b};
  }
  const cost::InputDef &x = cost::kInputDefs[d - 1];
  const double(&q)[cost::kNQ] = m.q[d - 1];
  return {x.label, x.unit, x.log && q[0] > 0, x.scale, q[0], q[cost::kNQ - 1], q[1], q[cost::kNQ - 2]};
}
double grid_at(const Dim &g, int t, int n) {
  const double u = static_cast<double>(t) / (n - 1);
  return g.log ? g.lo * std::pow(g.hi / g.lo, u) : g.lo + (g.hi - g.lo) * u;
}
// 值 v 在 [lo, hi] 上的位置 (0..1, 对数轴按对数)
float frac(const Dim &g, double v) { return static_cast<float>(g.log ? std::log(v / g.lo) / std::log(g.hi / g.lo) : (v - g.lo) / (g.hi - g.lo)); }
// 大图的轴坐标: 对数维取 log10(显示值) (热力图格在轴上等宽), 线性维即显示值
double axis_of(const Dim &g, double v) { return g.log ? std::log10(v * g.scale) : v * g.scale; }
int pow10_fmt(double v, char *buf, int size, void *) { return std::snprintf(buf, static_cast<size_t>(size), "%.3g", std::pow(10.0, v)); }

// 基点上把维 d 置成 v → 两侧成本 (bp)
std::array<double, kSides> cost_bp(const cost::Model &m, const CostUIState &ui, int d, double v) {
  cost::Inputs in = ui.base;
  double amt = ui.amount;
  (d == 0 ? amt : in[d - 1]) = v;
  const cost::Cost c = m.predict(in);
  return {cost::cost_at(c, kBuy, amt) * 1e4, cost::cost_at(c, kSell, amt) * 1e4};
}
// 基点上把维 da / db 置成 va / vb → 一侧成本 (bp)
double cost_bp2(const cost::Model &m, const CostUIState &ui, int da, double va, int db, double vb, Side s) {
  cost::Inputs in = ui.base;
  double amt = ui.amount;
  (da == 0 ? amt : in[da - 1]) = va;
  (db == 0 ? amt : in[db - 1]) = vb;
  return cost::cost_at(m.predict(in), s, amt) * 1e4;
}

void reset_base(const cost::Model &m, CostUIState &ui) {
  for (int i = 0; i < cost::kInputs; ++i)
    ui.base[i] = m.q[i][cost::kQMid];
  ui.amount = 30e4;
  ui.of = &m;
}

ImU32 side_col(int s, float alpha = 1.f) {
  ImVec4 c = s == kBuy ? kSparkPosColor : kSparkNegColor;
  c.w = alpha;
  return ImGui::GetColorU32(c);
}

// 曲线格: 两侧成本随维 d (各行自己的 y 域), 背景 = 样本分布, 竖线 = 基点
void curve_cell(const cost::Model &m, const CostUIState &ui, int d, ImVec2 size) {
  const Dim g = dim_of(m, d);
  float y[kSides][kPts];
  float lo = 1e30f, hi = -1e30f;
  for (int t = 0; t < kPts; ++t) {
    const std::array<double, kSides> c = cost_bp(m, ui, d, grid_at(g, t, kPts));
    for (int s = 0; s < kSides; ++s) {
      y[s][t] = static_cast<float>(c[s]);
      lo = std::min(lo, y[s][t]), hi = std::max(hi, y[s][t]);
    }
  }
  if (hi - lo < 1e-3f)
    hi = lo + 1e-3f;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const auto X = [&](float u) { return p0.x + u * size.x; };
  if (d > 0) {
    const double(&h)[cost::kHistBins] = m.hist[d - 1];
    const double top = *std::max_element(h, h + cost::kHistBins);
    for (int b = 0; b < cost::kHistBins && top > 0; ++b) {
      const float x0 = X(frac(g, cost::hist_edge(m.q[d - 1], d - 1, b))), x1 = X(frac(g, cost::hist_edge(m.q[d - 1], d - 1, b + 1)));
      dl->AddRectFilled({x0, p0.y + size.y * (1.f - static_cast<float>(h[b] / top))}, {x1, p0.y + size.y}, ImGui::GetColorU32(ImGuiCol_TextDisabled, 0.25f));
    }
  }
  for (int s = 0; s < kSides; ++s) {
    ImVec2 pts[kPts];
    for (int t = 0; t < kPts; ++t)
      pts[t] = {X(static_cast<float>(t) / (kPts - 1)), p0.y + size.y * (1.f - (y[s][t] - lo) / (hi - lo))};
    dl->AddPolyline(pts, kPts, side_col(s), ImDrawFlags_None, 1.5f);
  }
  const float xb = X(std::clamp(frac(g, d == 0 ? ui.amount : ui.base[d - 1]), 0.f, 1.f));
  dl->AddLine({xb, p0.y}, {xb, p0.y + size.y}, ImGui::GetColorU32(ImGuiCol_Text, 0.5f));
  if (ImGui::IsItemHovered())
    tip("%s: 成本 %.1f – %.1f bp (红 = 买入, 绿 = 卖出; 灰 = 样本分布; 竖线 = 基点)", g.label, lo, hi);
}

// 选 1 行: 该维的两侧成本曲线 + 样本分布
void plot_one(const cost::Model &m, const CostUIState &ui, int d, ImVec2 size) {
  const Dim g = dim_of(m, d);
  char xl[96];
  std::snprintf(xl, sizeof(xl), "%s (%s)", g.label, g.unit);
  if (!ImPlot::BeginPlot("##cost_one", size, ImPlotFlags_NoMenus))
    return;
  ImPlot::SetupAxes(xl, "成本 (bp)", ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
  if (g.log)
    ImPlot::SetupAxisScale(ImAxis_X1, ImPlotScale_Log10);
  ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_AuxDefault | ImPlotAxisFlags_NoTickLabels | ImPlotAxisFlags_AutoFit);
  ImPlot::SetupLegend(ImPlotLocation_NorthWest);
  if (d > 0) {
    double hx[2 * cost::kHistBins], hy[2 * cost::kHistBins];
    for (int b = 0; b < cost::kHistBins; ++b) {
      hx[2 * b] = cost::hist_edge(m.q[d - 1], d - 1, b) * g.scale, hx[2 * b + 1] = cost::hist_edge(m.q[d - 1], d - 1, b + 1) * g.scale;
      hy[2 * b] = hy[2 * b + 1] = m.hist[d - 1][b];
    }
    ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
    ImPlot::SetNextFillStyle(ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled), 0.2f);
    ImPlot::PlotShaded("样本分布", hx, hy, 2 * cost::kHistBins);
    ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
  }
  double x[kPts], y[kSides][kPts];
  for (int t = 0; t < kPts; ++t) {
    const double v = grid_at(g, t, kPts);
    const std::array<double, kSides> c = cost_bp(m, ui, d, v);
    x[t] = v * g.scale, y[kBuy][t] = c[kBuy], y[kSell][t] = c[kSell];
  }
  ImPlot::SetNextLineStyle(ImGui::ColorConvertU32ToFloat4(side_col(kBuy)), 2.f);
  ImPlot::PlotLine("买入", x, y[kBuy], kPts);
  ImPlot::SetNextLineStyle(ImGui::ColorConvertU32ToFloat4(side_col(kSell)), 2.f);
  ImPlot::PlotLine("卖出", x, y[kSell], kPts);
  const double xb = (d == 0 ? ui.amount : ui.base[d - 1]) * g.scale;
  ImPlot::PlotInfLines("##base", &xb, 1);
  ImPlot::EndPlot();
}

// 选 2 行: 两维联立的热力图 (所选侧; 对数维按 log10 轴)
void plot_two(const cost::Model &m, const CostUIState &ui, int da, int db, ImVec2 size) {
  const Dim a = dim_of(m, da), b = dim_of(m, db);
  static std::array<double, kHeat * kHeat> z;
  double zmin = 1e30, zmax = -1e30;
  for (int r = 0; r < kHeat; ++r)
    for (int c = 0; c < kHeat; ++c) {
      const double v = cost_bp2(m, ui, da, grid_at(a, c, kHeat), db, grid_at(b, kHeat - 1 - r, kHeat), ui.side);
      z[static_cast<size_t>(r * kHeat + c)] = v;
      zmin = std::min(zmin, v), zmax = std::max(zmax, v);
    }
  char xl[96], yl[96];
  std::snprintf(xl, sizeof(xl), "%s (%s)", a.label, a.unit);
  std::snprintf(yl, sizeof(yl), "%s (%s)", b.label, b.unit);
  const float scale_w = ImGui::GetFontSize() * 5;
  ImPlot::PushColormap(ImPlotColormap_Viridis);
  if (ImPlot::BeginPlot("##cost_two", ImVec2(size.x - scale_w, size.y), ImPlotFlags_NoMenus | ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes(xl, yl, ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
    if (a.log)
      ImPlot::SetupAxisFormat(ImAxis_X1, pow10_fmt);
    if (b.log)
      ImPlot::SetupAxisFormat(ImAxis_Y1, pow10_fmt);
    const ImPlotPoint lo{axis_of(a, a.lo), axis_of(b, b.lo)}, hi{axis_of(a, a.hi), axis_of(b, b.hi)};
    ImPlot::PlotHeatmap("##z", z.data(), kHeat, kHeat, zmin, zmax, nullptr, lo, hi);
    const double bx = axis_of(a, da == 0 ? ui.amount : ui.base[da - 1]), by = axis_of(b, db == 0 ? ui.amount : ui.base[db - 1]);
    ImPlot::SetNextMarkerStyle(ImPlotMarker_Cross, 8.f, ImVec4(1, 1, 1, 1), 2.f);
    ImPlot::PlotScatter("基点", &bx, &by, 1);
    ImPlot::EndPlot();
  }
  ImGui::SameLine();
  ImPlot::ColormapScale(ui.side == kBuy ? "买入 (bp)" : "卖出 (bp)", zmin, zmax, ImVec2(scale_w, size.y));
  ImPlot::PopColormap();
}

void toggle(CostUIState &ui, int d) {
  if (const auto it = std::ranges::find(ui.sel, d); it != ui.sel.end()) {
    ui.sel.erase(it);
    return;
  }
  if (ui.sel.size() == 2)
    ui.sel.erase(ui.sel.begin());
  ui.sel.push_back(d);
}

// 维度表: 一行一维 (点行选中, 至多 2 行)
void dim_table(const cost::Model &m, CostUIState &ui) {
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_RowBg | ImGuiTableFlags_BordersInnerV | ImGuiTableFlags_SizingFixedFit;
  const float row_h = ImGui::GetFrameHeight() * 1.6f;
  if (!ImGui::BeginTable("##cost_dims", 5, kFlags))
    return;
  ImGui::TableSetupColumn("维度");
  ImGui::TableSetupColumn("基点");
  ImGui::TableSetupColumn("样本 5% – 95%");
  ImGui::TableSetupColumn("成本变化 买 / 卖 (bp)");
  ImGui::TableSetupColumn("曲线", ImGuiTableColumnFlags_WidthFixed, kSparkWidth * 2);
  ImGui::TableHeadersRow();
  for (int d = 0; d < kDims; ++d) {
    const Dim g = dim_of(m, d);
    ImGui::PushID(d);
    ImGui::TableNextRow(ImGuiTableRowFlags_None, row_h);
    ImGui::TableNextColumn();
    const bool on = std::ranges::find(ui.sel, d) != ui.sel.end();
    if (ImGui::Selectable(g.label, on, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap, ImVec2(0, row_h)))
      toggle(ui, d);
    ImGui::TableNextColumn();
    double &v = d == 0 ? ui.amount : ui.base[d - 1];
    double shown = v * g.scale;
    ImGui::SetNextItemWidth(ImGui::GetFontSize() * 6);
    if (ImGui::InputDouble("##base", &shown, 0.0, 0.0, "%.4g") && (!g.log || shown > 0))
      v = shown / g.scale;
    ImGui::SameLine(0, 2);
    ImGui::TextDisabled("%s", g.unit);
    ImGui::TableNextColumn();
    ImGui::Text("%.4g – %.4g", g.p5 * g.scale, g.p95 * g.scale);
    ImGui::TableNextColumn();
    const std::array<double, kSides> c0 = cost_bp(m, ui, d, g.p5), c1 = cost_bp(m, ui, d, g.p95);
    ImGui::Text("%+.1f / %+.1f", c1[kBuy] - c0[kBuy], c1[kSell] - c0[kSell]);
    ImGui::TableNextColumn();
    curve_cell(m, ui, d, ImVec2(kSparkWidth * 2, row_h));
    ImGui::PopID();
  }
  ImGui::EndTable();
}

} // namespace

void RenderTabCost(CostService &svc, CostUIState &ui) {
  const bool busy = svc.busy();
  if (busy) {
    if (ImGui::Button("取消"))
      svc.RequestCancel();
  } else if (ImGui::Button("训练")) {
    svc.Request({});
  }
  if (ImGui::IsItemHovered())
    tip("从本地逐笔日里抽 60 天 × 每天 300 只, 每 60 秒还原一次盘口作目标 (样本缓存在 output/run/cost/samples, 已采的日直接读回);\n"
        "输入取 all.bar 特征库的列; 留出最后一年报成绩, 再用全部样本拟合, 落盘 output/cost/model.json");
  ImGui::SameLine();
  const Phase ph = svc.phase.load(std::memory_order_acquire);
  if (busy) {
    const size_t done = svc.done.load(std::memory_order_relaxed), total = svc.total.load(std::memory_order_relaxed);
    ImGui::Text("%s %zu / %zu", ph == Phase::Loading ? "采样 + 读特征库 (日)" : "拟合", done, total);
  } else if (ph != Phase::Idle) {
    TextPhase(ph);
  }

  const std::shared_ptr<const cost::Model> m = latest(svc);
  if (!m) {
    ImGui::TextDisabled("还没有成本模型: 点训练");
    return;
  }
  if (ui.of != m.get())
    reset_base(*m, ui);
  ImGui::Text("样本 %d 天 (%d – %d) · %zu 条", m->days, m->first, m->last, m->rows);
  if (m->test_year) {
    ImGui::SameLine();
    ImGui::TextDisabled("|");
    ImGui::SameLine();
    ImGui::Text("留出 %d 年 (%zu 条): R² %.3f · MAE %.2f bp (固定千 1: %.2f bp)", m->test_year, m->test_rows, m->r2, m->mae * 1e4, m->mae_fixed * 1e4);
    if (ImGui::IsItemHovered())
      tip("用 %d 年之前的样本拟合, 在 %d 年上测; R² / MAE = 买卖两侧 × 11 个金额档的均值", m->test_year, m->test_year);
  }
  ImGui::SameLine(0, 3 * ImGui::GetStyle().ItemSpacing.x);
  if (ImGui::SmallButton("基点复位"))
    reset_base(*m, ui);
  if (ImGui::IsItemHovered())
    tip("各输入回到样本中位, 金额回到 30 万");
  ImGui::SameLine();
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    tip("维度表一行一维; 各行共用一个基点 (可改), 只动该行这一维\n"
        "成本变化 = 该维从样本 5%% 走到 95%% (金额: 1 万 → 500 万) 时两侧成本的变化\n"
        "点行选中: 选 1 行看大图曲线, 选 2 行看两维联立的热力图 (再选即替换最早选的)");

  dim_table(*m, ui);

  if (ui.sel.empty()) {
    ImGui::TextDisabled("点表里一行看该维的成本曲线, 点两行看两维联立");
    return;
  }
  if (ui.sel.size() == 2) {
    if (ImGui::RadioButton("买入", ui.side == kBuy))
      ui.side = kBuy;
    ImGui::SameLine();
    if (ImGui::RadioButton("卖出", ui.side == kSell))
      ui.side = kSell;
  }
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const ImVec2 size(avail.x, std::max(200.0f, avail.y));
  if (ui.sel.size() == 1)
    plot_one(*m, ui, ui.sel[0], size);
  else
    plot_two(*m, ui, ui.sel[0], ui.sel[1], size);
}

} // namespace GUI::Alpha
