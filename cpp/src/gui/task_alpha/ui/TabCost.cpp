// Tab Cost — 见头文件
#include "gui/task_alpha/ui/TabCost.hpp"
#include "gui/Tasks.hpp"    // TextPhase
#include "gui/util/Tip.hpp" // tip

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <memory>

namespace GUI::Alpha {

namespace {

constexpr int kShow[] = {0, 4, 7, 9}; // 敏感度图的金额档: 1 / 10 / 50 / 200 万
constexpr int kPts = 64;              // 每条线的点数

// 输入 i 在 [1%, 99%] 分位间的 kPts 个取值 (对数轴等比); 其余输入在中位
std::array<double, kPts> grid(const cost::Model &m, int i) {
  const double a = m.q[i][0], b = m.q[i][cost::kNQ - 1];
  std::array<double, kPts> g{};
  for (int t = 0; t < kPts; ++t) {
    const double u = static_cast<double>(t) / (kPts - 1);
    g[t] = cost::kInputDefs[i].log && a > 0 ? a * std::pow(b / a, u) : a + (b - a) * u;
  }
  return g;
}

cost::Inputs base(const cost::Model &m) {
  cost::Inputs in{};
  for (int i = 0; i < cost::kInputs; ++i)
    in[i] = m.q[i][cost::kQMid];
  return in;
}

// 成本随金额 (两侧 + 固定千 1), 其余输入在中位
void plot_amounts(const cost::Model &m, ImVec2 size) {
  if (!ImPlot::BeginPlot("成本 · 金额 (各输入在中位)", size, ImPlotFlags_NoMenus))
    return;
  ImPlot::SetupAxes("吃单金额 (万)", "成本 (bp)", ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
  ImPlot::SetupAxisScale(ImAxis_X1, ImPlotScale_Log10);
  ImPlot::SetupLegend(ImPlotLocation_NorthWest);
  const cost::Cost c = m.predict(base(m));
  double x[cost::kAmts], y[kSides][cost::kAmts];
  for (int k = 0; k < cost::kAmts; ++k) {
    x[k] = cost::kWan[k];
    for (int s = 0; s < kSides; ++s)
      y[s][k] = c.c[s][k] * 1e4;
  }
  ImPlot::PlotLine("买入", x, y[kBuy], cost::kAmts);
  ImPlot::PlotLine("卖出", x, y[kSell], cost::kAmts);
  const double fixed = 10.0, half = c.h * 1e4;
  ImPlot::PlotInfLines("固定千 1", &fixed, 1, ImPlotInfLinesFlags_Horizontal);
  ImPlot::PlotInfLines("半价差", &half, 1, ImPlotInfLinesFlags_Horizontal);
  ImPlot::EndPlot();
}

// 输入 i 的敏感度: 一侧几个金额档的成本随它变 (竖线 = 中位)
void plot_input(const cost::Model &m, int i, Side side, ImVec2 size) {
  const cost::InputDef &d = cost::kInputDefs[i];
  char title[96], xl[64];
  std::snprintf(title, sizeof(title), "%s##cost_in%d", d.label, i);
  std::snprintf(xl, sizeof(xl), "%s (%s)", d.label, d.unit);
  if (!ImPlot::BeginPlot(title, size, ImPlotFlags_NoMenus | ImPlotFlags_NoLegend))
    return;
  ImPlot::SetupAxes(xl, "成本 (bp)", ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
  if (d.log)
    ImPlot::SetupAxisScale(ImAxis_X1, ImPlotScale_Log10);
  const std::array<double, kPts> g = grid(m, i);
  cost::Inputs in = base(m);
  double x[kPts], y[std::size(kShow)][kPts];
  for (int t = 0; t < kPts; ++t) {
    in[i] = g[t];
    x[t] = g[t] * d.scale;
    const cost::Cost c = m.predict(in);
    for (size_t j = 0; j < std::size(kShow); ++j)
      y[j][t] = c.c[side][kShow[j]] * 1e4;
  }
  for (size_t j = 0; j < std::size(kShow); ++j) {
    char label[16];
    std::snprintf(label, sizeof(label), "%d 万", cost::kWan[kShow[j]]);
    ImPlot::PlotLine(label, x, y[j], kPts);
  }
  const double mid = m.q[i][cost::kQMid] * d.scale;
  ImPlot::PlotInfLines("##mid", &mid, 1);
  ImPlot::EndPlot();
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
        "输入只取日线 + 当日分钟 K; 留出最后一年报成绩, 再用全部样本拟合, 落盘 output/cost/model.json");
  ImGui::SameLine();
  const Phase ph = svc.phase.load(std::memory_order_acquire);
  if (busy) {
    const size_t done = svc.done.load(std::memory_order_relaxed), total = svc.total.load(std::memory_order_relaxed);
    ImGui::Text("%s %zu / %zu", ph == Phase::Loading ? "采样 + 读分钟 K (日)" : "拟合", done, total);
  } else if (ph != Phase::Idle) {
    TextPhase(ph);
  }

  const std::shared_ptr<const cost::Model> m = latest(svc);
  if (!m) {
    ImGui::TextDisabled("还没有成本模型: 点训练");
    return;
  }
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
  ImGui::TextUnformatted("敏感度:");
  ImGui::SameLine();
  if (ImGui::RadioButton("买入", ui.side == kBuy))
    ui.side = kBuy;
  ImGui::SameLine();
  if (ImGui::RadioButton("卖出", ui.side == kSell))
    ui.side = kSell;
  if (ImGui::IsItemHovered())
    tip("每张图只动一个输入 (训练样本 1%%–99%% 分位间), 其余输入固定在中位; 线 = 1 / 10 / 50 / 200 万的成本, 竖线 = 该输入的中位");

  // 3 × 3: 首格成本随金额, 其余逐个输入
  constexpr int kCols = 3, kRows = (1 + cost::kInputs + kCols - 1) / kCols;
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const float sp = ImGui::GetStyle().ItemSpacing.x;
  const ImVec2 size((avail.x - sp * (kCols - 1)) / kCols, std::max(160.0f, (avail.y - sp * (kRows - 1)) / kRows));
  for (int p = 0; p <= cost::kInputs; ++p) {
    if (p % kCols)
      ImGui::SameLine();
    if (p == 0)
      plot_amounts(*m, size);
    else
      plot_input(*m, p - 1, ui.side, size);
  }
}

} // namespace GUI::Alpha
