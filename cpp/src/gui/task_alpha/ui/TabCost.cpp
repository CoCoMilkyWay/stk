// Tab Cost — 见头文件
#include "gui/task_alpha/ui/TabCost.hpp"
#include "cost/Model.hpp"
#include "gui/Tasks.hpp"      // TextPhase
#include "gui/util/Chart.hpp" // kUp / kDn
#include "gui/util/Kit.hpp"   // tip

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <memory>
#include <span>
#include <vector>

namespace GUI::Alpha {

namespace {

constexpr int kDims = 1 + cost::kInputs; // 维 0 = 吃单金额, 维 1 + i = 输入 i
constexpr int kTodDim = 1 + cost::kTod;
constexpr int kHeat = 40; // 热力图每边格数
constexpr const char *kSideName[kSides] = {"买", "卖"};
constexpr const char *kSideLong[kSides] = {"买入", "卖出"};
ImVec4 side_col(int s) { return s == kBuy ? kUp : kDn; }

double amt_of(int k) { return cost::kWan[k] * 1e4; } // 网格档 k 的金额 (元)

// 表的列: 维度 | 三组 (自变量 / 买 / 卖) × 四个取值点
enum Pos : int { kP1,
                 kPMid,
                 kPMean,
                 kP99,
                 kPos };
constexpr const char *kPosName[kPos] = {"1%", "中位", "均值", "99%"};
constexpr int kGroups = 1 + kSides; // 组 0 = 自变量, 1 + s = 侧 s
constexpr int kColN = 1 + kGroups * kPos;
constexpr const char *kGroupName[kGroups] = {"自变量", "买入 (bp)", "卖出 (bp)"};
constexpr const char *kGroupTip[kGroups] = {
    "该维在训练样本里的 1% 分位 · 中位 · 均值 · 99% 分位\n吃单金额不是样本分布: 1% · 99% = 网格首末档, 中位 = 当前档",
    "该维取左边自变量的值 (其余维在中位, 金额 = 当前档) 时的模型买入成本\n首两行 = 当前档上训练样本全部观测的买入成本分布: 实测 ⇄ 模型 (逐条预测)",
    "该维取左边自变量的值 (其余维在中位, 金额 = 当前档) 时的模型卖出成本\n首两行 = 当前档上训练样本全部观测的卖出成本分布: 实测 ⇄ 模型 (逐条预测)"};
ImU32 group_bg(int g) {
  const ImVec4 c = g == 0 ? ImVec4(0.45f, 0.55f, 0.75f, 1.f) : side_col(g - 1);
  return ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, 0.14f));
}

// 维 d 的显示名 / 单位
const char *dim_label(int d) { return d == 0 ? "吃单金额" : cost::kInputDefs[d - 1].label; }
const char *dim_unit(int d) { return d == 0 ? "万" : cost::kInputDefs[d - 1].unit; }

// 日内时刻 (连续竞价分钟) → 钟点 HH:MM (ImPlot 刻度同一写法)
int tod_fmt(double v, char *buf, int size, void * = nullptr) {
  const int m = static_cast<int>(std::lround(v)) + (v < cost::kTodNoon ? aclock::kAmOpen / 60 : aclock::kPmOpen / 60 - static_cast<int>(cost::kTodNoon));
  return std::snprintf(buf, static_cast<size_t>(size), "%s", misc::hm(m).c_str());
}
// 对数维的热力图轴: 坐标 = log10 显示值, 刻度标显示值
int pow10_fmt(double v, char *buf, int size, void *) { return std::snprintf(buf, static_cast<size_t>(size), "%.3g", std::pow(10.0, v)); }

// 维 d 的取值轴 (原值; 金额 = 元): 训练样本 1%–99% 分位间 (金额 = 网格首末档), 对数维按对数等分
struct Axis {
  double lo, hi, scale; // 显示值 = 原值 × scale
  bool log;
  double at(double u) const { return log ? lo * std::pow(hi / lo, u) : lo + (hi - lo) * u; }
};
Axis axis_of(const cost::Model &m, int d) {
  if (d == 0)
    return {amt_of(0), amt_of(cost::kAmts - 1), 1e-4, true};
  const double (&q)[cost::kNQ] = m.q[d - 1];
  return {q[0], q[cost::kNQ - 1], cost::kInputDefs[d - 1].scale, cost::kInputDefs[d - 1].log && q[0] > 0};
}

// 基点 (输入在样本中位; 金额 = 网格档 k) 上把各维 dims[j] 置为原值 vs[j] → 两侧成本 (bp)
using Bp = std::array<double, kSides>;
Bp cost_bp(const cost::Model &m, int k, std::span<const int> dims, std::span<const double> vs) {
  cost::Inputs in;
  for (int i = 0; i < cost::kInputs; ++i)
    in[static_cast<size_t>(i)] = m.q[i][cost::kQMid];
  double q = amt_of(k);
  for (size_t j = 0; j < dims.size(); ++j)
    (dims[j] == 0 ? q : in[static_cast<size_t>(dims[j] - 1)]) = vs[j];
  const cost::Curve c = m.curve(in);
  return {c.at(kBuy, q) * 1e4, c.at(kSell, q) * 1e4};
}
Bp cost_bp(const cost::Model &m, int k, int d, double v) { return cost_bp(m, k, std::span<const int>(&d, 1), std::span<const double>(&v, 1)); }

// 一维的表行 (当前档 k): 自变量取值点 (金额无均值 = NaN) + 两侧模型成本
struct Row {
  double xv[kPos], cv[kSides][kPos];
};
Row row_of(const cost::Model &m, int k, int d) {
  Row r;
  if (d == 0) {
    const double v[kPos] = {amt_of(0), amt_of(k), NAN, amt_of(cost::kAmts - 1)};
    std::copy(v, v + kPos, r.xv);
  } else {
    const double (&q)[cost::kNQ] = m.q[d - 1];
    const double v[kPos] = {q[0], q[cost::kQMid], m.mean[d - 1], q[cost::kNQ - 1]};
    std::copy(v, v + kPos, r.xv);
  }
  for (int p = 0; p < kPos; ++p) {
    const Bp c = std::isfinite(r.xv[p]) ? cost_bp(m, k, d, r.xv[p]) : Bp{NAN, NAN};
    for (int s = 0; s < kSides; ++s)
      r.cv[s][p] = c[static_cast<size_t>(s)];
  }
  return r;
}

// 一维一档的图线 (x 原值, y bp): 分箱均值 (金额维: 网格各档) 的实测 ⇄ 模型 (同一批观测的逐条预测)
struct Line {
  std::vector<double> px, py[kSides], pf[kSides];
};
Line line_of(const cost::Model &m, const Axis &ax, int d, int k) {
  Line l;
  if (d == 0) {
    for (int g = 0; g < cost::kAmts; ++g) {
      l.px.push_back(amt_of(g));
      for (int s = 0; s < kSides; ++s)
        l.py[s].push_back(m.amt_act[s][g] * 1e4), l.pf[s].push_back(m.amt_fit[s][g] * 1e4);
    }
    return l;
  }
  const int i = d - 1;
  for (int b = 0; b < cost::kHistBins; ++b)
    if (std::isfinite(m.rel[i].act[kBuy][k][b])) {
      const double e0 = cost::hist_edge(m.q[i], i, b), e1 = cost::hist_edge(m.q[i], i, b + 1);
      l.px.push_back(ax.log ? std::sqrt(e0 * e1) : 0.5 * (e0 + e1));
      for (int s = 0; s < kSides; ++s)
        l.py[s].push_back(m.rel[i].act[s][k][b] * 1e4), l.pf[s].push_back(m.rel[i].fit[s][k][b] * 1e4);
    }
  return l;
}

// 各维图: 勾选的维各一张 (x = 显示值, 对数维对数轴): 背景 = 样本分布, 点 = 实测分箱均值, 线 = 模型分箱均值 (与点对等: 看校准);
//   两侧同画, 金额 = 当前档 (金额维: x 即金额, 当前档标竖线)
void plot_dims(const cost::Model &m, const CostUIState &ui, ImVec2 size) {
  const int n = static_cast<int>(ui.picked.size()), cols = std::min(n, 3), nrows = (n + cols - 1) / cols;
  if (!ImPlot::BeginSubplots("##cost_dims", nrows, cols, size, ImPlotSubplotFlags_NoMenus | ImPlotSubplotFlags_ShareItems))
    return;
  for (const int d : ui.picked) {
    const Axis ax = axis_of(m, d);
    char title[96];
    std::snprintf(title, sizeof(title), "%s##%d", dim_label(d), d);
    if (!ImPlot::BeginPlot(title, ImVec2(), ImPlotFlags_NoMenus))
      continue;
    ImPlot::SetupAxis(ImAxis_X1, d == kTodDim ? nullptr : dim_unit(d), ImPlotAxisFlags_AutoFit);
    if (ax.log)
      ImPlot::SetupAxisScale(ImAxis_X1, ImPlotScale_Log10);
    if (d == kTodDim)
      ImPlot::SetupAxisFormat(ImAxis_X1, tod_fmt);
    ImPlot::SetupAxis(ImAxis_Y1, "成本 (bp)", ImPlotAxisFlags_AutoFit);
    const ImVec4 g = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
    if (d > 0) {
      const int i = d - 1;
      double ex[cost::kHistBins + 1], ey[cost::kHistBins + 1];
      for (int b = 0; b <= cost::kHistBins; ++b)
        ex[b] = cost::hist_edge(m.q[i], i, b) * ax.scale, ey[b] = m.hist[i][std::min(b, cost::kHistBins - 1)];
      ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_NoDecorations | ImPlotAxisFlags_Lock);
      ImPlot::SetupAxisLimits(ImAxis_Y2, 0, 1.05 * std::max(*std::max_element(ey, ey + cost::kHistBins), 1e-12), ImPlotCond_Always);
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
      ImPlot::SetNextLineStyle(ImVec4(g.x, g.y, g.z, 0.4f));
      ImPlot::SetNextFillStyle(g, 0.2f);
      ImPlot::PlotStairs("分布", ex, ey, cost::kHistBins + 1, ImPlotStairsFlags_Shaded);
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
    }
    if (d == 0) {
      const double v = amt_of(ui.amt) * ax.scale;
      ImPlot::SetNextLineStyle(g);
      ImPlot::PlotInfLines("##amt", &v, 1);
    }
    const Line l = line_of(m, ax, d, ui.amt);
    std::vector<double> px(l.px.size());
    for (size_t j = 0; j < px.size(); ++j)
      px[j] = l.px[j] * ax.scale;
    for (int s = 0; s < kSides; ++s) {
      ImPlot::SetNextLineStyle(side_col(s), 2.f);
      ImPlot::PlotLine(kSideName[s], px.data(), l.pf[s].data(), static_cast<int>(px.size()));
      ImPlot::SetNextMarkerStyle(ImPlotMarker_Circle, 3.f, side_col(s), 0.f);
      ImPlot::PlotScatter(kSideName[s], px.data(), l.py[s].data(), static_cast<int>(px.size()));
    }
    ImPlot::EndPlot();
  }
  ImPlot::EndSubplots();
}

// 联立热力图 (模型, 当前档): 两维各走过取值轴, 其余维在中位; 买 | 卖 两张同一色阶
void plot_heat(const cost::Model &m, const CostUIState &ui, ImVec2 size) {
  static std::array<double, kHeat * kHeat> z[kSides];
  const int dims[2] = {ui.picked[0], ui.picked[1]}, k = ui.amt;
  const Axis ax = axis_of(m, dims[0]), ay = axis_of(m, dims[1]);
  double zmin = 1e30, zmax = -1e30;
  for (int r = 0; r < kHeat; ++r)
    for (int c = 0; c < kHeat; ++c) {
      const double vs[2] = {ax.at((c + 0.5) / kHeat), ay.at(1.0 - (r + 0.5) / kHeat)};
      const Bp v = cost_bp(m, k, dims, vs);
      for (int s = 0; s < kSides; ++s) {
        z[s][static_cast<size_t>(r * kHeat + c)] = v[static_cast<size_t>(s)];
        zmin = std::min(zmin, v[static_cast<size_t>(s)]), zmax = std::max(zmax, v[static_cast<size_t>(s)]);
      }
    }
  const auto coord = [](const Axis &a, double v) { return a.log ? std::log10(v * a.scale) : v * a.scale; };
  const auto setup = [](ImAxis axis, const Axis &a, int d) {
    if (d == kTodDim)
      ImPlot::SetupAxisFormat(axis, tod_fmt);
    else if (a.log)
      ImPlot::SetupAxisFormat(axis, pow10_fmt);
  };
  char xl[96], yl[96];
  std::snprintf(xl, sizeof(xl), "%s (%s)", dim_label(dims[0]), dim_unit(dims[0]));
  std::snprintf(yl, sizeof(yl), "%s (%s)", dim_label(dims[1]), dim_unit(dims[1]));
  const float scale_w = ImGui::GetFontSize() * 5, w = (size.x - scale_w) / kSides - ImGui::GetStyle().ItemSpacing.x;
  ImPlot::PushColormap(ImPlotColormap_Viridis);
  for (int s = 0; s < kSides; ++s) {
    if (s)
      ImGui::SameLine();
    char id[48];
    std::snprintf(id, sizeof(id), "%s · %d万##cost_heat%d", kSideLong[s], cost::kWan[k], s);
    if (ImPlot::BeginPlot(id, ImVec2(w, size.y), ImPlotFlags_NoMenus | ImPlotFlags_NoLegend)) {
      ImPlot::SetupAxes(xl, yl, ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
      setup(ImAxis_X1, ax, dims[0]);
      setup(ImAxis_Y1, ay, dims[1]);
      ImPlot::PlotHeatmap("##z", z[s].data(), kHeat, kHeat, zmin, zmax, nullptr, ImPlotPoint(coord(ax, ax.lo), coord(ay, ay.lo)), ImPlotPoint(coord(ax, ax.hi), coord(ay, ay.hi)));
      ImPlot::EndPlot();
    }
  }
  ImGui::SameLine();
  ImPlot::ColormapScale("成本 (bp)", zmin, zmax, ImVec2(scale_w, size.y));
  ImPlot::PopColormap();
}

// 表格的一格: 所在组的底色 + 数 (NaN = 空; d ≥ 0 = 维 d 的自变量)
void cell(int c, double v, int d = -1) {
  ImGui::TableSetColumnIndex(c);
  ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg((c - 1) / kPos));
  if (!std::isfinite(v))
    return;
  char buf[32];
  if (d == kTodDim)
    tod_fmt(v, buf, static_cast<int>(sizeof(buf)));
  else
    std::snprintf(buf, sizeof(buf), d >= 0 ? "%.3g" : "%.1f", v);
  ImGui::TextUnformatted(buf);
}

void dim_table(const cost::Model &m, CostUIState &ui) {
  const int k = ui.amt;
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(6.0f, 2.0f));
  if (!ImGui::BeginTable("CostTable", kColN, ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_NoSavedSettings)) {
    ImGui::PopStyleVar();
    return;
  }
  for (int c = 0; c < kColN; ++c)
    ImGui::TableSetupColumn(c ? kPosName[(c - 1) % kPos] : "维度");
  // 表头两行: 组名 (各组首列) ⇄ 取值点
  for (int h = 0; h < 2; ++h) {
    ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
    for (int c = 0; c < kColN; ++c) {
      ImGui::TableSetColumnIndex(c);
      if (c)
        ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg((c - 1) / kPos));
      ImGui::PushID(h * kColN + c);
      const char *label = !c ? (h ? "维度" : "") : h ? kPosName[(c - 1) % kPos]
                                                     : ((c - 1) % kPos == 0 ? kGroupName[(c - 1) / kPos] : "");
      ImGui::TableHeader(label);
      if (c && ImGui::IsItemHovered())
        tip("%s", kGroupTip[(c - 1) / kPos]);
      ImGui::PopID();
    }
  }
  // 当前档上的成本分布: 实测 ⇄ 模型
  for (int f = 0; f < 2; ++f) {
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::Text("%s · %d万", f == 0 ? "实测成本" : "模型成本", cost::kWan[k]);
    if (ImGui::IsItemHovered())
      tip("吃 %d 万的成本 (半价差 + 走簿, 相对中间价) 在训练样本全部观测上的分布: %s", cost::kWan[k], f == 0 ? "逐笔还原盘口的实测" : "逐条观测的模型预测");
    for (int p = 0; p < kPos; ++p)
      cell(1 + p, NAN);
    for (int s = 0; s < kSides; ++s) {
      const double (&q)[cost::kNQ] = f == 0 ? m.amt_q[s][k] : m.amt_fq[s][k];
      const double v[kPos] = {q[0], q[cost::kQMid], f == 0 ? m.amt_act[s][k] : m.amt_fit[s][k], q[cost::kNQ - 1]};
      for (int p = 0; p < kPos; ++p)
        cell(1 + (1 + s) * kPos + p, v[p] * 1e4);
    }
  }
  for (int d = 0; d < kDims; ++d) {
    const Row r = row_of(m, k, d);
    ImGui::TableNextRow();
    ImGui::PushID(d);
    ImGui::TableSetColumnIndex(0);
    const auto it = std::ranges::find(ui.picked, d);
    bool on = it != ui.picked.end();
    char label[96];
    std::snprintf(label, sizeof(label), d == kTodDim ? "%s" : "%s (%s)", dim_label(d), dim_unit(d));
    ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, 0.0f));
    if (ImGui::Checkbox(label, &on)) {
      if (on)
        ui.picked.push_back(d);
      else
        ui.picked.erase(it);
    }
    ImGui::PopStyleVar();
    if (ImGui::IsItemHovered())
      tip("勾选 → 下方画该维的成本图");
    const double sc = d == 0 ? 1e-4 : cost::kInputDefs[d - 1].scale;
    for (int p = 0; p < kPos; ++p)
      cell(1 + p, r.xv[p] * sc, d);
    for (int s = 0; s < kSides; ++s)
      for (int p = 0; p < kPos; ++p)
        cell(1 + (1 + s) * kPos + p, r.cv[s][p]);
    ImGui::PopID();
  }
  ImGui::EndTable();
  ImGui::PopStyleVar();
}

// 金额档拖动条: 停在成本网格各档上 (实测只在网格档有)
void amt_slider(CostUIState &ui) {
  ImGui::AlignTextToFramePadding();
  ImGui::TextUnformatted("金额档");
  ImGui::SameLine();
  char label[16];
  std::snprintf(label, sizeof(label), "%d万", cost::kWan[ui.amt]);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 16);
  ImGui::SliderInt("##amt", &ui.amt, 0, cost::kAmts - 1, label, ImGuiSliderFlags_AlwaysClamp | ImGuiSliderFlags_NoInput);
  if (ImGui::IsItemHovered())
    tip("拖动选金额档 (成本网格 %d – %d 万): 表 / 各维图 / 热力图同一口径", cost::kWan[0], cost::kWan[cost::kAmts - 1]);
}

} // namespace

void RenderTabCost(CostService &svc, CostUIState &ui) {
  const bool busy = svc.busy();
  if (busy) {
    if (ImGui::Button("取消"))
      svc.RequestCancel();
  } else if (GUI::primary("训练")) {
    svc.Request({});
  }
  if (ImGui::IsItemHovered())
    tip("从本地逐笔日里抽 60 天 × 每天 300 只, 每 60 秒还原一次盘口作目标 (样本缓存在 output/run/alpha/cost, 已采的日直接读回);\n"
        "输入取 all.bar 特征库的列; 留出最后一年报成绩, 再用全部样本拟合, 落盘 output/alpha/cost.json");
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
  ImGui::Text("样本 %d 天 (%d – %d) · %zu 条", m->sample.days, m->sample.first, m->sample.last, m->sample.rows);
  if (m->test.year) {
    ImGui::SameLine();
    ImGui::TextDisabled("|");
    ImGui::SameLine();
    ImGui::Text("留出 %d 年 (%zu 条): R² %.3f · MAE %.2f bp (固定千 1: %.2f bp)", m->test.year, m->test.rows, m->test.r2, m->test.mae * 1e4, m->test.mae_fixed * 1e4);
    if (ImGui::IsItemHovered())
      tip("用 %d 年之前的样本拟合, 在 %d 年上测; R² / MAE = 买卖两侧 × %d 个金额档的均值", m->test.year, m->test.year, cost::kAmts);
  }

  amt_slider(ui);
  if (ui.picked.size() == 2) {
    ImGui::SameLine(0, 2 * ImGui::GetStyle().ItemSpacing.x);
    ImGui::Checkbox("联立热力图", &ui.heat);
  }
  dim_table(*m, ui);

  if (ui.picked.empty())
    return;
  if (!(ui.picked.size() == 2 && ui.heat))
    ImGui::TextDisabled("点 = 实测分箱均值 · 线 = 模型分箱均值 (同一批观测的逐条预测, 线贴着点 = 校准好)");
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const ImVec2 size(avail.x, std::max(200.0f, avail.y));
  if (ui.picked.size() == 2 && ui.heat)
    plot_heat(*m, ui, size);
  else
    plot_dims(*m, ui, size);
}

} // namespace GUI::Alpha
