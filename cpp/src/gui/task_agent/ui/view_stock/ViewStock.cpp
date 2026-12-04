// view_stock 的图: 一天 = 价 (高低带) / 量 / 因子分位 / 表达式的逐行图; 多日 = 收盘价 / 因子日均分位 / 表达式的日级图 (版式见 tools/view_stock/ViewStock.cpp)
#include "gui/task_agent/tools/view_stock/ViewStock.hpp"
#include "gui/task_agent/ui/Widgets.hpp"

#include "implot.h"

#include <algorithm>

namespace GUI::Agent {

using namespace ui;

void StockRes::plot(int) const {
  const int n = static_cast<int>(close.size());
  if (mode == Mode::StockDay && n > 1) {
    std::vector<double> xs(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i)
      xs[static_cast<size_t>(i)] = i;
    std::vector<double> at;
    std::vector<const char *> names;
    for (int i = 0; i < n; i += std::max(1, n / 8))
      at.push_back(i), names.push_back(ticks[static_cast<size_t>(i)].c_str());
    if (ImPlot::BeginPlot("价##px", ImVec2(-1, 200), ImPlotFlags_NoMenus)) {
      ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
      ImPlot::SetupAxisTicks(ImAxis_X1, at.data(), static_cast<int>(at.size()), names.data());
      ImPlot::PlotShaded("高低", xs.data(), low.data(), high.data(), n);
      ImPlot::PlotLine("收", xs.data(), close.data(), n);
      ImPlot::EndPlot();
    }
    if (ImPlot::BeginPlot("量##vol", ImVec2(-1, 100), ImPlotFlags_NoMenus | ImPlotFlags_NoLegend)) {
      ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
      ImPlot::SetupAxisTicks(ImAxis_X1, at.data(), static_cast<int>(at.size()), names.data());
      ImPlot::PlotBars("量", xs.data(), vol.data(), n, 0.8);
      ImPlot::EndPlot();
    }
  } else {
    line_plot("收盘价##close", close, 150.0f, "收", &ticks);
  }
  if (!rank.empty()) {
    std::vector<double> r;
    for (const double x : rank)
      r.push_back(x * 100.0);
    line_plot("因子分位##rank", r, 110.0f, "分位", &ticks);
  }
  for (size_t i = 0; i < fv.size(); ++i) {
    ImGui::PushID(static_cast<int>(i));
    line_plot(("E" + std::to_string(i + 1) + "##fv").c_str(), fv[i], 100.0f, "值", &ticks);
    ImGui::PopID();
  }
}

} // namespace GUI::Agent
