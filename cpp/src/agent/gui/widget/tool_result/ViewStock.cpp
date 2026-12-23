// view_stock 的图: 一天 = 价 (高低带) / 量 / 因子分位 / 表达式的逐行图; 多日 = 收盘价 / 因子日均分位 / 表达式的日级图 (版式见 tools/view_stock/ViewStock.cpp)
#include "agent/gui/widget/Controls.hpp"
#include "agent/gui/widget/tool_result/Common.hpp"

#include "implot.h"

namespace agent::gui {

void plot_stock(const StockRes &r) {
  const int n = static_cast<int>(r.close.size());
  if (r.mode == Mode::StockDay && n > 1) {
    std::vector<double> xs(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i)
      xs[static_cast<size_t>(i)] = i;
    if (ImPlot::BeginPlot("价##px", ImVec2(-1, 200), ImPlotFlags_NoMenus)) {
      ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
      index_ticks(r.ticks);
      ImPlot::PlotShaded("高低", xs.data(), r.low.data(), r.high.data(), n);
      ImPlot::PlotLine("收", xs.data(), r.close.data(), n);
      ImPlot::EndPlot();
    }
    if (ImPlot::BeginPlot("量##vol", ImVec2(-1, 100), ImPlotFlags_NoMenus | ImPlotFlags_NoLegend)) {
      ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
      index_ticks(r.ticks);
      ImPlot::PlotBars("量", xs.data(), r.volume.data(), n, 0.8);
      ImPlot::EndPlot();
    }
  } else {
    line_plot("收盘价##close", r.close, 150.0f, "收", &r.ticks);
  }
  if (!r.rank.empty()) {
    std::vector<double> pct;
    for (const double x : r.rank)
      pct.push_back(x * 100.0);
    line_plot("因子分位##rank", pct, 110.0f, "分位", &r.ticks);
  }
  for (size_t i = 0; i < r.fv.size(); ++i) {
    ImGui::PushID(static_cast<int>(i));
    line_plot(("E" + std::to_string(i + 1) + "##fv").c_str(), r.fv[i], 100.0f, "值", &r.ticks);
    ImGui::PopID();
  }
}

} // namespace agent::gui
