#include "beta/gui/tab/risk/Common.hpp"
#include "beta/gui/widget/RiskBadge.hpp"
#include "implot.h"
#include "shared/gui/theme/Theme.hpp"

#include <cmath>

namespace beta::gui::detail {

namespace {

// ---- CAR (头一行 = 条件名 + 分类档; 读数 / 次日 / 首个可卖日的分布在悬停) ----
void car_head(const risk::CondStat &cs, size_t c) {
  ImGui::BeginGroup();
  ImGui::TextColored(kit::theme::kAcc, "%s", kConds[c].name);
  ImGui::SameLine();
  ImGui::TextDisabled("理想 CAR %%");
  if (cs.trough >= 0) {
    const auto tag = [](const ImVec4 &col, const char *s) {
      ImGui::SameLine();
      ImGui::TextColored(col, "%s", s);
    };
    tag(kTierCols[cs.strength], (std::string(kTierNames[cs.strength]) + "利空").c_str());
    if (cs.release >= 0)
      tag(kit::theme::kText, ("解除 " + release_name(cs.release)).c_str());
    if (cs.severe)
      tag(kit::theme::kBad, "次日危险");
    if (cs.best >= 0)
      tag(kit::theme::kAcc, ("最优卖出 " + plan_name(cs.best) + " @" + pct0(cs.ideal)).c_str());
    if (cs.expect >= 0)
      tag(kit::theme::kText, ("预期卖出 " + exit_name(cs.expect) + " @" + pct0(cs.plan[cs.best])).c_str());
  } else {
    ImGui::SameLine();
    ImGui::TextDisabled("无事件");
  }
  ImGui::EndGroup();
  if (!ImGui::IsItemHovered())
    return;
  kit::Card card{.title = std::string(kConds[c].name) + "  ·  理想 CAR (超额, 后复权收盘, 不看可成交)"};
  card.row("事件", std::to_string(cs.events));
  if (cs.trough >= 0)
    card.row("谷底", base::strf("%+.1f%% @ %s (毛的超额中位, 平滑)", 100.0 * cs.drop, term_name(cs.trough).c_str()));
  if (std::isfinite(cs.open1))
    card.row("次日开盘", base::strf("超额中位 %+.1f%% · 可卖 %s · 停牌 %s", 100.0 * cs.open1, share(cs.ok[0]).c_str(), share(cs.halt[0]).c_str()));
  if (std::isfinite(cs.sell1))
    card.row("次日可卖", share(cs.sell1));
  std::string sell;
  for (int b = 0; b < risk::kSellBins; ++b)
    sell += base::strf("%s%s日 %s", b ? " · " : "", risk::kSellBinNames[b], share(cs.sell_n ? static_cast<float>(cs.sell[b]) / static_cast<float>(cs.sell_n) : risk::kNaN).c_str());
  card.row("首个可卖日", sell);
  if (cs.best >= 0)
    card.row("最优卖出", base::strf("%s  名义点毛超额中位 %+.2f%%", plan_name(cs.best).c_str(), 100.0 * cs.ideal));
  if (cs.expect >= 0)
    card.row("预期卖出", base::strf("%s  净超额中位 %+.2f%% · 到它累计已卖出 %.0f%%", exit_name(cs.expect).c_str(), 100.0 * cs.plan[cs.best], 100.0 * cs.expect_rate));
  overlap_rows(card, cs);
  card.show();
}

} // namespace

void car_plot(TabRiskState &ui, const app::RiskResult &r, const ImVec2 &size) {
  const risk::CondStat &cs = r.study.conds[static_cast<size_t>(ui.cond)];
  car_head(cs, static_cast<size_t>(ui.cond));
  const float used = ImGui::GetTextLineHeightWithSpacing();
  const int key = ui.cond;
  if (ui.fit_gen != r.req.gen || ui.fit_cond != key)
    ImPlot::SetNextAxesToFit();
  ui.fit_gen = r.req.gen, ui.fit_cond = key;
  if (!ImPlot::BeginPlot("##risk_car", ImVec2(size.x, size.y - used), ImPlotFlags_NoTitle | ImPlotFlags_NoMenus))
    return;
  ImPlot::SetupAxes("相对基准行 [交易日]", nullptr);
  ImPlot::SetupLegend(ImPlotLocation_SouthWest);
  float xs[risk::kCarW], y[risk::kBands][risk::kCarW];
  for (int k = 0; k < risk::kCarW; ++k) {
    xs[k] = static_cast<float>(k - risk::kPre);
    for (int b = 0; b < risk::kBands; ++b)
      y[b][k] = 100.0f * cs.car[b][k];
  }
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##x0", &zero, 1);
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##y0", &zero, 1, ImPlotInfLinesFlags_Horizontal);
  ImPlot::SetNextLineStyle(kit::theme::kSub, 1.0f);
  ImPlot::PlotLine("75% 分位", xs, y[risk::kBandHi], risk::kCarW);
  ImPlot::SetNextLineStyle(kit::theme::kAcc, 2.0f);
  ImPlot::PlotLine("中位", xs, y[risk::kBandMed], risk::kCarW);
  ImPlot::SetNextLineStyle(kit::theme::kSub, 1.0f);
  ImPlot::PlotLine("25% 分位", xs, y[risk::kBandLo], risk::kCarW);
  ImPlot::EndPlot();
}

} // namespace beta::gui::detail
