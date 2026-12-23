#include "data/gui/tab/encode/Common.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/base/time/Date.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

namespace data::gui::detail {

void gap_tables(TabEncodeState &ui, const asset::Asset &asset) {
  if (kit::fold("资产覆盖", ImGuiTreeNodeFlags_DefaultOpen)) {
    ImGui::Indent();

    // 统计由扫描的覆盖统计一次算好 (见 ScanService::run)
    const bool stats_ready = asset.asset_stats.size() == asset.items.size() && !asset.items.empty();

    if (!stats_ready) {
      ImGui::TextDisabled("等扫描…");
    } else if (ImGui::BeginTabBar("AssetSummaryTabs", ImGuiTabBarFlags_None)) {

      // 分母都是回测区间内的交易日 (日历为准), 不是各自库扫出来的天数 ——
      // 后者做分母的话, 缺的那些天连同分母一起消失, 永远是 100%.
      const size_t required_days = asset.backtest.days.size();

      // 一个库的抬头: 库路径 · 回测区间 (覆盖天数) · 已扫区间 [lo, hi] (scanned = 规模串, 空 = 库不存在)
      const auto header = [&](const std::string &path, size_t days_in_backtest, const std::string &scanned, base::Ymd lo, base::Ymd hi) {
        ImGui::TextDisabled("库路径");
        ImGui::SameLine(kit::em(5.0f));
        ImGui::TextColored(kit::theme::kSub, "%s", path.c_str());
        ImGui::TextDisabled("回测区间");
        ImGui::SameLine(kit::em(5.0f));
        if (required_days > 0)
          ImGui::TextColored(kit::theme::kAcc, "%s ~ %s (%zu / %zu 交易日, %.1f%%)", base::dense(asset.backtest.start).c_str(), base::dense(asset.backtest.end).c_str(),
                             days_in_backtest, required_days, 100.0 * days_in_backtest / required_days);
        else
          ImGui::TextDisabled("未配置");
        if (scanned.empty())
          return;
        ImGui::TextDisabled("已扫区间");
        ImGui::SameLine(kit::em(5.0f));
        ImGui::TextColored(kit::theme::kAcc, "%s ~ %s (%s)", base::dense(lo).c_str(), base::dense(hi).c_str(), scanned.c_str());
        ImGui::Separator();
      };

      if (ImGui::BeginTabItem("归档")) {
        const size_t archive_days_in_backtest = asset.backtest.count([](const asset::Asset::BacktestDay &d) { return d.archive; });
        header(asset.archive.path, archive_days_in_backtest,
               asset.archive.exists ? base::strf("%zu 个文件, %.2f GB", asset.archive.total_files, asset.archive.total_size_gb) : std::string(), asset.archive.min_date, asset.archive.max_date);
        if (asset.archive.exists)
          asset_table("archive_missing_table", asset, ui.archive.by_asset, GapSource::Archive, "归档");
        else
          ImGui::TextColored(kit::theme::kDim, "没有归档库");
        ImGui::EndTabItem();
      }

      if (ImGui::BeginTabItem("逐笔")) {
        header(asset.orders.path, asset.orders.backtest_order_days,
               asset.orders.exists ? base::strf("%zu 只资产, %.2f GB", asset.orders.encoded_assets, asset.orders.orders_size_gb) : std::string(), asset.orders.min_date, asset.orders.max_date);
        if (asset.orders.exists)
          asset_table("order_missing_table", asset, ui.orders.by_asset, GapSource::Orders, "逐笔");
        else
          ImGui::TextColored(kit::theme::kDim, "没有逐笔库");
        ImGui::EndTabItem();
      }

      // 按日期 — 同一批缺口按日期归堆, 再按原因拆开
      if (ImGui::BeginTabItem("按日期")) {
        if (kit::fold("逐笔"))
          date_table("order_date_table", asset, ui.orders.by_date, GapSource::Orders, "逐笔");
        if (kit::fold("归档"))
          date_table("archive_date_table", asset, ui.archive.by_date, GapSource::Archive, "归档");
        ImGui::EndTabItem();
      }

      ImGui::EndTabBar();
    }

    ImGui::Unindent();
  }
}

} // namespace data::gui::detail
