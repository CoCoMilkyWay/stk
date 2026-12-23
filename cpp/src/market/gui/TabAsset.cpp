// TabAsset — 资产表 + 右栏 行情 (选中标的) / 公告 (选中标的) / 统计 (选中列的截面分析)
//   列定义一张表 (kColumns): 列 (表头 + 说明) / 取值 / 文本 / 格 / 悬停; 格 / 排序 / 名次底色 / 截面分析都只读它
#include "market/gui/asset/Common.hpp"

#include <cassert>

namespace market::gui {

constexpr float kSplit = 0.65f; // 左右分栏比 (表 : 右栏)

void render_tab_asset(data::asset::Asset &asset, const data::asset::Info &info, TabAssetState &ui, app::MarketHub &mk, const beta::app::RiskHub &risk) {
  using namespace detail;
  const data::asset::StockInfos &stock_info = info.stocks;
  const std::vector<data::asset::Item> &assets = asset.items;
  // 每资产统计由扫描一次算好 (见 ScanService::run), 这里只等它到位
  if (asset.asset_stats.size() != assets.size()) {
    ImGui::TextDisabled("等扫描…");
    return;
  }
  assert(mk.started());
  const Frame &quotes = mk.now();                                              // 本帧的个股行情 (近况列的源)
  const std::vector<base::Ymd> days = intra_days(mk, ui.stock.chart.intraday); // 走势列的日轴 = 右栏日内档
  sync_view(ui, asset, stock_info, mk, days);                                  // 过滤条的列出数也读它

  // 左 = 过滤条 + 资产表, 右 = 行情 / 统计
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const float left = ui.show_right_panel ? avail.x * kSplit : avail.x;
  begin_panel("LeftTable", kit::Tone::Mid, ImVec2(left, avail.y), ImGuiWindowFlags_HorizontalScrollbar);
  filter_bar(ui, assets, stock_info);
  ImGui::Spacing();
  data_table(asset, stock_info, ui, mk, days, risk);
  kit::end_panel();

  if (ui.show_right_panel) {
    ImGui::SameLine();
    begin_panel("RightPanel", kit::Tone::Mid, ImVec2(0, avail.y), 0, kit::kPanelPadTight);
    if (ImGui::BeginTabBar("##RightPanel")) {
      if (ImGui::BeginTabItem("行情")) {
        ui.quotes_page = true;
        // 键 = asset_id (== 全局 id)
        want(mk, ui.stock, ui.selected_asset >= 0 ? static_cast<uint32_t>(ui.selected_asset) : Ref::kNone);
        std::string title;
        if (const uint32_t k = ui.stock.shown; k != Ref::kNone) {
          assert(k < assets.size());
          const data::asset::Item &a = assets[k];
          const data::asset::StockInfo *info = find_info(a, stock_info);
          title = (info && !info->name.empty() ? info->name : std::string("-")) + "  " + a.code_ex();
        }
        render_stock_panel(mk, ui.stock, title, &info);
        ImGui::EndTabItem();
      }
      if (ImGui::BeginTabItem("公告")) {
        ui.quotes_page = true;
        notice_page(ui, asset, info);
        ImGui::EndTabItem();
      }
      if (ImGui::BeginTabItem("统计")) {
        ui.quotes_page = false;
        cross_section(asset, stock_info, ui, quotes);
        ImGui::EndTabItem();
      }
      ImGui::EndTabBar();
    }
    kit::end_panel();
  }
}

} // namespace market::gui
