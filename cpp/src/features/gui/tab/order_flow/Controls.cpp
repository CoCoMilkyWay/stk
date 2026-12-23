// Features → OrderFlow 页: 筛选栏 / 资产滑条 / 状态栏 / 热力图与事件控件
#include "features/gui/tab/order_flow/Common.hpp"
#include "shared/app/SharedData.hpp"

#include "data/engine/fund/Derive.hpp"
#include "shared/gui/chart/DayAxis.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/AssetFilter.hpp"
#include "shared/gui/widget/Tip.hpp"
#include "shared/gui/widget/Widget.hpp"

namespace features::gui::detail {

// ============================================================================
// Asset Filter + Selector (筛选口径同 Market → ASSET, 数据换成锚点日的逐日 PIT)
// ============================================================================

void render_asset_filter_bar(state::SharedData &data, app::OrderFlow::UI::PickView &v, const app::OrderFlow::Pick *pick) {
  app::OrderFlow::Filter &f = v.filter;

  // ST/Listed/Board 与 Market → ASSET 共用控件 (shared/gui/widget/AssetFilter.hpp);
  // risk_warn 有 3=退市整理期, 所以 ST 要全 4 个价位
  bool changed = kit::assetfilter::common_filters("of", true, f.st, f.listed, f.board);

  // 行业维自绘: 这里的键是数字 SW2021 一级 ID (0 = 未知), 与 ASSET 的字符串
  // 行业码不同源, 表在 data::fund::kSw2021L1Names
  static const std::vector<std::pair<int, std::string>> industry_items = [] {
    std::vector<std::pair<int, std::string>> items;
    for (size_t i = 0; i < data::fund::kSw2021L1Count; ++i)
      items.emplace_back(static_cast<int>(i), std::string(data::fund::kSw2021L1Names[i]));
    return items;
  }();
  ImGui::SameLine();
  changed |= kit::assetfilter::multi_select_combo("行业##ofInd", industry_items, f.industry);

  if (changed)
    ++f.epoch;

  // 候选数 / 锚点日
  ImGui::SameLine();
  if (pick && pick->gen == v.want.gen && !pick->meta.empty()) {
    ImGui::TextColored(kit::theme::kOk, "%zu/%zu", v.cands.val.idx.size(), data.asset.items.size());
    if (ImGui::IsItemHovered())
      kit::tip("%s 通过筛选的资产数 / 总数\n"
               "• 状态取自前一交易日 L_1day 行 (ST / 上市 / 行业)\n"
               "• 候选范围 = 主库轴 (无选中特征 = all Bar, 否则 = 选中特征所在库)\n"
               "• 日轴首日无前一交易日状态, 不列入",
               base::dash(pick->date).c_str());
  } else {
    ImGui::TextColored(kit::theme::kWarn, "加载中…");
  }
}

// 资产选择 = 候选序位拖动条 (无下拉菜单): 条面覆盖显示 "代码-市场-名称[ST] 序位/总数",
// 与筛选栏同行右侧; 滚轮在条上 ±1 个价位微调 (拖动条一像素可能跨多个资产)
void render_asset_slider(state::SharedData &data, app::OrderFlow::UI &ui, const app::OrderFlow::Pick *pick) {
  const std::vector<size_t> &cands = ui.pick.cands.val.idx;

  ImGui::SameLine();
  const int n = static_cast<int>(cands.size());
  if (n == 0) {
    ImGui::TextDisabled("无符合筛选的资产");
    return;
  }

  // 当前选中是否在候选内 (切日期/改筛选后可能落选; 保留选中, 仅标注)
  const auto it = std::find(cands.begin(), cands.end(), ui.asset);
  const bool in_cands = it != cands.end();
  int pos = in_cands ? static_cast<int>(it - cands.begin()) : 0;

  // 候选可能建于上一件 (新代在途), ST 标记按现件尽力显示
  const uint8_t rw = pick && ui.asset < pick->meta.size() ? pick->meta[ui.asset].risk_warn : 0;
  const auto &asset = data.asset.items[ui.asset];
  char overlay[256];
  std::snprintf(overlay, sizeof(overlay), "%s-%s-%s%s  %d/%d",
                asset.asset_code.c_str(), rule::kExchDefs[asset.exch].name, asset.asset_name.c_str(),
                in_cands ? (rw == 2 ? " *ST" : (rw == 1 ? " ST" : (rw == 3 ? " 退整" : "")))
                         : " (不符筛选)",
                in_cands ? pos + 1 : 0, n);

  ImGui::SetNextItemWidth(std::max(ImGui::GetContentRegionAvail().x - 4.0f, 160.0f));
  if (!in_cands)
    ImGui::PushStyleColor(ImGuiCol_Text, kit::theme::kWarn);
  bool changed = ImGui::SliderInt("##asset", &pos, 0, n - 1, overlay, ImGuiSliderFlags_AlwaysClamp);
  if (!in_cands)
    ImGui::PopStyleColor();

  if (ImGui::IsItemHovered()) {
    const float wheel = ImGui::GetIO().MouseWheel;
    if (wheel != 0.0f) {
      pos = std::clamp(pos + (wheel > 0.0f ? 1 : -1), 0, n - 1);
      changed = true;
    }
    kit::tip("切资产\n"
             "• 拖动: 按候选序 (市场 → 代码)\n"
             "• 滚轮: ±1");
  }
  if (changed)
    ui.asset = cands[static_cast<size_t>(pos)];
}

// ============================================================================
// Status Bar
// ============================================================================

void render_status_bar(const app::OrderFlow &of, const app::OrderFlow::Sec *sec) {
  const auto &ui = of.ui;
  const auto &mn = of.min;

  // Min 流式进度
  const base::PrefixPub::Prefix pre = mn.prefix(ui.min.want.gen);
  ImGui::SameLine();
  if (pre.ready && !mn.dates.empty()) {
    const bool streaming = pre.days < mn.dates.size();
    ImGui::TextColored(streaming ? kit::theme::kWarn : kit::theme::kOk,
                       "[L_1min: %zu / %zu 天, %zu 点]", pre.days, mn.dates.size(), pre.pts);
    if (ImGui::IsItemHovered())
      kit::tip("K线流式加载 (从前往后逐日)\n"
               "• 已发布日数 / 总日数\n"
               "• 有效分钟数");
  } else {
    ImGui::TextColored(kit::theme::kWarn, "[L_1min: 重建中]");
  }

  ImGui::SameLine();
  if (ui.min.anchor_date) {
    char date_buf[16];
    kit::ymd_text(date_buf, sizeof(date_buf), ui.min.anchor_date);
    ImGui::TextColored(kit::theme::kWarn, "锚点 %s", date_buf);
  }

  // Sec 重放状态
  ImGui::SameLine();
  if (!sec || sec->gen != ui.sec.want.gen) {
    ImGui::TextColored(kit::theme::kWarn, "[L_sec: 回放中…]");
  } else if (!sec->x.empty()) {
    ImGui::TextColored(kit::theme::kAcc, "[L_sec: %zu 快照 / %zu 块 / %zu 笔]",
                       sec->size(), sec->heat.n_rects, sec->n_orders);
    if (ImGui::IsItemHovered())
      kit::tip("L_sec 当日盘口重放\n"
               "• 秒级盘口快照数 (订单簿逐笔重放)\n"
               "• 热力图合并矩形数\n"
               "• 当日逐笔条数");
  } else {
    ImGui::TextColored(kit::theme::kDim, "[L_sec: 无数据]");
  }
}

// ============================================================================
// Heatmap Controls
// ============================================================================

void render_heatmap_controls(app::OrderFlow::UI::SecView &v) {
  ImGui::Checkbox("热图", &v.heat_on);

  if (v.heat_on) {
    ImGui::SameLine();
    ImGui::SetNextItemWidth(kit::em(9.5f));
    ImGui::SliderFloat("阈值", &v.log_thr, app::orderflow::kHeatmapLogThrMin, app::orderflow::kHeatmapLogThrMax, "%.1f");

    if (ImGui::IsItemHovered()) {
      ImGui::SetNextWindowSize(ImVec2(kit::em(22.0f), 0), ImGuiCond_Always);
      ImGui::BeginTooltip();
      ImGui::Text("Log10(金额) 下限阈值");
      ImGui::Separator();
      ImGui::Text("• 3.0 = 1千元 (显示所有 >= 1千的价位)");
      ImGui::Text("• 4.0 = 1万元");
      ImGui::Text("• 5.0 = 10万元");
      ImGui::Text("• 6.0 = 100万元");
      ImGui::Text("• 7.0 = 1000万元 (仅显示大额价位)");
      ImGui::Separator();
      ImGui::TextWrapped("• 着色: [阈值, 1000万] 映射到 [透明, 完全实色]");
      ImGui::TextWrapped("• 自动初值: 换日 / 换资产自动取当日初值");
      ImGui::TextWrapped("    ◦ 按当日全簿 (价位·秒) 加权金额分位取");
      ImGui::TextWrapped("    ◦ 使着色面积占有量面积恒定 → 各日色块浓度观感一致");
      ImGui::EndTooltip();
    }
  }
}

// ============================================================================
// Event Controls (图2 事件行开关, 一组一个; hover = 本组字形图例)
// ============================================================================

void render_event_controls(app::OrderFlow::UI::MinView &v) {
  for (size_t g = 0; g < data::asset::kEventGroups; ++g) {
    char label[32];
    std::snprintf(label, sizeof(label), "%s##ofEv", data::asset::kEventGroupNames[g]);
    ImGui::SameLine();
    ImGui::CheckboxFlags(label, &v.event_groups, 1u << g);
    if (!ImGui::IsItemHovered())
      continue;
    ImGui::BeginTooltip();
    ImGui::TextDisabled("图2 时间轴事件行");
    for (size_t i = 0; i < data::asset::kEventKinds; ++i) {
      const data::asset::EventKindDef &def = data::asset::kEventKindDefs[i];
      if (static_cast<size_t>(def.group) != g)
        continue;
      ImGui::TextColored(ImGui::ColorConvertU32ToFloat4(kEventColor[i]), "%s", def.glyph);
      ImGui::SameLine();
      ImGui::Text("%s%s", def.name, def.shape == data::asset::EventShape::Span ? " (区间)" : "");
    }
    ImGui::EndTooltip();
  }
}

} // namespace features::gui::detail
