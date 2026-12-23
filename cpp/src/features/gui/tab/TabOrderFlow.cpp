// 渲染面 (数据面/线程模型见 features/app/analysis/OrderFlow.hpp):
//   1. 帧首取件: Sec / Pick latest() 持锁拷指针 → 本帧一致快照
//   2. 期望态: 三路 Want (MinKey / SecKey / PickKey) 键变 → gen++ → request
//   3. 渲染: Min 画已发布前缀 (gen 配对), Sec 画现件 (新代在途时旧件照画)
#include "features/gui/tab/TabOrderFlow.hpp"
#include "data/engine/asset/Asset.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "features/gui/tab/order_flow/Common.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

namespace features::gui {

using namespace detail;

// ============================================================================
// Main Orchestration
// ============================================================================

void render_tab_order_flow(app::OrderFlowService &service, const data::asset::Asset &assets, const data::asset::Events &events, const Selection &sel, const app::Preview &pv) {
  auto &of = service.target;
  auto &ui = of.ui;
  const size_t n_assets = assets.items.size();
  if (n_assets == 0) {
    ImGui::TextDisabled("无资产");
    return;
  }

  service.start(assets); // 幂等: 首帧启动 worker

  // 帧首取件: 本帧一致快照 (新代在途时旧件照画)
  const std::shared_ptr<const app::OrderFlow::Sec> sec = base::latest(of.sec);
  const std::shared_ptr<const app::OrderFlow::Pick> pick = base::latest(of.pick);

  // ==========================================================================
  // 期望态检测 → 请求 (gen++ 即"停止消费旧代", 发布追上后自动恢复渲染)
  // ==========================================================================

  // 主库 = 选中列所在的唯一库 (无选中 = all Bar): 图1 VWAP / 候选轴; 选中跨库 → 不画, 提示重选
  LibMask picked_libs = 0;
  for (const ColRef &c : sel.picked)
    picked_libs |= lib_bit(c.lib);
  if (lib_popcount(picked_libs) > 1) {
    std::string names;
    for (const LibId l : lib_ids())
      if (picked_libs & lib_bit(l))
        names += (names.empty() ? "" : " / ") + store::lib_name(l);
    ImGui::TextColored(kit::theme::kWarn, "选中特征跨多个库 (%s), 请在 Table 页只选一个库的特征", names.c_str());
    return;
  }
  // 主库变了 = SecKey / PickKey 变了 → 图1 / Pick 自然重发
  const LibId main_lib = picked_libs ? lib_first(picked_libs) : kAllBar;

  // 两图同一组选中列 (跨层跨档), 各截到图的网格 (图2 = L_1min, 图1 = L_sec; 细于网格的列不进), 各点尾部对齐.
  // 图2 日轴 = 库集 (all Bar 日 K 底图 + overlay 各库) 落盘日的并集: 库集变了 = 日轴变了 → worker 重扫 (同一判据)
  const std::vector<ColRef> min_features = collect_features(sel, L_1min), sec_features = collect_features(sel, L_sec);
  LibMask min_libs = lib_bit(kAllBar);
  for (const ColRef &c : min_features)
    min_libs |= lib_bit(c.lib);
  const bool repool = !ui.min.want.key || ui.min.want.key->libs != min_libs;
  if (ui.min.want.set({ui.asset, min_features, min_libs})) {
    ui.min.fit_days = SIZE_MAX; // 换代: 重置轴管理
    // dates 会被重扫 (或首次建) → 期间不可读; 粘到新代落定 (重扫请求可能被后一请求覆盖, 粘住才不漏)
    ui.min.rescan |= repool || ui.min.x_max <= 0.0;
    service.request(ui.min.want.gen, *ui.min.want.key);
  }

  // Min 发布状态 (anchor 默认值需要 dates)
  const bool min_ready = of.min.prefix(ui.min.want.gen).ready;
  if (min_ready && ui.min.rescan) {
    ui.min.rescan = false; // dates 已随新代落定
    // 锚点日须在新日轴上: 在 = 按新轴重定位, 不在 = 回默认锚点
    const auto &dates = of.min.dates;
    if (const size_t k = base::index(dates, ui.min.anchor_date); k < dates.size())
      ui.min.anchor_x = app::OrderFlow::Min::day_x(k);
    else
      ui.min.anchor_date = 0;
  }

  // 默认锚点 = 日轴上末个已编码日 (图1 / 深度图有逐笔可重放; 无已编码日 = 末日). 不取轴首: 无承接日, Pick 状态读不到
  if (!ui.min.anchor_date && min_ready && !of.min.dates.empty()) {
    const auto &dates = of.min.dates;
    const std::set<base::Ymd> &encoded = assets.orders.dates;
    const auto it = std::find_if(dates.rbegin(), dates.rend(), [&](base::Ymd d) { return encoded.contains(d); });
    const size_t d = it == dates.rend() ? dates.size() - 1 : static_cast<size_t>(dates.rend() - it) - 1;
    ui.min.anchor_x = app::OrderFlow::Min::day_x(d);
    ui.min.anchor_date = dates[d];
  }

  // 图1 / Pick 只取锚点日 (日轴重扫在途时不发: 锚点日待核对); 图1 特征 = 同一组选中列 (≥ L_sec)
  const bool anchored = ui.min.anchor_date && !ui.min.rescan;
  if (anchored && ui.sec.want.set({main_lib, ui.min.anchor_date, ui.asset, sec_features}))
    service.request(ui.sec.want.gen, *ui.sec.want.key);
  if (anchored && ui.pick.want.set({main_lib, ui.min.anchor_date}))
    service.request(ui.pick.want.gen, *ui.pick.want.key);

  // ==========================================================================
  // 候选: 资产表 → 显示序 / 板块 (资产数变才重建); (件代, 筛选版本, 显示序代) 变才重筛
  // ==========================================================================
  auto &pk = ui.pick;
  pk.roster.update(n_assets, [&](app::OrderFlow::Roster &r) { r.build(assets.items); });
  if (pick && pick->gen == pk.want.gen && pick->meta.size() == n_assets)
    pk.cands.update({pick->gen, pk.filter.epoch, pk.roster.gen}, [&](app::OrderFlow::Cands &c) { c.build(*pick, pk.roster.val, pk.filter); });

  // 初始资产: 候选里代码编号最小的 (默认筛选已排除退市/未上市; 仅首次自动选)
  const std::vector<size_t> &cands = pk.cands.val.idx;
  if (!ui.asset_chosen && !cands.empty()) {
    ui.asset = *std::min_element(cands.begin(), cands.end(), [&](size_t a, size_t b) { return assets.items[a].asset_code < assets.items[b].asset_code; });
    ui.asset_chosen = true;
  }

  // ==========================================================================
  // LAYOUT
  // ==========================================================================
  const float content_height = ImGui::GetContentRegionAvail().y;
  const float content_width = ImGui::GetContentRegionAvail().x;
  const float top_view_height = content_height * kTopViewRatio;
  const float bottom_view_height = content_height * (1.0f - kTopViewRatio) - 5.0f;
  const float chart_width = content_width - kDepthPanelWidth - 10.0f;

  // ==========================================================================
  // TOP: L_sec 秒级盘口 + 深度面板
  // ==========================================================================
  ImGui::BeginChild("TopSection", ImVec2(0, top_view_height), false);
  ImGui::BeginChild("SecChart", ImVec2(chart_width, -1), false);
  render_sec_plot(sel, pv, ui.sec, sec.get());
  ImGui::EndChild();

  ImGui::SameLine();
  // 无边框: 与 SecChart 同 padding, 两图 plot 区域上下像素级对齐
  ImGui::BeginChild("DepthPanel", ImVec2(kDepthPanelWidth, -1), false);
  if (sec && !sec->x.empty() && ui.sec.anchor != SIZE_MAX)
    render_depth_panel(ui.sec, *sec, sec->row_at(static_cast<double>(ui.sec.anchor)));
  else
    ImGui::TextDisabled("无 L_sec 数据");
  ImGui::EndChild();
  ImGui::EndChild(); // TopSection

  // ==========================================================================
  // BOTTOM: K线 + 控件
  // ==========================================================================
  kit::begin_panel("BottomSection", kit::Tone::Mid, ImVec2(0, bottom_view_height));

  render_asset_filter_bar(n_assets, ui.pick, pick.get());
  render_asset_slider(assets, ui, pick.get()); // 同行右侧 (筛选控件之后剩余宽度)
  render_heatmap_controls(ui.sec);
  render_event_controls(ui.min);
  render_status_bar(of, sec.get());

  const float min_height = ImGui::GetContentRegionAvail().y;
  render_min_plot(assets, events, sel, pv, ui.min, of.min, min_height);

  kit::end_panel(); // BottomSection
}

} // namespace features::gui
