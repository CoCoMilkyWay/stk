// TabInspect — 内部件见 inspect/Common.hpp
#include "alpha/gui/tab/TabInspect.hpp"
#include "alpha/engine/factors/model/Table.hpp"

#include "alpha/gui/tab/inspect/Common.hpp"
#include "shared/gui/theme/Theme.hpp"

namespace alpha::gui {

using namespace detail;

namespace {

// 该行在当前作用域下的请求 key (与 make_inspect_req 产出的一致, 含钉住的调仓时刻 / 样本外); 锚点行 / 池 / 层换了先清钉住的
std::string request_key(const FactorRow &row, const FactorViewContext &ctx, TabInspectState &ui) {
  if (std::string of = row.key + "|" + row.expr + "|" + ctx.pool + "|" + factor_level(ctx.lv).name; of != ui.pin_of)
    ui.pin = {}, ui.pin_of = std::move(of);
  FactorRef f = factor_ref(row);
  f.at = ui.pin;
  return app::inspect_key(ctx.lv, ctx.pool, ctx.years, ui.oos && inspectable(row) ? app::oos_end(row) : 0, row.key, f);
}

} // namespace

std::optional<app::InspectAsk> auto_inspect(app::InspectService &isvc, const FactorView &v, TabInspectState &ui, const FactorViewContext &ctx) {
  const FactorRow *row = v.find(v.anchor);
  if (!row || !inspectable(*row) || !ctx.axis_ready || ctx.ft->y.holds.n == 0 || isvc.busy())
    return std::nullopt;
  const std::string key = request_key(*row, ctx, ui);
  if (ui.last_key == key) // 取消过 / 已发过的 key 不反复起 (Recompute 手动)
    return std::nullopt;
  if (const std::shared_ptr<const app::InspectResult> res = base::latest(isvc); res && res->key == key)
    return std::nullopt;
  ui.last_key = key;
  return alpha::app::InspectAsk{.row = *row, .pin = ui.pin, .oos = ui.oos};
}

std::optional<app::InspectAsk> render_tab_inspect(app::InspectService &isvc, app::KlineService &ksvc, FactorView &v, const FactorViewContext &ctx, TabInspectState &ui) {
  std::optional<app::InspectAsk> ask;
  // 左键 = 框选缩放 (K 线 / 分层图手动 zoom), 右键 = 平移 (对仗 OrderFlow); 全局, 但本页与 OrderFlow 同向, 不冲突
  ImPlot::MapInputReverse();
  // 顶部 2:1 两栏: 左 = 头信息 + 控件 + 作用域, 右 = 选定持有期的 stat 面板
  if (!ImGui::BeginTable("##inspect_top", 2, ImGuiTableFlags_SizingStretchProp))
    return ask;
  ImGui::TableSetupColumn("##head", ImGuiTableColumnFlags_WidthStretch, 2.f);
  ImGui::TableSetupColumn("##stat", ImGuiTableColumnFlags_WidthStretch, 1.f);
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextColored(kit::theme::kAcc, "因子");
  ImGui::SameLine();
  const FactorRow *sel = v.find(v.anchor);
  if (!sel) {
    if (v.anchor.empty())
      ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Muted), "(无) 在 Factors 页点一行高光");
    else
      ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s (重扫中 / 已不在)", v.anchor.c_str());
    ImGui::EndTable();
    return ask;
  }
  const std::shared_ptr<const app::InspectResult> snap = base::latest(isvc);          // 现结果快照 (持锁只拷指针, 之后无锁读)
  const app::InspectResult *res = snap && snap->error.empty() ? snap.get() : nullptr; // 可画的结果
  const FactorRow *shown = res ? v.find(res->row) : nullptr;
  const FactorRow &row = shown ? *shown : *sel;
  if (!factor_line(v, *sel, row)) {
    ImGui::EndTable();
    return ask;
  }
  const rule::HoldId cur_hold = controls(v, ui, res, ctx);
  const std::string key = request_key(*sel, ctx, ui);
  const int sel_hold = v.hold_idx;
  int k_sub = -1;
  if (res) {
    assert(res->n_hold() == ctx.ft->y.holds.n && "Inspect 与 FeatureTable 的标签组不一致");
    k_sub = derive(*res, sel_hold, ui, ksvc);
  }
  scope_row(isvc, ui, *sel, row, snap, key, ctx, ask);
  ImGui::TableNextColumn();
  if (res)
    hold_stat_panel(*res, res->by_hold[static_cast<size_t>(sel_hold)]);
  ImGui::EndTable();
  ImGui::Spacing();
  grid(ui, ksvc, res, row, k_sub, sel_hold, cur_hold, isvc.busy(), ctx);
  return ask;
}

} // namespace alpha::gui
