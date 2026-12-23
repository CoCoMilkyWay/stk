#include "live/gui/TabBoard.hpp"

#include "lib/kit/widget/Widget.hpp"
#include "live/gui/board/Common.hpp"

#include "imgui.h"

#include <cassert>
#include <set>
#include <string>

namespace live::gui {

using namespace detail;

void render_tab_board(state::SharedData &data, app::LiveHub &hub, market::app::MarketHub &quote, const beta::app::RiskHub &risk, TabBoardState &ui) {
  assert(hub.connected());
  if (hub.in().cfg.fee != data.cfg.fee) // 调仓试算的费率 = 系统配置 (同一份费率表)
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.fee = data.cfg.fee; });
  const app::BoardView &bv = hub.board();
  ui.held.update(hub.board_gen(), [&](auto &held) {
    held.clear();
    if (bv.frame)
      for (const live::board::Row &r : bv.frame->rows)
        held.insert(r.code);
  });
  const View v = view_of(hub);

  const float w = ImGui::GetContentRegionAvail().x;
  ImGui::BeginChild("##board_left", ImVec2(w * ui.split, 0), ImGuiChildFlags_None, ImGuiWindowFlags_HorizontalScrollbar);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kFontScale);
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(em * 0.4f, em * 0.15f));
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(em * 0.3f, em * 0.05f));
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(em * 0.3f, em * 0.08f));
  overview(hub, ui, v);
  groups(hub, ui, v);
  info_line(hub, ui.held.val);
  if (bv.frame)
    table(data, hub, risk, ui, v, *bv.frame, ui.armed && !hub.busy());
  journal(hub, hub.priv());
  ImGui::PopStyleVar(3);
  ImGui::PopFont();
  ImGui::EndChild();
  ImGui::SameLine();
  kit::begin_panel("##board_right", kit::Tone::Mid, ImVec2(0, ImGui::GetContentRegionAvail().y), 0, kit::kPanelPadTight);
  chart(data, quote, ui, hub.priv());
  kit::end_panel();
  confirm_run(hub, ui);
  confirm_repay(hub, ui);
}

} // namespace live::gui
