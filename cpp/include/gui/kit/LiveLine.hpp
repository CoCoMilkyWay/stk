#pragma once
// 一个日内特征库的一句话 (Beta / Alpha → Compute 库表的临时列 ⇄ Market 交易所表的日内特征库一节, 同一画法; 源 = features/live/LiveBoard.hpp):
//   色 = 红 不可实时 / 紫 在建 / 黄 有缺口或滞后超 kLagWarn / 绿; 悬停 = 详情
#include "gui/shell/Tasks.hpp" // StatusColor
#include "gui/kit/Tip.hpp"
#include "base/Date.hpp"
#include "features/live/LiveBoard.hpp"

#include "imgui.h"

#include <string>

namespace kit::Live {

inline shell::TaskStatus::Kind live_kind(const live_board::State &s, base::Local now) {
  using live_board::Phase;
  return s.phase == Phase::Off                                           ? shell::TaskStatus::Kind::Error
         : s.phase != Phase::Today                                       ? shell::TaskStatus::Kind::Busy
         : s.holes > 0 || live_board::lag(s, now) > live_board::kLagWarn ? shell::TaskStatus::Kind::Warn
                                                                         : shell::TaskStatus::Kind::Ready;
}

// lead = 行首的名 (空 = 只写一句话); tight = 窄格只写一字签 (Compute 库表, 不撑宽表格; 色照一句话)
inline void live_line(LibId l, const live_board::State &s, const std::string &lead = {}, bool tight = false) {
  const base::Local now = base::local_now();
  ImGui::BeginGroup();
  if (!lead.empty()) {
    ImGui::TextDisabled("%s", lead.c_str());
    ImGui::SameLine(0, 4);
  }
  ImGui::TextColored(shell::StatusColor(live_kind(s, now)), "%s", (tight ? live_board::tag(s) : live_board::brief(s, now)).c_str());
  ImGui::EndGroup();
  if (ImGui::IsItemHovered())
    tip("%s", live_board::detail(l, s, now).c_str());
}

} // namespace kit::Live
