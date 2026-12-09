#pragma once
// 一个日内特征库的一句话 (Beta / Alpha → Compute 库表的临时列 ⇄ Market 交易所表的日内特征库一节, 同一画法; 源 = worker/live/LiveBoard.hpp):
//   色 = 红 不可实时 / 紫 在建 / 黄 有缺口或滞后超 kLagWarn / 绿; 悬停 = 详情
#include "gui/Tasks.hpp" // StatusColor
#include "gui/util/Tip.hpp"
#include "misc/date.hpp"
#include "worker/live/LiveBoard.hpp"

#include "imgui.h"

#include <string>

namespace GUI::Live {

inline TaskStatus::Kind live_kind(const live_board::State &s, misc::Local now) {
  using live_board::Phase;
  return s.phase == Phase::Off                                           ? TaskStatus::Kind::Error
         : s.phase != Phase::Today                                       ? TaskStatus::Kind::Busy
         : s.holes > 0 || live_board::lag(s, now) > live_board::kLagWarn ? TaskStatus::Kind::Warn
                                                                         : TaskStatus::Kind::Ready;
}

// lead = 行首的名 (空 = 只写一句话); tight = 窄格只写一字签 (Compute 库表, 不撑宽表格; 色照一句话)
inline void live_line(LibId l, const live_board::State &s, const std::string &lead = {}, bool tight = false) {
  const misc::Local now = misc::local_now();
  ImGui::BeginGroup();
  if (!lead.empty()) {
    ImGui::TextDisabled("%s", lead.c_str());
    ImGui::SameLine(0, 4);
  }
  ImGui::TextColored(StatusColor(live_kind(s, now)), "%s", (tight ? live_board::tag(s) : live_board::brief(s, now)).c_str());
  ImGui::EndGroup();
  if (ImGui::IsItemHovered())
    tip("%s", live_board::detail(l, s, now).c_str());
}

} // namespace GUI::Live
