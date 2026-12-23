#pragma once

#include "beta/engine/risk/Text.hpp"
#include "beta/gui/tab/TabRisk.hpp"
#include "beta/gui/widget/RiskBadge.hpp"
#include "data/engine/asset/Info.hpp"
#include "imgui.h"
#include "lib/base/text/Format.hpp"
#include "lib/base/time/Date.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <cassert>
#include <string>

namespace beta::gui::detail {

using risk::exit_name;
using risk::kCondCount;
using risk::kConds;
using risk::kH;
using risk::pct;
using risk::pct0;
using risk::plan_name;
using risk::release_name;
using risk::share;
using risk::term_name;

inline constexpr float kHeadFont = 0.85f; // 三张表的表头字号 / 正文

inline constexpr ImVec4 kNetCol = kit::theme::kAcc;
inline constexpr ImVec4 kOkCol = kit::theme::kOk, kLimitCol = kit::theme::kBad, kHaltCol = kit::theme::kWarn;
inline constexpr kit::HeadKey kRetKeys[] = {{"毛", kit::kDn}, {"净", kNetCol}, {"损", kLimitCol}}; // 收益列表头的图例: 毛面积 / 净线 / 损耗带
inline constexpr kit::HeadKey kFillKeys[] = {{"可", kOkCol}, {"封", kLimitCol}, {"停", kHaltCol}}; // 卖出列表头的图例: 占比柱三段

inline constexpr ImVec4 kTierCols[] = {kit::theme::kDim, kit::theme::kWarn, kit::theme::kRisk}; // 弱 → 中 → 强 (同风控标志)

inline const std::string &name_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.stocks.size() ? info.stocks[id].name : none;
}
inline const std::string &code_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.codes.size() ? info.codes[id] : none;
}

// 条件 cs 的净线 = 最优卖出方案的卖法那条 (无最优方案 = −1: 只画毛)
inline int net_line(const risk::CondStat &cs) { return cs.best < 0 ? -1 : risk::plan_line(cs.best); }

// 浏览器打开附件
inline void open_url(const std::string &url) {
  const auto open = ImGui::GetPlatformIO().Platform_OpenInShellFn;
  assert(open && "ImGui: 无 Platform_OpenInShellFn");
  open(ImGui::GetCurrentContext(), url.c_str());
}

// ---- 重叠 (条件名悬停 / CAR 头悬停同一份) ----
inline void overlap_rows(kit::Card &card, const risk::CondStat &cs) {
  card.row("独占", cs.trough < 0 ? base::strf("%u 件", cs.solo) : base::strf("%u 件 · %s 的毛超额中位 %s", cs.solo, term_name(cs.trough).c_str(), pct(cs.solo_med).c_str()));
  std::string ov;
  for (const auto &[o, n] : cs.overlap)
    ov += base::strf("%s%s %u", ov.empty() ? "" : " · ", kConds[o].name, n);
  card.row("共窗", ov.empty() ? std::string(base::kNa) : ov);
}

ImVec4 ret_col(float x);
void ret_text(float x);
ImVec2 spark_size();
void condition_terms(const risk::CondStat &cs, size_t c, int ret_col, int fill_col);
void event_terms(const risk::Path &w, int net_line, const risk::Event &x, const data::asset::Info &info);

void condition_sheet(TabRiskState &ui, const app::RiskResult &r);
void car_plot(TabRiskState &ui, const app::RiskResult &r, const ImVec2 &size);
void review_bar(TabRiskState &ui, const app::RiskResult &r);
void event_sheet(TabRiskState &ui, const app::RiskResult &r, const data::asset::Info &info);
void review_sheet(TabRiskState &ui, const app::RiskResult &r, const data::asset::Info &info);

} // namespace beta::gui::detail
