// 风控标志: 标的前 / 条件表里的一枚小牌 (Risk 条件表 · Board · NAV 同一份), 读的是条件的统计 (beta/risk/Study.hpp CondStat), 不是来源
//   色与形 = 强度: 强 = 品红实底 + 深色字 / 中 = 琥珀描边 / 弱 = 灰描边 (实底 ⇄ 描边是形状上的区分; 品红不撞涨跌的红绿与状态色)
//   字 = 该怎么卖 (次日 · 最优卖出 · 预期卖出 合成一字): 封 = 次日危险 (次日可卖率 < 60%, 多半卖不掉) / 跑 = 最优卖出在 T+1 (当即走) /
//     等 = 最优卖出在 T+2 之后 (急跌后有回抽, 等等再卖) / 观 = 强度弱, 无卖出方案
//   时长不上牌: 标的上自事件起挂到风险解除 (CondStat::release; 期限末仍未解除 = 挂满 T+kMaxDays, 由其后的风控事件接力), 强度弱的不挂
//   标的上多件同时挂着: 只画最强的一件 (同档取最近的), 其后 +N = 另有的件数
//   life = 距解除的剩余交易日 / 解除期: 越近解除越淡, 不低于 kBadgeMinAlpha
#pragma once

#include "beta/risk/Study.hpp" // CondStat / Strength / plan_day
#include "imgui.h"
#include "lib/kit/theme/Theme.hpp"

#include <cassert>
#include <cfloat>
#include <cstdint>
#include <iterator>

namespace beta::gui {

enum class Act : int8_t { Watch, // 观
                          Wait,  // 等
                          Run,   // 跑
                          Seal,  // 封
                          Count };
inline constexpr const char *kActGlyphs[] = {"观", "等", "跑", "封"};
inline constexpr const char *kActNames[] = {"强度弱, 无卖出方案", "最优卖出在 T+2 之后, 等等再卖", "最优卖出在 T+1, 当即走", "次日危险, 多半卖不掉"};
static_assert(std::size(kActGlyphs) == static_cast<size_t>(Act::Count) && std::size(kActNames) == static_cast<size_t>(Act::Count));

struct Badge {
  risk::Strength tier = risk::kWeak;
  Act act = Act::Watch;
};
inline Badge badge_of(const risk::CondStat &cs) {
  return {.tier = cs.strength, .act = cs.severe ? Act::Seal : cs.best < 0                ? Act::Watch
                                                          : risk::plan_day(cs.best) <= 1 ? Act::Run
                                                                                         : Act::Wait};
}

inline constexpr float kBadgeMinAlpha = 0.45f; // 临近解除的不透明度
inline constexpr float kBadgeGlyph = 0.78f;    // 字号 / 行高 (牌内留边)

inline ImVec4 badge_color(risk::Strength tier) { return tier == risk::kStrong ? kit::theme::kRisk : tier == risk::kMidStrength ? kit::theme::kWarn
                                                                                                                               : kit::theme::kDim; }

// 在光标处画一枚 (一字高的方, 其后 +N), 推进光标; 整枚是一个 item (画完 IsItemHovered = 悬停整枚)
inline void risk_badge(const Badge &b, float life = 1.0f, int more = 0) {
  assert(life >= 0.0f && life <= 1.0f && more >= 0);
  ImGui::BeginGroup();
  const float h = ImGui::GetTextLineHeight(), a = kBadgeMinAlpha + (1.0f - kBadgeMinAlpha) * life;
  const ImVec2 p0 = ImGui::GetCursorScreenPos(), p1(p0.x + h, p0.y + h);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const ImVec4 c = badge_color(b.tier);
  const bool solid = b.tier == risk::kStrong;
  const float r = h * 0.22f;
  if (solid)
    dl->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::fade(c, a)), r);
  else
    dl->AddRect(ImVec2(p0.x + 0.5f, p0.y + 0.5f), ImVec2(p1.x - 0.5f, p1.y - 0.5f), ImGui::GetColorU32(kit::theme::fade(c, a)), r, 0, 1.5f);
  const char *g = kActGlyphs[static_cast<size_t>(b.act)];
  const float fs = ImGui::GetFontSize() * kBadgeGlyph;
  const ImVec2 gs = ImGui::GetFont()->CalcTextSizeA(fs, FLT_MAX, 0.0f, g);
  dl->AddText(ImGui::GetFont(), fs, ImVec2(p0.x + 0.5f * (h - gs.x), p0.y + 0.5f * (h - gs.y)), ImGui::GetColorU32(kit::theme::fade(solid ? kit::theme::kInk : c, a)), g);
  ImGui::Dummy(ImVec2(h, h));
  if (more > 0) {
    ImGui::SameLine(0, 2.0f);
    ImGui::TextColored(kit::theme::fade(c, a), "+%d", more);
  }
  ImGui::EndGroup();
}

} // namespace beta::gui
