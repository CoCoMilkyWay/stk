#pragma once

// 主题色板 (各页同一套): Gui.cpp 的 ApplyTheme 据它设 ImGui / ImPlot 的样式, 小件 (Kit.hpp) 与悬停卡 (Tip.hpp) 同取这里
//   底 · 三级面板 (深 → 浅 = 外层 → 内层) · 线 · 文字四级 (亮 / 正文 / 次要 / 淡) · 选中 · 状态色 (好 / 提醒 / 坏 / 进行中) · 点睛色

#include "imgui.h"

namespace kit::theme {

constexpr ImVec4 rgb(unsigned hex, float a = 1.f) {
  return ImVec4(static_cast<float>((hex >> 16) & 0xff) / 255.f, static_cast<float>((hex >> 8) & 0xff) / 255.f, static_cast<float>(hex & 0xff) / 255.f, a);
}

inline constexpr ImVec4 kBg = rgb(0x101216);                                                                    // 窗口底
inline constexpr ImVec4 kPanel[3] = {rgb(0x0e1014), rgb(0x14171d), rgb(0x1b1e25)};                              // 面板 [深 / 中 / 浅]
inline constexpr ImVec4 kPopup = rgb(0x15181e, 0.97f);                                                          // 悬停卡 / 弹出
inline constexpr ImVec4 kFrame = rgb(0x1c2028), kFrameHi = rgb(0x242a35), kFrameOn = rgb(0x2c3342);             // 控件底 [常 / 悬停 / 按下]
inline constexpr ImVec4 kLine = rgb(0x262a33);                                                                  // 边 / 分隔
inline constexpr ImVec4 kLineFaint(1.f, 1.f, 1.f, 0.06f);                                                       // 表格横线 / 面板边
inline constexpr ImVec4 kHi = rgb(0xeceef2), kText = rgb(0xc8ccd4), kSub = rgb(0x9aa1ad), kDim = rgb(0x6b7280); // 文字 [亮 / 正文 / 次要 / 淡]
inline constexpr ImVec4 kSel = rgb(0x22304a);                                                                   // 选中底
inline constexpr ImVec4 kHover(1.f, 1.f, 1.f, 0.05f), kPress(1.f, 1.f, 1.f, 0.09f);                             // 悬停 / 按下的薄底
inline constexpr ImVec4 kGrab = rgb(0x5a8dee);
inline constexpr ImVec4 kOk = rgb(0x3fb950), kWarn = rgb(0xe8a33a), kBad = rgb(0xf0605a), kBusy = rgb(0xa77bf3); // 状态色 [好 / 提醒 / 坏 / 进行中]
inline constexpr ImVec4 kAcc = rgb(0x3fc1d9);                                                                    // 点睛色 (选中行左缘竖条)                                                                  // 滑杆 / 勾选

} // namespace kit::theme
