#pragma once

// 主题色板 (界面的色只此一份; 图表与表格的数据色见 Palette.hpp): Gui.cpp 的 apply_theme 据它设 ImGui / ImPlot 的样式, 小件 (Widget.hpp) 与悬停卡 (Tip.hpp) 同取这里
//   底 · 三级面板 (深 → 浅 = 外层 → 内层) · 线 · 文字四级 (亮 / 正文 / 次要 / 淡) · 色块上的字 · 选中 · 状态色 (好 / 提醒 / 坏 / 进行中) · 风控标志色 · 点睛色

#include "imgui.h"

namespace kit::theme {

constexpr ImVec4 rgb(unsigned hex, float a = 1.f) {
  return ImVec4(static_cast<float>((hex >> 16) & 0xff) / 255.f, static_cast<float>((hex >> 8) & 0xff) / 255.f, static_cast<float>(hex & 0xff) / 255.f, a);
}
// 同色换透明度 (淡底 / 淡线)
constexpr ImVec4 fade(const ImVec4 &c, float a) { return ImVec4(c.x, c.y, c.z, a); }

inline constexpr ImVec4 kBg = rgb(0x101216);                                                                     // 窗口底
inline constexpr ImVec4 kPanel[3] = {rgb(0x0c0e12), rgb(0x14171d), rgb(0x1b1e25)};                               // 面板 [深 / 中 / 浅] (深 = 左栏)
inline constexpr ImVec4 kPopup = rgb(0x171a21, 0.98f);                                                           // 悬停卡 / 弹出 / 图例
inline constexpr ImVec4 kFrame = rgb(0x1c2028), kFrameHi = rgb(0x252a35), kFrameOn = rgb(0x2e3544);              // 控件底 [常 / 悬停 / 按下]
inline constexpr ImVec4 kLine = rgb(0x262a33);                                                                   // 边 / 分隔
inline constexpr ImVec4 kLineFaint(1.f, 1.f, 1.f, 0.06f);                                                        // 表格横线 / 面板边
inline constexpr ImVec4 kHi = rgb(0xeceef2), kText = rgb(0xc8ccd4), kSub = rgb(0x9aa1ad), kDim = rgb(0x6b7280);  // 文字 [亮 / 正文 / 次要 / 淡]
inline constexpr ImVec4 kInk = rgb(0x14161a);                                                                    // 色块上的字 (实底标签 / 进度块)
inline constexpr ImVec4 kSel = rgb(0x22304a);                                                                    // 选中底
inline constexpr ImVec4 kHover(1.f, 1.f, 1.f, 0.05f), kPress(1.f, 1.f, 1.f, 0.09f);                              // 悬停 / 按下的薄底
inline constexpr ImVec4 kGrab = rgb(0x5a8dee);                                                                   // 滑杆 / 勾选 / 框选
inline constexpr ImVec4 kOk = rgb(0x3fb950), kWarn = rgb(0xe8a33a), kBad = rgb(0xf0605a), kBusy = rgb(0xa77bf3); // 状态色 [好 / 提醒 / 坏 / 进行中]
inline constexpr ImVec4 kRisk = rgb(0xe0479e);                                                                   // 风控标志 (强): 品红, 与涨跌红绿 / 状态色都不撞
inline constexpr ImVec4 kAcc = rgb(0x3fc1d9);                                                                    // 点睛色 (节标题 / 段名 / 选中行左缘竖条 / 主按钮)

} // namespace kit::theme
