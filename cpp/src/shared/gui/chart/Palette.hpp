#pragma once

// 图表与表格的数据色 (各页同一份; 界面色见 Theme.hpp): 涨跌色 (涨红 / 跌绿 / 平灰) · 强调色 · 光标色 · 参照线色 · 名次色 (好绿 → 差红, 表格只铺两头; 截面名次 rank_by 在 Sheet.hpp)
//   · 行色环 (OKLCH; 系列色 ring = 环上均分, ImPlot 缺省色表同取它)

#include "imgui.h"

#include <algorithm>
#include <cmath>

namespace kit {

// 涨跌色: 涨红 / 跌绿 / 平灰
inline constexpr ImVec4 kUp(0.945f, 0.298f, 0.298f, 1.f), kDn(0.416f, 0.600f, 0.333f, 1.f), kFlat(0.80f, 0.80f, 0.80f, 1.f);
inline ImVec4 tint(double v, double ref) { return v > ref ? kUp : v < ref ? kDn
                                                                          : kFlat; }

inline constexpr ImVec4 kStratCol(1.0f, 0.55f, 0.15f, 1.0f); // 强调 (策略线 / 新选)
inline constexpr ImVec4 kCursor(1.0f, 0.5f, 0.0f, 1.0f);     // 光标 / 锚线 (可拖竖线 + 其标注; 光标所在段的淡底 = 其 kCursorBandA)
inline constexpr float kCursorBandA = 0.11f;
inline constexpr ImVec4 kRefLine(0.6f, 0.6f, 0.6f, 0.8f); // 参照线 (零线 / 基准 / 噪声底, 1 px)

// 好 → 差色: u ∈ [0, 1] (0 = 最便宜 / 名次最好 绿 → 1 = 最贵 / 最差 红) 按色相渐变 (VAL band / 各右表名次底色同一份)
ImVec4 band_col(double u, float a);
// 表格名次底色 (各表同一口径): 只铺两头 (名次 u 在最好 / 最差 kRankTail 内), 中间留空, 一眼看到两端; alpha = kRankA (格里的字仍读得清)
inline constexpr float kRankA = 0.30f;
inline constexpr double kRankTail = 0.2;
inline bool rank_tail(double u) { return u <= kRankTail || u >= 1.0 - kRankTail; }

// OKLCH (感知均匀: 同 L / C 的色环上两色的感知距离 = OKLab 弦长, 小角度 ∝ 色相差) → sRGB; 分量截到 [0, 1] 只吸收舍入
ImVec4 oklch(float L, float C, float hue);
inline constexpr float kRowL = 0.75f, kRowC = 0.125f; // 行色的 OKLCH 亮度 / 艳度: 该亮度下整环都在 sRGB 色域内的艳度上限附近 (环不被截变形)
// 系列色: 第 i 条线 = 行色环上按黄金角步进的一点 (起于暖橙; 前几条彼此最远, 条数不限也不重色)
ImVec4 ring(int i);

} // namespace kit
