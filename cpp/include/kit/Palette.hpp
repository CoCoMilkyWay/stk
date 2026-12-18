#pragma once

// 图表与表格的数据色 (各页同一份; 界面色见 Theme.hpp): 涨跌色 (涨红 / 跌绿 / 平灰) · 强调色 · 光标色 · 参照线色 · 名次色 (好绿 → 差红, 表格只铺两头) + 截面名次 rank_by
//   · 行色环 (OKLCH; 系列色 ring = 环上均分, ImPlot 缺省色表同取它)

#include "imgui.h"
#include "math/Rank.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <numbers>
#include <span>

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
inline ImVec4 band_col(double u, float a) {
  ImVec4 c(0.f, 0.f, 0.f, a);
  ImGui::ColorConvertHSVtoRGB(0.33f * static_cast<float>(1.0 - u), 0.8f, 0.9f, c.x, c.y, c.z);
  return c;
}
// 表格名次底色 (各表同一口径): 只铺两头 (名次 u 在最好 / 最差 kRankTail 内), 中间留空, 一眼看到两端; alpha = kRankA (格里的字仍读得清)
inline constexpr float kRankA = 0.30f;
inline constexpr double kRankTail = 0.2;
inline bool rank_tail(double u) { return u <= kRankTail || u >= 1.0 - kRankTail; }

// 截面名次 (各表的名次底色 / 截面色同一核): n 个值 x(i) 在有限值里排名 → put(i, u), u = 分位 rank::pct ∈ [0, 1] (0 = 最好, 即 band_col 的绿端;
//   并列取中, 只一个 = 0.5); good = +1 → x 高为好, −1 → x 低为好; 非有限的不排 (不 put)
template <class X, class Put>
void rank_by(size_t n, int good, const X &x, const Put &put) {
  math::rank::value_runs(n, [&](size_t i) { return -good * x(i); }, [&](std::span<const uint32_t> ids, int i, int j, int m) {
    for (const uint32_t k : ids)
      put(k, math::rank::pct<double>(i, j, m)); });
}

// OKLCH (感知均匀: 同 L / C 的色环上两色的感知距离 = OKLab 弦长, 小角度 ∝ 色相差) → sRGB; 分量截到 [0, 1] 只吸收舍入
inline ImVec4 oklch(float L, float C, float hue) {
  const float h = 2.0f * std::numbers::pi_v<float> * hue, a = C * std::cos(h), b = C * std::sin(h);
  const float l = std::pow(L + 0.3963377774f * a + 0.2158037573f * b, 3.0f), m = std::pow(L - 0.1055613458f * a - 0.0638541728f * b, 3.0f),
              s = std::pow(L - 0.0894841775f * a - 1.2914855480f * b, 3.0f);
  const auto gamma = [](float x) {
    x = std::clamp(x, 0.0f, 1.0f);
    return x <= 0.0031308f ? 12.92f * x : 1.055f * std::pow(x, 1.0f / 2.4f) - 0.055f;
  };
  return {gamma(4.0767416621f * l - 3.3077115913f * m + 0.2309699292f * s), gamma(-1.2684380046f * l + 2.6097574011f * m - 0.3413193965f * s),
          gamma(-0.0041960863f * l - 0.7034186147f * m + 1.7076147010f * s), 1.0f};
}
inline constexpr float kRowL = 0.75f, kRowC = 0.125f; // 行色的 OKLCH 亮度 / 艳度: 该亮度下整环都在 sRGB 色域内的艳度上限附近 (环不被截变形)
// 系列色: 第 i 条线 = 行色环上按黄金角步进的一点 (起于暖橙; 前几条彼此最远, 条数不限也不重色)
inline ImVec4 ring(int i) {
  constexpr float kStart = 0.15f, kGolden = 0.6180339887f;
  return oklch(kRowL, kRowC, std::fmod(kStart + kGolden * static_cast<float>(i), 1.0f));
}

} // namespace kit
