#pragma once

// 表格格内迷你图 (Features 预览 Dist / PSD 列, Factors 因子表 rIC / alpha 分布列 / 分层列, 行情各表走势列共用)

#include "imgui.h"
#include "shared/gui/chart/Palette.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <span>
#include <vector>

namespace kit {

inline float spark_width() { return ImGui::GetFontSize() * 6.0f; }                                            // 迷你图列宽 (6 字宽)
inline ImVec2 spark_tip_size() { return ImVec2(ImGui::GetFontSize() * 22.5f, ImGui::GetFontSize() * 12.5f); } // 悬停放大图 (格内迷你图的悬停卡)

// 迷你图占位: 当前光标处 size 大小, 不占交互项 (表格整行 Selectable 的选中 / 悬停高亮照旧); 光标前进 size.
//   返回是否悬停: 格本身 (行的跨全列项须 AllowOverlap) 或按格的矩形 (裁到当前裁剪区, 滚出可见区的不算)
// 迷你图一格的可见判定: 视野外行 (列宽贴合帧全行提交) 只占位 Dummy, 返回 false
inline bool spark_visible(ImVec2 size) {
  if (ImGui::IsRectVisible(size))
    return true;
  ImGui::Dummy(size);
  return false;
}
inline bool spark_hover(ImVec2 size) {
  const ImVec2 p0 = ImGui::GetCursorScreenPos(), p1(p0.x + size.x, p0.y + size.y);
  ImGui::Dummy(size);
  return ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenOverlapped) ||
         (ImGui::IsWindowHovered(ImGuiHoveredFlags_AllowWhenBlockedByActiveItem) && ImGui::IsMouseHoveringRect(p0, p1));
}

// 迷你折线: 当前光标处画 size 大小的 polyline (x/y 各自按数据范围归一化, 铺满格子),
// 返回是否 hover (spark_hover). neg_color 非空 → 以 x = 0 为界两色 (左 neg_color, 右 color),
// 同一条 polyline 用裁剪矩形分段, 不切数组.
// pt_colors 非空 ([n]) → 逐段渐变色 (段色 = 起点色), 覆盖 color/neg_color.
// x_domain / y_domain 非空 ([2] = {lo, hi}) → 该轴按固定域归一化 (不铺满, 全表同尺可比);
// 点先夹到域内再画 (域外值贴边, 不穿到邻行)
inline bool sparkline(const float *xs, const float *ys, int n, ImVec2 size,
                      const ImVec4 &color, const ImVec4 *neg_color = nullptr,
                      const ImU32 *pt_colors = nullptr, const float *x_domain = nullptr,
                      const float *y_domain = nullptr) {
  assert(n >= 2);
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const bool hovered = spark_hover(size);

  float ymin = ys[0], ymax = ys[0];
  if (y_domain) {
    ymin = y_domain[0];
    ymax = y_domain[1];
  } else {
    for (int i = 1; i < n; ++i) {
      ymin = std::min(ymin, ys[i]);
      ymax = std::max(ymax, ys[i]);
    }
  }
  const float xlo = x_domain ? x_domain[0] : xs[0];
  const float xr = (x_domain ? x_domain[1] : xs[n - 1]) - xlo;
  const float inv_x = xr > 0.0f ? 1.0f / xr : 0.0f;
  const float year = ymax - ymin;
  const float inv_y = year > 0.0f ? 1.0f / year : 0.0f;

  static std::vector<ImVec2> pts; // GUI 单线程, 帧内复用
  pts.resize(n);
  for (int i = 0; i < n; ++i) {
    const float u = std::clamp((xs[i] - xlo) * inv_x, 0.0f, 1.0f);
    const float v = year > 0.0f ? std::clamp((ys[i] - ymin) * inv_y, 0.0f, 1.0f) : 0.5f;
    pts[i] = ImVec2(p0.x + u * size.x, p0.y + (1.0f - v) * (size.y - 2.0f) + 1.0f);
  }

  ImDrawList *dl = ImGui::GetWindowDrawList();
  if (pt_colors) {
    for (int i = 0; i + 1 < n; ++i)
      dl->AddLine(pts[i], pts[i + 1], pt_colors[i], 1.0f);
  } else if (!neg_color) {
    dl->AddPolyline(pts.data(), n, ImGui::GetColorU32(color), 0, 1.0f);
  } else {
    const float xz = p0.x + std::clamp((0.0f - xlo) * inv_x, 0.0f, 1.0f) * size.x; // x = 0 的像素位
    dl->PushClipRect(ImVec2(p0.x, p0.y), ImVec2(xz, p0.y + size.y), true);
    dl->AddPolyline(pts.data(), n, ImGui::GetColorU32(*neg_color), 0, 1.0f);
    dl->PopClipRect();
    dl->PushClipRect(ImVec2(xz, p0.y), ImVec2(p0.x + size.x, p0.y + size.y), true);
    dl->AddPolyline(pts.data(), n, ImGui::GetColorU32(color), 0, 1.0f);
    dl->PopClipRect();
  }
  return hovered;
}

// 同一条线在固定列宽下的相对像素列。缩放与悬停仍读原点。
struct SparkBins {
  struct Col {
    int c;
    double lo, hi, last;
    bool gap, gray;
  };
  std::vector<Col> cols;
  double peak = 0;
  void build(std::span<const double> xs, std::span<const double> ys, std::span<const uint8_t> gray, double x0, double x1, float width) {
    assert(xs.size() == ys.size() && x1 > x0 && (gray.empty() || gray.size() == xs.size()));
    cols.clear();
    peak = 0;
    bool gap = false;
    for (size_t i = 0; i < xs.size(); ++i) {
      if (!std::isfinite(ys[i])) {
        gap = true;
        continue;
      }
      peak = std::max(peak, std::fabs(ys[i]));
      const int c = static_cast<int>(std::floor(static_cast<float>((xs[i] - x0) / (x1 - x0)) * width));
      const bool g = !gray.empty() && gray[i];
      if (!cols.empty() && cols.back().c == c && !gap && !g) {
        Col &k = cols.back();
        k.lo = std::min(k.lo, ys[i]), k.hi = std::max(k.hi, ys[i]), k.last = ys[i];
        continue;
      }
      cols.push_back({c, ys[i], ys[i], ys[i], gap, g && !gap && !cols.empty()});
      gap = false;
    }
  }
};

// 迷你 0 轴线 (行情各表走势列): 当前光标处 size 大小, 只画不占交互项 (spark_hover); x 按固定域 [x0, x1] 归一化,
//   y 以 0 居中上下对称 (按 max|y| 缩放); 0 上 pos_color / 下 neg_color (以 0 轴裁剪分两段), NaN 断开;
//   点多于像素列时按列聚合 (不逐点连: 列内高频震荡会糊成一片竖线, 看不出价位): 列内极值 = 淡色竖条 (振幅),
//   列内末点连成实线 (价位); 0 轴与分隔线 (seps 各 x, 如日界) 淡画. 光标前进 size.
//   bins 中的未开市段灰色画, 不按涨跌着色.
//   base [日] (空 = 全段以 0 为界) = 各日 (seps 切开的段) 红绿的分界值: 每日以当天开盘处为界 (淡横线标出), 高于红 / 低于绿.
//   悬停 → 鼠标处最近的可算点画淡竖线, 返回其下标 (调用方出提示); 否则 −1
inline int sparkzero(std::span<const double> xs, std::span<const double> ys, double x0, double x1, std::span<const double> seps, ImVec2 size,
                     const SparkBins &bins, std::span<const double> base = {}, const ImVec4 &pos_color = kit::kUp,
                     const ImVec4 &neg_color = kit::kDn) {
  assert(xs.size() == ys.size() && x1 > x0 && (base.empty() || base.size() == seps.size() + 1));
  const ImVec2 p0 = ImGui::GetCursorScreenPos(), p1(p0.x + size.x, p0.y + size.y);
  const bool hover = spark_hover(size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float mid = std::floor(p0.y + 0.5f * size.y) + 0.5f, half = 0.5f * size.y - 1.0f;
  const ImU32 faint = ImGui::GetColorU32(ImGuiCol_TextDisabled, 0.4f);
  const auto px = [&](double x) { return p0.x + static_cast<float>((x - x0) / (x1 - x0)) * size.x; };
  // 悬停的点: 鼠标 x 处左右最近的可算点; 画淡竖线
  const auto hit = [&]() -> int {
    if (!hover || xs.empty())
      return -1;
    const double at = x0 + (ImGui::GetMousePos().x - p0.x) / size.x * (x1 - x0);
    const size_t i = static_cast<size_t>(std::lower_bound(xs.begin(), xs.end(), at) - xs.begin());
    int best = -1;
    const auto take = [&](size_t j) {
      if (best < 0 || std::fabs(xs[j] - at) < std::fabs(xs[static_cast<size_t>(best)] - at))
        best = static_cast<int>(j);
    };
    for (size_t j = i; j < xs.size(); ++j)
      if (std::isfinite(ys[j])) {
        take(j);
        break;
      }
    for (size_t j = i; j-- > 0;)
      if (std::isfinite(ys[j])) {
        take(j);
        break;
      }
    if (best >= 0)
      dl->AddLine(ImVec2(px(xs[static_cast<size_t>(best)]), p0.y), ImVec2(px(xs[static_cast<size_t>(best)]), p1.y), ImGui::GetColorU32(ImGuiCol_Text, 0.5f));
    return best;
  };
  for (const double s : seps)
    dl->AddLine(ImVec2(px(s), p0.y), ImVec2(px(s), p1.y), faint);
  const double m = bins.peak;
  if (!(m > 0.0)) {
    dl->AddLine(ImVec2(p0.x, mid), ImVec2(p1.x, mid), faint);
    return hit();
  }
  const ImU32 up = ImGui::GetColorU32(pos_color), dn = ImGui::GetColorU32(neg_color);
  const ImU32 up_a = ImGui::GetColorU32(ImVec4(pos_color.x, pos_color.y, pos_color.z, pos_color.w * 0.35f));
  const ImU32 dn_a = ImGui::GetColorU32(ImVec4(neg_color.x, neg_color.y, neg_color.z, neg_color.w * 0.35f));
  const auto py = [&](double y) { return std::clamp(mid - static_cast<float>(y / m) * half, p0.y, p1.y); };
  // 红绿分界: 各日一段 [xa, xb) 一条分界线 (base 空 = 全段 0 轴); 分界线淡画
  struct Cut {
    float xa, xb, yb;
  };
  std::vector<Cut> cuts;
  for (size_t k = 0; k <= seps.size(); ++k) {
    const float xa = k ? px(seps[k - 1]) : p0.x, xb = k < seps.size() ? px(seps[k]) : p1.x;
    const float yb = base.empty() || !std::isfinite(base[k]) ? mid : py(base[k]);
    if (base.empty() && k > 0)
      cuts.back().xb = xb;
    else
      cuts.push_back({xa, xb, yb});
  }
  for (const Cut &c : cuts)
    dl->AddLine(ImVec2(c.xa, c.yb), ImVec2(c.xb, c.yb), faint);
  // 两色各画一遍 (各段分界线上 / 下各裁一半)
  const auto both = [&](const auto &draw) {
    for (const Cut &c : cuts) {
      dl->PushClipRect(ImVec2(c.xa, p0.y), ImVec2(c.xb, c.yb), true);
      draw(up, up_a);
      dl->PopClipRect();
      dl->PushClipRect(ImVec2(c.xa, c.yb), ImVec2(c.xb, p1.y), true);
      draw(dn, dn_a);
      dl->PopClipRect();
    }
  };
  // 一列: 像素列号 / 列内极值 / 末点; 相邻两列之间隔着 NaN → 断开 (gap); 自上一列到本列首点是未开市段 → 灰 (gray, 本列另起)
  using Col = SparkBins::Col;
  const auto &cols = bins.cols;
  static std::vector<ImVec2> pts;
  const auto left = [&](const Col &k) { return p0.x + static_cast<float>(k.c); };
  const auto at = [&](const Col &k) { return ImVec2(left(k) + 0.5f, py(k.last)); };
  both([&](ImU32 line, ImU32 band) {
    for (const Col &k : cols)
      if (py(k.hi) + 1.0f < py(k.lo))
        dl->AddRectFilled(ImVec2(left(k), py(k.hi)), ImVec2(left(k) + 1.0f, py(k.lo)), band);
    pts.clear();
    for (const Col &k : cols) {
      if ((k.gap || k.gray) && pts.size() >= 2)
        dl->AddPolyline(pts.data(), static_cast<int>(pts.size()), line, 0, 1.0f);
      if (k.gap || k.gray)
        pts.clear();
      pts.push_back(at(k));
    }
    if (pts.size() >= 2)
      dl->AddPolyline(pts.data(), static_cast<int>(pts.size()), line, 0, 1.0f);
  });
  const ImU32 shut = ImGui::GetColorU32(ImGuiCol_TextDisabled, 0.8f); // 未开市段
  for (size_t j = 1; j < cols.size(); ++j)
    if (cols[j].gray)
      dl->AddLine(at(cols[j - 1]), at(cols[j]), shut, 1.0f);
  return hit();
}

// 迷你区间柱: 横轴 [lo, hi], 第 i 根占 [x0[i], x1[i]) (至少 1 px), 以格中线为 0, 按 max|y| 缩放到半格高; NaN 不画;
// y > 0 向上 pos_color, y < 0 向下 neg_color, 第 mark 根 (≥ 0) 改用 mark_color. 返回是否 hover (spark_hover)
inline bool sparkspans(const double *x0, const double *x1, const float *ys, int n, double lo, double hi, ImVec2 size, const ImVec4 &pos_color,
                       const ImVec4 &neg_color, int mark = -1, const ImVec4 &mark_color = {}) {
  assert(n >= 1 && hi > lo);
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const bool hovered = spark_hover(size);
  float m = 0.0f;
  for (int i = 0; i < n; ++i)
    if (!std::isnan(ys[i]))
      m = std::max(m, std::fabs(ys[i]));
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float mid = p0.y + 0.5f * size.y, half = 0.5f * size.y - 1.0f;
  const auto px = [&](double x) { return p0.x + static_cast<float>((x - lo) / (hi - lo)) * size.x; };
  dl->AddLine(ImVec2(p0.x, mid), ImVec2(p0.x + size.x, mid), ImGui::GetColorU32(ImGuiCol_TextDisabled), 1.0f);
  const ImU32 up = ImGui::GetColorU32(pos_color), dn = ImGui::GetColorU32(neg_color), mk = ImGui::GetColorU32(mark_color);
  for (int i = 0; i < n && m > 0.0f; ++i) {
    if (std::isnan(ys[i]))
      continue;
    const float b = px(x1[i]), a = std::min(px(x0[i]), b - 1.0f), y = mid - ys[i] / m * half;
    dl->AddRectFilled(ImVec2(a, std::min(y, mid)), ImVec2(b, std::max(y, mid)), i == mark ? mk : ys[i] > 0.0f ? up
                                                                                                              : dn);
  }
  return hovered;
}

// 迷你上下柱: 当前光标处画 size 大小的 n 根柱 (等宽, 自左而右), 以格中线为 0, 按 max|y| 缩放到半格高;
// y > 0 向上 pos_color, y < 0 向下 neg_color. 返回是否 hover (spark_hover)
inline bool sparkbars(const float *ys, int n, ImVec2 size, const ImVec4 &pos_color, const ImVec4 &neg_color) {
  assert(n >= 1);
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const bool hovered = spark_hover(size);
  float m = 0.0f;
  for (int i = 0; i < n; ++i)
    m = std::max(m, std::fabs(ys[i]));
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float mid = p0.y + 0.5f * size.y, half = 0.5f * size.y - 1.0f, w = size.x / n;
  dl->AddLine(ImVec2(p0.x, mid), ImVec2(p0.x + size.x, mid), ImGui::GetColorU32(ImGuiCol_TextDisabled), 1.0f);
  const ImU32 up = ImGui::GetColorU32(pos_color), dn = ImGui::GetColorU32(neg_color);
  for (int i = 0; i < n && m > 0.0f; ++i) {
    const float x = p0.x + i * w, y = mid - ys[i] / m * half;
    dl->AddRectFilled(ImVec2(x + 0.5f, std::min(y, mid)), ImVec2(x + w - 0.5f, std::max(y, mid)), ys[i] > 0.0f ? up : dn);
  }
  return hovered;
}

} // namespace kit
