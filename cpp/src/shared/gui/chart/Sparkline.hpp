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
bool spark_visible(ImVec2 size);
bool spark_hover(ImVec2 size);

// 迷你折线: 当前光标处画 size 大小的 polyline (x/y 各自按数据范围归一化, 铺满格子),
// 返回是否 hover (spark_hover). neg_color 非空 → 以 x = 0 为界两色 (左 neg_color, 右 color),
// 同一条 polyline 用裁剪矩形分段, 不切数组.
// pt_colors 非空 ([n]) → 逐段渐变色 (段色 = 起点色), 覆盖 color/neg_color.
// x_domain / y_domain 非空 ([2] = {lo, hi}) → 该轴按固定域归一化 (不铺满, 全表同尺可比);
// 点先夹到域内再画 (域外值贴边, 不穿到邻行)
bool sparkline(const float *xs, const float *ys, int n, ImVec2 size,
               const ImVec4 &color, const ImVec4 *neg_color = nullptr,
               const ImU32 *pt_colors = nullptr, const float *x_domain = nullptr,
               const float *y_domain = nullptr);

// 同一条线在固定列宽下的相对像素列。缩放与悬停仍读原点。
struct SparkBins {
  struct Col {
    int c;
    double lo, hi, last;
    bool gap, gray;
  };
  std::vector<Col> cols;
  double peak = 0;
  void build(std::span<const double> xs, std::span<const double> ys, std::span<const uint8_t> gray, double x0, double x1, float width);
};

// 迷你 0 轴线 (行情各表走势列): 当前光标处 size 大小, 只画不占交互项 (spark_hover); x 按固定域 [x0, x1] 归一化,
//   y 以 0 居中上下对称 (按 max|y| 缩放); 0 上 pos_color / 下 neg_color (以 0 轴裁剪分两段), NaN 断开;
//   点多于像素列时按列聚合 (不逐点连: 列内高频震荡会糊成一片竖线, 看不出价位): 列内极值 = 淡色竖条 (振幅),
//   列内末点连成实线 (价位); 0 轴与分隔线 (seps 各 x, 如日界) 淡画. 光标前进 size.
//   bins 中的未开市段灰色画, 不按涨跌着色.
//   base [日] (空 = 全段以 0 为界) = 各日 (seps 切开的段) 红绿的分界值: 每日以当天开盘处为界 (淡横线标出), 高于红 / 低于绿.
//   悬停 → 鼠标处最近的可算点画淡竖线, 返回其下标 (调用方出提示); 否则 −1
int sparkzero(std::span<const double> xs, std::span<const double> ys, double x0, double x1, std::span<const double> seps, ImVec2 size,
              const SparkBins &bins, std::span<const double> base = {}, const ImVec4 &pos_color = kit::kUp,
              const ImVec4 &neg_color = kit::kDn);

// 迷你区间柱: 横轴 [lo, hi], 第 i 根占 [x0[i], x1[i]) (至少 1 px), 以格中线为 0, 按 max|y| 缩放到半格高; NaN 不画;
// y > 0 向上 pos_color, y < 0 向下 neg_color, 第 mark 根 (≥ 0) 改用 mark_color. 返回是否 hover (spark_hover)
bool sparkspans(const double *x0, const double *x1, const float *ys, int n, double lo, double hi, ImVec2 size, const ImVec4 &pos_color,
                const ImVec4 &neg_color, int mark = -1, const ImVec4 &mark_color = {});

// 迷你上下柱: 当前光标处画 size 大小的 n 根柱 (等宽, 自左而右), 以格中线为 0, 按 max|y| 缩放到半格高;
// y > 0 向上 pos_color, y < 0 向下 neg_color. 返回是否 hover (spark_hover)
bool sparkbars(const float *ys, int n, ImVec2 size, const ImVec4 &pos_color, const ImVec4 &neg_color);

} // namespace kit
