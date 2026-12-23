#pragma once

// 分层对数累计图 (Alpha→Inspect 左上 / agent eval_factor 同一份) 及其公共件 (分层色 / 紧凑图例 / 可缩放视野 + 变了才贴合 / 空图占位):
//   一个持有期的分层 / LS 日收益 (Result.hpp kNavSet 线序) → derive_layers (前缀对数和 + 夏普 / 年换手) → roll_layers (按窗口折年)
//   → plot_layers (1×3 子图共 y 轴: 左 时序 + 可拖光标, 中 光标日截面柱, 右 光标日窗口内日收益分布); 各图细框, 刻度在图外小一号 (shared/gui/chart/Chart.hpp ThinPlot)

#include "alpha/engine/factors/model/Result.hpp"
#include "imgui.h"
#include "implot.h"
#include "lib/base/time/Date.hpp"

#include <initializer_list>
#include <vector>

namespace alpha::gui::layers {

// 线表: 簇 i 与 LS 线 i 同号 (簇 0 = 20 组, 簇 1 + j = 第 j 级尾部两端)
inline constexpr int kLayerLines = alpha::factors::kNavLayers;
inline constexpr int kLsLines = alpha::factors::kNavLs;

inline constexpr ImVec4 kColBottom(0.00f, 0.20f, 0.70f, 1.f), kColTop(0.85f, 0.15f, 0.10f, 1.f), kColLS(1.f, 1.f, 1.f, 1.f);
inline constexpr double kCursorPad = 0.02; // 时序图默认 x 视野右侧留白 (占全段): 默认末日光标不贴边
inline constexpr float kHiScale = 2.f;     // 图例 hover 高亮倍数 (同 ImPlot 线宽 ITEM_HIGHLIGHT_LINE_SCALE; 线以外的件自己乘)

// 分层色: t ∈ [0, 1] (0 = G1 深蓝, 0.5 = 中性灰, 1 = G20 深红); 线性底坡 + 两侧反向 tanh 台阶, 边上两组近全色, 往里渐淡到中心灰 (单调不翻色)
ImVec4 lerp_color(float t);
ImVec4 group_color(int k);

// 紧凑图例 (几张图 legend box 等大): 构造 push, 析构 pop, 包住 BeginPlot / EndPlot
struct CompactLegend {
  CompactLegend();
  ~CompactLegend();
};
// 可手动缩放的视野: 目标 [lo, hi] 变了才强设一次, 否则留着用户的缩放 / 平移; BeginPlot 后 Setup 阶段调
void follow_limits(ImAxis ax, double lo, double hi);
// 0 钉在正中的可缩放视野: 目标半宽 half 变了才强设 [−half, half]; 否则取用户缩放 / 平移 / 双击 fit 后的 max(|lo|, |hi|) 重新对称到 0.
// 经 SetupAxisLinks (ImPlot 在 EndPlot 回写交互后的范围), 不用 ImPlotCond_Always (会锁死交互). BeginPlot 后 Setup 阶段调
void follow_centered(ImAxis ax, double half);
// 图 title 的数据键 key 或图例显隐 (上帧各 item 的 Show; 隐藏项不参与 fit) 变了 → true (每张图一份记忆); BeginPlot 前调
bool plot_changed(const char *title, ImGuiID key);
// AutoFit 的可缩放替身: plot_changed → 下一张图对 axes 各 fit 一次; BeginPlot 前调
void fit_on_change(const char *title, ImGuiID key, std::initializer_list<ImAxis> axes);
void empty_plot(const char *title, const ImVec2 &size, const char *hint);

// 一条分层线在一个窗口内的日收益分布 (%): 分位 (P1 P5 P25 P50 P75 P95 P99) + 极值 + 矩; n = 0 → 窗内无日
inline constexpr int kBoxQn = 7;
struct LayerBox {
  int n = 0;
  float q[kBoxQn] = {};
  float lo = 0.f, hi = 0.f;                 // 窗内最低 / 最高
  float mean = 0.f, skew = 0.f, kurt = 0.f; // 总体矩; kurt = 超额峰度
};

struct LayerDerived {
  int days = 0;
  std::vector<base::Ymd> dates;                       // [days]
  std::vector<float> x_day;                           // [days + 1] 0..days (日末)
  std::vector<float> lay_ret[kLayerLines];            // [days] 日收益 (分布的样本)
  std::vector<double> lay_cum[kLayerLines];           // [days + 1] 前 c 日 Σ ln(1 + 日收益) (爆仓日起 NaN)
  std::vector<double> ls_cum[kLsLines];               // 同上
  int win = 0;                                        // lay_ann / ls_ann 现按的窗口 (交易日); 0 = 未铺
  std::vector<float> lay_ann[kLayerLines];            // [days + 1] ann_log(cum[c] − cum[max(0, c − win)], win) × 100 (复利年化)
  std::vector<float> ls_ann[kLsLines];                // 同上
  float ls_sharpe[kLsLines] = {};                     // 日收益年化 Sharpe
  float ls_turn[kLsLines] = {};                       // 年换手 (倍)
  float lay_lo[kLsLines] = {}, lay_hi[kLsLines] = {}; // 各簇 (按 win) 的 min / max (含 0)
  float ls_lo[kLsLines] = {}, ls_hi[kLsLines] = {};
  int box_day = -1, box_win = 0; // box 现按的光标日 / 窗口; −1 = 未算
  LayerBox box[kLayerLines];     // 光标日窗口 [max(0, 光标 − win), 光标) 内的日收益分布 (与截面柱同一区间)
};
// lay[i] / ls[i] = [dates.size()] 日收益 (已按权重方向), turn[i] = LS 线 i 的年换手
void derive_layers(LayerDerived &d, std::vector<base::Ymd> dates, const float *const *lay, const float *const *ls, const float *turn);
void roll_layers(LayerDerived &d, int win);                                            // win ∈ [1, days]; 变了才重铺
void plot_layers(LayerDerived &d, bool absolute, int &cursor_day, const ImVec2 &size); // 光标日 / 窗口变了才重算 box

} // namespace alpha::gui::layers
