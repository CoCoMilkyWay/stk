// Features 页公共 UI 件: 作用域条 (Table / NodeTime 页顶) + 流式分析 (Distribution / Transform / Correlation / Table 页预览) 的展示件
// 对仗 app/features/Analysis.hpp: 状态面 (Published) / 值账目 (Integrity) / autofit 记账的展示都只有这一份
#pragma once

#include "app/features/Analysis.hpp"
#include "base/Progress.hpp"
#include "features/store/FeatureLevels.hpp" // ColRef

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

struct ImVec4;
namespace state {
struct SharedData;
}

namespace features::gui {

// ---- 作用域条 (Table / NodeTime 页顶): 池 × 档 = 库, 层 = 视图; Features 自持, 不与 Alpha 同步; 池下拉可拖动调池表序 ----
void RenderScope(state::SharedData &data);

// ---- 状态面 (阶段名/颜色走 gui/shell/Tasks.hpp TextPhase) ----
// Row: Recompute | Cancel | Status: xxx (unit done/total); 输入齐 (can_compute) 且不忙才可 Recompute.
// 返回值: 1 = Recompute 按下, -1 = Cancel 按下, 0 = 无 (三个流式分析页同一行, 页面自己的主语接在其后)
int RenderStreamControl(const base::Progress &st, bool can_compute, const char *unit);
// 列名 + (库 层): "code  (lib level)" (列可跨库跨层)
std::string ColLabel(const state::SharedData &data, const ColRef &c);

// ---- 粘滞 autofit (N 张图各自记账): 数据变了 (epoch 变) 即 arm, 该图有数据且 BeginPlot 成功那帧才消费 ----
// run 起手只 +epoch 不填数据 (首次构建槽表全空), 子窗被裁剪时 BeginPlot 失败会静默丢掉 SetNextAxesToFit:
// 按帧清都会漏. epoch 跨构建单调, 换输入时 run 起手发布哪怕发生在两帧之间也不会被看成"没变"
template <size_t N>
struct AutoFit {
  std::array<bool, N> armed{};
  uint64_t epoch = 0;

  // 帧首: epoch 变了 (或 also) → 全部 arm
  void watch(const base::Progress &p, bool also = false) {
    const uint64_t e = p.epoch.load(std::memory_order_acquire);
    if (e != epoch || also)
      armed.fill(true);
    epoch = e;
  }
  void arm(size_t i) { armed[i] = true; }
  bool want(size_t i, bool has_data) const { return armed[i] && has_data; }
  void done(size_t i) { armed[i] = false; }
};

// ---- 值账目 ----
// 着色阈值 (Distribution 完整性条 与 Table 页账目列 共用)
ImVec4 GetMinMaxColor(float val);    // |val| > 100 红
ImVec4 GetZeroPctColor(float pct);   // ≥10% 红, ≥5% 黄
ImVec4 GetNanInfPctColor(float pct); // ≥1% 红, >0 黄
// 一行账目: Zero/NaN/±Inf (计数 + 着色百分比) + Min/Max
void RenderIntegrity(const Integrity &it);

// ---- 绘图 ----
// 高亮线 (焦点/hover 置顶): 白描边 + cyan
void PlotHighlightLine(const float *x, const float *y, size_t n);
template <class Pdf>
void PlotHighlightLine(const Pdf &p) { PlotHighlightLine(p.x.data(), p.y.data(), p.n_pts); }

} // namespace features::gui
