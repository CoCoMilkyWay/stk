#pragma once

// =============================================================================
// Search 的全部配置 (编译期常量; 目标见 Stat/Roll.hpp, 参数空间见 Space.hpp)
//   可搜持有期 = 本层落了标签的全部 (define/Label.hpp hold_ok), 不另设名单
// =============================================================================

#include <cassert>
#include <cmath>

namespace factor::search {

// ---- 预算 ----
// 力度 = 单槽采样点数 (Space【采样】; 唯一的预算量, 整数槽取整去重后可能更少): Factors 页拖动条定, agent eval_factor 取缺省.
//   R_d 序列前缀一致: 同一模板力度大的点集包含力度小的, 加力度只多评不换点
inline constexpr int kInit = 64;                    // 缺省力度
inline constexpr int kInitMin = 8, kInitMax = 4096; // 力度区间 (拖动条两端)
inline constexpr int kQtabRows = 1024;              // 阈值槽分位表的抽样行数 (整个作用域上均匀)

// P 个槽的采样点数 = 力度 · (1 + log2 P): 维数多点随之增, 按对数增长免得预算爆掉 (力度 64: 1 → 64, 2 → 128, 3 → 165, 5 → 213, 8 → 256)
inline int n_init(int P, int per) {
  assert(P >= 1 && per >= kInitMin && per <= kInitMax);
  return static_cast<int>(std::lround(per * (1.0 + std::log2(static_cast<double>(P)))));
}

} // namespace factor::search
