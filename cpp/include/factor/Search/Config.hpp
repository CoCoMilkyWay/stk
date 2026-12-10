#pragma once

// =============================================================================
// Search 的全部配置 (编译期常量; 目标见 Stat/Roll.hpp, 参数空间见 Space.hpp)
//   可搜持有期 = 本层落了标签的全部 (define/Label.hpp hold_ok), 不另设名单
// =============================================================================

#include <cassert>
#include <cmath>

namespace factor::search {

// ---- 预算 ----
inline constexpr int kInit = 64;       // 单槽采样点数 (Space【采样】; 唯一的预算量, 整数槽取整去重后可能更少)
inline constexpr int kQtabRows = 1024; // 阈值槽分位表的抽样行数 (整个作用域上均匀)

// P 个槽的采样点数 = kInit · (1 + log2 P): 维数多点随之增, 按对数增长免得预算爆掉 (1 → 64, 2 → 128, 3 → 165, 5 → 213, 8 → 256)
inline int n_init(int P) {
  assert(P >= 1);
  return static_cast<int>(std::lround(kInit * (1.0 + std::log2(static_cast<double>(P)))));
}

} // namespace factor::search
