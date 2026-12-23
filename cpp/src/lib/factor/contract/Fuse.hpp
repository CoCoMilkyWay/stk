#pragma once

#include "lib/factor/contract/Param.hpp"

namespace factor {

// ---- 逐点链融合程序 (Dag 产出, CPU / GPU evaluator 执行; 只装定元 POINT × SELF 算子 (≤ 3 元), 每步结果过 mk 与单算子逐位同) ----
inline constexpr int kFuseIn = 8, kFuseLen = 16; // 外部输入 / 步数上限 (GPU 走 kernel 参数区)
struct FuseStep {
  int op = -1;     // OpTable 行序下标 (= expr::kOps 下标)
  int arg[3] = {}; // ≥ 0: 外部输入 arg; < 0: 第 ~arg 步的结果; 元数不到的槽不读
  Param p;
};
struct Fuse {
  int n = 0; // 步数 (0 = 非融合); 拓扑序, 末步 = 输出
  FuseStep s[kFuseLen];
};

} // namespace factor
