#pragma once

// 吃单核 (成本模型的目标样本 / 实盘调仓与盘口的滑点同一份): 自对手盘首档起逐档吃 amount 元, 本档成交额 = min(余额, 价 × 量);
//   档 i 由 at(i, 价, 量) 给, 价或量 ≤ ε 的档跳过; 全簿吃完仍有余额 → 记 left, 不补. 参考价 (中间价 / 现价) 由调用方各自定
#include <algorithm>

namespace rule {

struct Swept {
  double price = 0; // 成交均价; 一股没吃到 = 0
  double left = 0;  // 吃剩的余额 (> ε = 盘口不够吃)
};

template <class At>
Swept sweep(int n, At &&at, double amount) {
  constexpr double eps = 1e-6;
  double cost = 0, sh = 0;
  for (int i = 0; i < n && amount > eps; ++i) {
    double p = 0, q = 0;
    at(i, p, q);
    if (p < eps || q < eps)
      continue;
    const double fill = std::min(amount, p * q);
    cost += fill;
    sh += fill / p;
    amount -= fill;
  }
  return {.price = sh > eps ? cost / sh : 0, .left = amount};
}

} // namespace rule
