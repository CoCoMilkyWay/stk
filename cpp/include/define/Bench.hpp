#pragma once

// 等权基准一步 (超额的分母, 全仓一式): 门控过 (池内 ∧ 有成交) 且两价皆正的资产 c / b − 1 的等权均值 = 逐步再平衡的等权指数一步; 无成员 → 0 (指数持平)
//   逐行: Inspect K 线超额 (KlineService 池等权指数) / Agent view 超额步长 (block_excess_steps) 同用
//   逐日: fund::Panel 市场 / 行业收益 (build_market 的 m_T: 活跃当日有成交者, 块序归约) 同式
struct BenchStep {
  double s = 0.0;
  int n = 0;
  void add(double c, double b) {
    if (c > 0.0 && b > 0.0)
      s += c / b - 1.0, ++n;
  }
  double ret() const { return n ? s / n : 0.0; }
};
