#pragma once

namespace rule {

// 收益步的两件 (全仓一式): 一资产的参考价链 RefPrice (分母) ⇄ 等权基准一步 BenchStep (截面均值)
//   RefPrice: 日首换成前收 (已除权; 无 → 沿用前日末价), 其后每根有价的收盘接上; 日首的复权一步 = 换前的参考价 / 前收
//     Inspect K 线流 (后复权乘子 + 池等权逐行指数的分母) / Agent 例图的后复权价线 同用
//   BenchStep: 门控过 (池内 ∧ 有成交) 且两价皆正的资产 c / b − 1 的等权均值 = 逐步再平衡的等权指数一步; 无成员 → 0 (指数持平)
//     逐行: Inspect K 线超额 (KlineService 池等权指数) / Agent view 超额步长 (block_excess_steps) 同用
//     逐日: fund::Panel 市场 / 行业收益 (build_market 的 m_T: 活跃当日有成交者, 块序归约) 同式
struct RefPrice {
  double ref = 0.0; // 下一根收益的分母 (0 = 尚无)
  // 日首: 前收 pre (> 0 才换); 返回当日的复权一步 (换前的参考价 / 前收; 缺一 → 1)
  double day(double pre) {
    const double k = pre > 0.0 && ref > 0.0 ? ref / pre : 1.0;
    if (pre > 0.0)
      ref = pre;
    return k;
  }
  // 一根收盘 c: 返回其收益步的分母 (此前的参考价; 0 = 尚无), c > 0 即接上
  double take(double c) {
    const double b = ref;
    if (c > 0.0)
      ref = c;
    return b;
  }
};

struct BenchStep {
  double s = 0.0;
  int n = 0;
  void add(double c, double b) {
    if (c > 0.0 && b > 0.0)
      s += c / b - 1.0, ++n;
  }
  double ret() const { return n ? s / n : 0.0; }
};

} // namespace rule
