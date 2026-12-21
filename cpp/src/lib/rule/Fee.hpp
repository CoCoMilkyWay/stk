#pragma once

#include "lib/rule/Label.hpp" // AmtId

#include <algorithm>

namespace rule {

// 交易成本 = 量 × 率 (Fee) → 钱 (CostParts); 全仓唯一一式 Fee::side (一侧), 流水 TurnFlow 的 Fee::parts = 两侧之和 (因子换手 / 组合与篮子净线 / CTA 同用);
//   实盘调仓试算 / 账户日内回推只要税佣 (冲击取真实吃单, lib/rule/Sweep.hpp) = Fee::tax
//   成交两侧 Side (下标; Stat 账集流水 / 冲击平面 / 费率同一下标); 实盘的方向 ±1 经 live::side_of 映到它
//   税佣: 佣金双边 + 过户费双边 + 印花税卖出单边; 冲击: 金额段 a 的流水冲击和 = Σ 量 · 成本模型在价点的该侧冲击 (封顶 CostSpec::top; 账集 Book 逐格记),
//   价点卖不出 (封跌停) 的卖出量按封顶 top 计入各段 (另记 stuck 量); 不装冲击平面的账 (篮子 / 选池) 冲击字段恒 0
enum Side : int { kBuy = 0,
                  kSell = 1 };
inline constexpr int kSideCount = 2;

// 成本分项 (下标; CTA 净值图叠放序同此)
enum CostPart : int { kCostTax,
                      kCostStamp,
                      kCostImpact };
inline constexpr int kCostParts = 3;
struct CostParts {
  double v[kCostParts] = {};
  double sum() const { return v[kCostTax] + v[kCostStamp] + v[kCostImpact]; }
  CostParts &operator+=(const CostParts &o) {
    for (int k = 0; k < kCostParts; ++k)
      v[k] += o.v[k];
    return *this;
  }
};

// 两侧流水 (量; 可合并) = 一张字段表 (账线列 / 落盘 / 合并同一张): 两侧成交量 | 卖不出 (封跌停) 的卖出量 | 各金额段两侧的冲击和
enum FlowField : int { kFlowBuy,   // = kFlowBuy + kBuy
                       kFlowSell,  // = kFlowBuy + kSell
                       kFlowStuck, // 卖不出的量
                       kFlowImp }; // 金额段 a 侧 s 的冲击和 = kFlowImp + a · kSideCount + s
inline constexpr int kFlowFields = kFlowImp + kAmtCount * kSideCount;
inline constexpr int flow_volume(Side s) { return static_cast<int>(kFlowBuy) + static_cast<int>(s); }
inline constexpr int flow_imp(AmountId a, Side s) { return static_cast<int>(kFlowImp) + static_cast<int>(a) * kSideCount + static_cast<int>(s); }
inline constexpr int flow_fields(bool imp) { return imp ? kFlowFields : kFlowImp; } // 有量的字段 [0, 它): 量字段恒有, 冲击字段随装不装冲击平面
struct TurnFlow {
  double v[kFlowFields] = {};
  double &operator[](int f) { return v[f]; }
  double operator[](int f) const { return v[f]; }
  double volume(Side s) const { return v[flow_volume(s)]; }
  void merge(const TurnFlow &o) {
    for (int f = 0; f < kFlowFields; ++f)
      v[f] += o.v[f];
  }
  double impact(AmountId a, Side s) const { return v[flow_imp(a, s)]; } // 金额段 a 一侧的冲击和
};

struct Fee {
  double commission = 1e-4; // 佣金 万 1, 双边各一次
  double stamp = 5e-4;      // 印花税 万 5, 卖出单边
  double transfer = 1e-5;   // 过户费 0.001%, 双边各一次
  bool operator==(const Fee &) const = default;
  // 一侧的税佣率
  double tax(Side s) const { return commission + transfer + (s == kSell ? stamp : 0.0); }
  // 一侧的成本分项 (唯一一式): 成交量 volume, 已乘好的冲击和 imp
  CostParts side(double volume, Side s, double imp) const { return {{volume * (commission + transfer), s == kSell ? volume * stamp : 0.0, imp}}; }
  // 流水 f 在金额段 a 下一侧 / 两侧的成本分项
  CostParts parts(const TurnFlow &f, AmountId a, Side s) const { return side(f.volume(s), s, f.impact(a, s)); }
  CostParts parts(const TurnFlow &f, AmountId a) const {
    CostParts c = parts(f, a, kBuy);
    c += parts(f, a, kSell);
    return c;
  }
  double cost(const TurnFlow &f, AmountId a) const { return parts(f, a).sum(); }
  // 一侧的平均费率 (显示); 无量 → 0
  double rate(const TurnFlow &f, AmountId a, Side s) const { return f.volume(s) > 0.0 ? parts(f, a, s).sum() / f.volume(s) : 0.0; }
};

// 留仓偏离带 (总仓位的比例, 定死): 留仓的票偏离目标权超过它才调回目标 (超配减 / 欠配补), 否则不动; 建仓 / 清仓不受它限.
//   回测调仓缓冲本 (lib/factor/stat/Book.hpp buf_rows) ⇄ 实盘一键调仓 (live/trade/Rebal.hpp) 同一条
inline constexpr double kRebalBand = 0.01;

// 成本口径 (Config 持有一份; 因子评估 / 组合 / 篮子 / Agent 同读): 金额段 amount (每笔吃单金额) + 冲击封顶 top (比率; 账集 Book 逐格 min(冲击, top), 卖不出量付 top)
struct CostSpec {
  AmountId amount = kAmt5w;
  double top = 0.01;
  bool operator==(const CostSpec &) const = default;
};

// 比率的值域 (唯一一份): Settings 页输入夹进它, settings.json 读回越界取默认
struct RateRange {
  double lo, hi;
  constexpr bool has(double v) const { return lo <= v && v <= hi; }
  constexpr double clamp(double v) const { return std::clamp(v, lo, hi); }
};
inline constexpr RateRange kFeeRange{0.0, 0.01}; // 税佣各项: 万 0 … 万 100
inline constexpr RateRange kTopRange{1e-4, 0.2}; // 冲击封顶: 万 1 … 万 2000

} // namespace rule
