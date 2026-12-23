#pragma once

#include "lib/factor/stat/model/Lines.hpp"

#include <cstddef>

namespace alpha::portfolios {

using factor::stat::BookLines;
using factor::stat::LedgerLines;

// 池估值七口 (收益率口径 = 分子 / 市值, 按 Weight 平均: 等权 = 个股均值, 加权 = 整体法 Σ分子 / Σ市值; Ledger → Market VAL / MARGIN 页):
//   估值五口 [kValEp, kValRz): EP = 净利, BP = 权益, SP = 营收, CP = 经营现金流, DY = 分红 (高 = 便宜, 分子过 0 连续; 个股不可算 → 不计入)
//   两融两口 [kValRz, kPoolVals): RZ = 融资余额, RQ = 融券余额 (非两融标的计 0 照入平均; 成员全无余额 → NaN)
enum PoolVal : int { kValEp,
                     kValBp,
                     kValSp,
                     kValCp,
                     kValDy,
                     kValRz,
                     kValRq };
inline constexpr int kPoolVals = 7, kMarginVals = kPoolVals - kValRz;
inline constexpr bool margin_val(int m) { return m >= kValRz; }

// 篮子 / 个股的画像线 (只篮子账与个股账有): 估值七口 (主权重 val / 另一种权重 alt) + 总市值 cap + 两融余额 bal
//   篮子: val = 持仓按权平均的七口 (EP / BP / SP / CP / DY / RZ / RQ); alt = 同成员按另一种权重平均 (篮子加权 → 等权; 等权 → 加权);
//         cap = 持仓成员 Σ总市值, bal[两融口] = 持仓成员 Σ余额 [亿元] (不看权重)
//   个股: val = 七口; cap = 本只总市值; bal = 本只余额 (非两融标的 NaN)
struct Profile {
  LedgerLines val[kPoolVals];
  LedgerLines alt[kPoolVals];
  LedgerLines cap;
  LedgerLines bal[kMarginVals];
  void reset(int lines, int days, bool alternate);
  size_t bytes() const {
    size_t n = cap.v.size() * sizeof(float);
    for (const LedgerLines *g : {val, alt})
      for (int m = 0; m < kPoolVals; ++m)
        n += g[m].v.size() * sizeof(float);
    for (const LedgerLines &c : bal)
      n += c.v.size() * sizeof(float);
    return n;
  }
};
// 账核 (因子 / 篮子 / 个股完全同形) = 账线 BookLines (收益 + 流水, 净 = 毛 − Fee::cost) + 画像 (只篮子 / 个股有)
struct Ledger : BookLines {
  Profile pf;
  size_t bytes() const { return pf.bytes() + BookLines::bytes(); }
};
// 篮子消费者的两本账 (同形): 篮子 ⇄ 个股
struct Baskets {
  Ledger basket, stock;
};

} // namespace alpha::portfolios
