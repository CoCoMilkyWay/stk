// Ledger — 净值与账核 (Inspect 分层 / Portfolio 因子组合 / 池篮子 / 个股 / 池均线同一份): Load 之上.
//   逐行批量 → 期线 Lines (lib/factor/stat/Fold.hpp, 经 Realize 直落: 每批资金 1/h̄, 收益在平仓行 Hold::exit 实现 / 成本在建仓行即付; 按 stride 并期).
//   账 Ledger = 账线 BookLines (收益线 ret + 流水 TurnFlow 各字段线 flow; 净 = 毛 − Fee::cost) + 画像 Profile (只篮子账 / 个股账有).
//   收益与换手同一核 (lib/factor/stat/Book.hpp → 账线写端 BookSink): 因子组合 = 条目的调仓缓冲本 (buf_rows, Probe.hpp BufBookP); 篮子 = 持仓权 Weigh (features/pool/Basket.hpp, book_rows); 个股 = 自身.
//   篮子消费者 BasketPass (与森林消费者 Engine.hpp ForestPass 逐件对仗, 构造即定, 契约 need() / init(F, j) / block(F, 块) / finish(j); eval_job 两拍).
#pragma once

#include "alpha/factors/Load.hpp"      // Block / Domain / 账线
#include "features/pool/Select.hpp"    // pool::Picks
#include "market/quote/base/Quote.hpp" // PerMarket

#include <cstddef>
#include <memory>

namespace alpha::portfolios {

using namespace factors;

// 篮子 / 个股的画像线 (只篮子账与个股账有): 估值七口 (主权重 val / 另一种权重 alt) + 总市值 cap + 两融余额 bal
//   篮子: val = 持仓按权平均的七口 (EP / BP / SP / CP / DY / RZ / RQ); alt = 同成员按另一种权重平均 (篮子加权 → 等权; 等权 → 加权);
//         cap = 持仓成员 Σ总市值, bal[两融口] = 持仓成员 Σ余额 [亿元] (不看权重)
//   个股: val = 七口; cap = 本只总市值; bal = 本只余额 (非两融标的 NaN)
struct Profile {
  LedgerLines val[kPoolVals];
  LedgerLines alt[kPoolVals];
  LedgerLines cap;
  LedgerLines bal[kMarginVals];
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
// 账核 (因子 / 篮子 kBasket / 个股 kStock 完全同形) = 账线 BookLines (收益 + 流水, 净 = 毛 − Fee::cost) + 画像 (只篮子 / 个股有)
struct Ledger : BookLines {
  Profile pf;
  size_t bytes() const { return pf.bytes() + BookLines::bytes(); }
};
using Baskets = market::quote::PerMarket<Ledger>;

// 池篮子与个股账的块消费者 (⇄ ForestPass; 构造: all 池日层作用域 sc): 需求 = 估值七叶 (bar.1d.<kPoolValCols[m]>) + 门控 (标签取原料带 Strip, 与 Beta 选池账同一份; 不装标签秩 / 冲击平面)
//   + T+1 交接链的前后带; init 取选股表 → 篮子 / 个股账 books
class BasketPass {
public:
  Baskets books;

  explicit BasketPass(const FactorScope &sc);
  static Bytes bytes(); // 趟级常驻: 篮子 + 个股的五列账线与画像 (日层)
  Need need() const;
  Rc init(Lease &F, const Job &j);
  Rc block(Lease &F, const Block &c);
  void finish(const Job &j);

private:
  const FactorScope &sc_;
  std::shared_ptr<const features::pool::Picks> pk_;
  LeafId val_[kPoolVals] = {};
  size_t r0_ = 0, warm_ = 0, ds_ = 0, n_ = 0;
  BookSink bs_; // 本 = 篮子 | 个股; 收益 + 量字段 (两侧量 + 卖不出的量; 不付冲击)
};

} // namespace alpha::portfolios
