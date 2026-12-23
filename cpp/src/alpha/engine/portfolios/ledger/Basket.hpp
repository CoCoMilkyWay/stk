#pragma once

#include "alpha/engine/factors/load/Flow.hpp"
#include "alpha/engine/factors/load/Job.hpp"
#include "alpha/engine/portfolios/ledger/Ledger.hpp"
#include "features/engine/pool/Select.hpp"

#include <memory>

namespace alpha::portfolios {

// 池篮子与个股账的块消费者 (⇄ ForestPass; 构造: all 池日层作用域 sc): 需求 = 估值七叶 (bar.1d.<kPoolValCols[m]>) + 门控 (标签取原料带 Strip, 与 Beta 选池账同一份; 不装标签秩 / 冲击平面)
//   + T+1 交接链的前后带; init 取选股表 → 篮子 / 个股账 books
class BasketPass {
public:
  Baskets books;

  explicit BasketPass(const factors::FactorScope &sc);
  static factors::Bytes bytes(); // 趟级常驻: 篮子 + 个股的账线与画像 (日层)
  factors::Need need() const;
  factors::Rc init(factors::Lease &F, const factors::Job &j);
  factors::Rc block(factors::Lease &F, const factors::Block &c);
  void finish(const factors::Job &) { pk_.reset(); }

private:
  const factors::FactorScope &sc_;
  std::shared_ptr<const features::pool::Picks> pk_;
  factors::LeafId val_[kPoolVals] = {};
  size_t r0_ = 0, warm_ = 0, ds_ = 0, n_ = 0;
};

} // namespace alpha::portfolios
