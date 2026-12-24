#pragma once

#include "alpha/engine/factors/load/Flow.hpp"
#include "alpha/engine/factors/load/Job.hpp"
#include "alpha/engine/portfolios/ledger/Ledger.hpp"
#include "features/engine/pool/Basket.hpp"

#include <memory>

namespace alpha::portfolios {

// 同窗同趟。单算篮子时画像直接借个股账, 不装估值七叶; 单算个股不选池。
class BasketPass {
public:
  Baskets books;
  features::pool::BookSeed seed;
  BasketPass(const factors::FactorScope &sc, size_t first, const Ledger *stock, bool baskets, std::span<const uint32_t> subset);
  factors::Need need() const;
  static size_t source(std::span<const base::Ymd> dates, size_t first);
  factors::Rc init(factors::Lease &F, const factors::Job &j);
  factors::Rc block(factors::Lease &F, const factors::Block &c);
  void finish(const factors::Job &j);

private:
  const factors::FactorScope &sc_;
  size_t first_, nl_;
  const Ledger *stock_;
  features::pool::BasketSlice slice_;
  std::span<const uint32_t> global_;
  std::vector<uint32_t> assets_; // 只换概念时, 概念成员并集在库轴上的下标
  std::shared_ptr<const features::pool::Picks> pk_;
  factors::LeafId val_[kPoolVals] = {};
  size_t warm_ = 0, ds_ = 0, n_ = 0;
};

} // namespace alpha::portfolios
