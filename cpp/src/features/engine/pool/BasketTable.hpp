// 篮子表 (行情价格库 market::quote::PriceLib / 回测篮子账 alpha::portfolios::BasketPass 同一张): 篮子 = 切片 × 该切片的权重 (pool::Weight), 一切片一个篮子
//   三段, 段序 = 目录组序 = 下标序: 子池 (池表序, 首两池 = 全A 等权 / 加权) | 申万一级行业 (ind_l1 序) | 概念 (概念表序)
//   子池的成员 / 权重 / 周期 = 池参数; 行业 / 概念 = 母集 (全A 等权池) 内切, 加权, 日频
//   下标 b = 篮子号: 两边一切按篮子的量 (点位 / 收益 / 估值 / 换手 / 成员权) 都以 b 为键, 序 / 名同此; 一日的持仓 = 成员表 (lib/rule/Members.hpp, 键 = b)
#pragma once

#include "features/engine/schema/PoolSpec.hpp"
#include "features/engine/store/file/Pools.hpp"
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <ranges>
#include <span>
#include <string>
#include <vector>

namespace features::pool {

// 段 = 篮子目录的三组线: 指数 = 各子池, 行业 = 申万一级, 概念 = 东财题材概念
enum BasketGroup : int { kGroupPool,
                         kGroupInd,
                         kGroupConcept };
inline constexpr int kBasketGroups = 3;
inline constexpr PoolId kBasketBase = store::kAllAPool[kWeightEq]; // 行业 / 概念篮子的母集

class BasketTable {
public:
  BasketTable();

  size_t size() const { return lo_[kBasketGroups]; }
  uint64_t hash() const { return hash_; } // 池表 + 概念表的指纹, 标识整张表及其顺序
  // 篮子的身份: 子池 = 池名 (规范串, 成员 / 权重 / 周期皆在其中); 行业 / 概念 = 母集池名 + 代码 (概念另 + 成分) 的指纹.
  //   身份同 ⇒ 全史同 (与下标 / 别的篮子无关; 价格与账换表时按它复用)
  uint64_t key(size_t b) const { return key_[b]; }
  const std::vector<uint64_t> &keys() const { return key_; }

  // 段 ⇄ 篮子: 段 g 的篮子 / 篮子 b 所在的段
  size_t first(BasketGroup g) const { return lo_[g]; }
  auto of(BasketGroup g) const { return std::views::iota(lo_[g], lo_[g + 1]); }
  BasketGroup group(size_t b) const {
    assert(b < size());
    return b < lo_[kGroupInd] ? kGroupPool : b < lo_[kGroupConcept] ? kGroupInd
                                                                    : kGroupConcept;
  }
  // 子池 ⇄ 篮子
  size_t at_pool(PoolId p) const {
    assert(p != kAllPool && "all 不是篮子");
    return at(kGroupPool, p - 1u);
  }
  PoolId pool_of(size_t b) const {
    assert(group(b) == kGroupPool);
    return static_cast<PoolId>(b + 1);
  }

  // 逐篮子的属性: 权重 / 调仓周期 (子池 = 池参数, 其余日频) / 代码 (子池 = 池名, 行业 = sw<ID>, 概念 = 板块代码) / 名 = 主干 + 权重后缀
  Weight weight(size_t b) const { return weight_[b]; }
  Rebal rebal(size_t b) const { return rebal_[b]; }
  const std::string &code(size_t b) const { return code_[b]; }
  const std::string &stem(size_t b) const { return stem_[b]; }
  std::string name(size_t b) const { return stem_[b] + weight_suffix(weight_[b]); }

  // 成员规则 (一条两读): 子池 p = in 含 p; 行业 k = in 含母集 ∧ ind = k; 概念 k = in 含母集 ∧ k ∈ cs (概念成分恒定)
  // 已属本篮子, 换行只须复核子池和行业。
  bool stays(size_t b, PoolMask in, uint8_t ind) const {
    if (b < first(kGroupInd))
      return in & pool_bit(pool_of(b));
    return (in & pool_bit(kBasketBase)) && (b >= first(kGroupConcept) || static_cast<size_t>(ind) == b - first(kGroupInd) + 1);
  }
  //   each  枚举: 一只一日所属的篮子 fn(b) (b 升序; in = 当日所在的子池位集, ind = 源行行业, cs = 所属概念 (概念表下标升序))
  template <class Fn>
  void each(PoolMask in, uint8_t ind, std::span<const uint16_t> cs, Fn &&fn) const {
    for (PoolMask r = in & ~pool_bit(kAllPool); r; r &= r - 1)
      fn(at_pool(pool_first(r)));
    if (!(in & pool_bit(kBasketBase)))
      return;
    if (ind > 0)
      fn(at(kGroupInd, ind - 1u));
    for (const uint16_t k : cs)
      fn(at(kGroupConcept, k));
  }

private:
  size_t at(BasketGroup g, size_t k) const { // 段 g 第 k 个
    assert(k < lo_[g + 1] - lo_[g]);
    return lo_[g] + k;
  }
  std::array<size_t, kBasketGroups + 1> lo_{}; // 段界
  uint64_t hash_ = 0;
  std::vector<uint64_t> key_;
  std::vector<Weight> weight_;
  std::vector<Rebal> rebal_;
  std::vector<std::string> code_, stem_;
};

// 每进程代一份 (随池表 / 概念表换代)
const BasketTable &basket_table();

} // namespace features::pool
