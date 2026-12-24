// 逐篮子的属性建表时定 (热循环只查数组); 成员规则一条两读 (枚举 each ⇄ 验证 basket_judge); 持仓权 Weigh 按 (周期, 权重) 降维为每资产 2×2 四数, 逐只枚举 (篮子, 权);
//   成员两步对仗 members ⇄ drift 同出于此
#pragma once

#include "data/engine/asset/Concept.hpp"
#include "features/engine/pool/BasketTable.hpp"
#include "features/engine/pool/Select.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/stat/rank/Pos.hpp"
#include "lib/rule/Members.hpp"
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace features::pool {

// basket_judge 验证: 一只的各篮子共用当格位集 / 行业和母集仓位。概念成分恒定, 不必逐概念走交接链。
template <class Fn>
auto basket_judge(const BasketTable &table, const PoolMask *in, const uint8_t *ind, Fn pos) {
  namespace st = factor::stat;
  constexpr PoolMask base = pool_bit(kBasketBase);
  const auto mother = pos(st::InBit<PoolMask>{in, base});
  return [&table, in, ind, pos, mother](size_t b) {
    if (b == table.at_pool(kBasketBase) || b >= table.first(kGroupConcept))
      return mother;
    if (b < table.first(kGroupInd))
      return pos(st::InBit<PoolMask>{in, pool_bit(table.pool_of(b))});
    return pos(st::InInd<PoolMask>{in, pool_bit(kBasketBase), ind, static_cast<uint8_t>(b - table.first(kGroupInd) + 1)});
  };
}

// 交易日 d 的持仓权 (权落在 d 之前的末行 q = D−1 收盘; 行情价格指数 / 回测池篮子同一式; 漂移 dr: 价 = 价格指数 / 画像 ⇄ 账 = 篮子账集):
//   源行只按调仓周期分两档 src_[Rebal] (无 → SIZE_MAX); 一只资产至多 2×2 四个权, 按篮子 (周期, 权重) O(1) 查表
//   each: 资产 a 当日所属的篮子与持仓权 fn(b, w) (w > 0, b 升序; 篮子表 each 枚举, in = 当日所在的子池位集, 行业 = 行 q 的)
class Weigh {
public:
  Weigh(const Picks &pk, base::Ymd d, Drift dr);
  bool empty() const { return q_ == SIZE_MAX; }
  size_t row() const { return q_; }
  template <class Fn>
  void each(size_t a, PoolMask in, Fn &&fn) const;

private:
  const Strip *s_;
  const BasketTable *bt_;
  const data::asset::ConceptTable *ct_;
  Drift dr_;
  size_t q_;
  std::array<size_t, kRebals> src_{};
};

template <class Fn>
void Weigh::each(size_t a, PoolMask in, Fn &&fn) const {
  assert(q_ < s_->days());
  float v[kRebals][kWeights]{};
  for (int rb = 0; rb < kRebals; ++rb)
    if (const size_t r = src_[static_cast<size_t>(rb)]; r != SIZE_MAX)
      for (int w = 0; w < kWeights; ++w)
        v[rb][w] = s_->omega(r, q_, a, static_cast<Weight>(w), dr_);
  bt_->each(in, s_->ind[q_ * s_->A() + a], ct_->concepts_of(s_->axis.global(a)), [&](size_t b) {
    if (const float x = v[bt_->rebal(b)][bt_->weight(b)]; x > 0.0f)
      fn(b, x);
  });
}

// 换表要重合的篮子 (表号升序, 空 = 全表)。只换概念时, 所属关系不随日变, 按全局 id 只筛一次。
struct BasketSlice {
  explicit BasketSlice(std::span<const uint32_t> keys);
  std::vector<uint32_t> slot; // 表号 → 本趟稠密下标, UINT32_MAX 不收
  base::Csr<uint32_t> concepts;
};

// 行情成员:
//   members: 选股表 → 交易日 d 的成员表 m (权与 cap 落在 D−1 收盘; 无源 → 空; 资产记全局 id)
//   drift:   成员表 m 冻结过交易日 prev → d (补段无选股表行): 权与 cap × rel [资产], 逢篮子周期换源回目标权
void members(const Picks &pk, base::Ymd d, rule::Members &m, const BasketSlice *slice = nullptr);
void drift(rule::Members &m, base::Ymd prev, base::Ymd d, std::span<const float> rel, std::span<const uint32_t> global = {});

} // namespace features::pool
