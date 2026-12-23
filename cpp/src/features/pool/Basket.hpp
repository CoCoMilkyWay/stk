#pragma once

// 篮子表 (行情价格库 market::quote::PriceLib / 回测篮子账 alpha::portfolios::BasketPass 同一张): 篮子 = 切片 × 该切片的权重 (pool::Weight), 一切片一个篮子
//   三段, 段序 = 目录组序 = 下标序: 子池 (池表序, 首两池 = 全A 等权 / 加权) | 申万一级行业 (ind_l1 序) | 概念 (概念表序)
//   子池的成员 / 权重 / 周期 = 池参数; 行业 / 概念 = 母集 (全A 等权池) 内切, 加权, 日频
//   下标 b = 篮子号: 两边一切按篮子的量 (点位 / 收益 / 估值 / 换手 / 成员权) 都以 b 为键, 序 / 名同此; 一日的持仓 = 成员表 (lib/rule/Members.hpp, 键 = b)
//   逐篮子的属性建表时定 (热循环只查数组); 成员规则一条两读 (枚举 each ⇄ 验证 judge); 持仓权 Weigh 按 (周期, 权重) 降维为每资产 2×2 四数, 逐只枚举 (篮子, 权);
//   成员两步对仗 members ⇄ drift 同出于此
#include "data/asset/Concept.hpp"      // concepts
#include "data/fund/Derive.hpp"        // kSw2021L1Count / NAMES
#include "features/pool/Select.hpp"    // pool::Picks / Strip
#include "features/store/file/Lib.hpp" // n_pools / pool_def / kAllAPool / PoolMask
#include "lib/base/hash/Hash.hpp"
#include "lib/base/thread/Epoch.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/stat/Pos.hpp" // InBit / InInd (judge)
#include "lib/rule/Members.hpp"

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace features::pool {

// 段 = 篮子目录的三组线: 指数 = 各子池, 行业 = 申万一级, 概念 = 东财题材概念
enum BasketGroup : int { kGroupPool,
                         kGroupInd,
                         kGroupConcept };
inline constexpr int kBasketGroups = 3;
inline constexpr size_t kIndBaskets = data::fund::kSw2021L1Count - 1; // ind_l1 1..; 0 = 未知 (不在市)
inline constexpr PoolId kBasketBase = store::kAllAPool[kWeightEq];    // 行业 / 概念篮子的母集

class BasketTable {
public:
  BasketTable();

  size_t size() const { return lo_[kBasketGroups]; }
  uint64_t hash() const { return hash_; } // 池表 + 概念表的指纹: 按篮子下标存的缓存以此判废
  // 篮子的身份: 子池 = 池名 (规范串, 成员 / 权重 / 周期皆在其中); 行业 / 概念 = 母集池名 + 代码 (概念另 + 成分) 的指纹.
  //   身份同 ⇒ 全史同 (与下标 / 别的篮子无关; 价格库篮子侧换表时按它搬留)
  uint64_t key(size_t b) const { return key_[b]; }
  const std::vector<uint64_t> &keys() const { return key_; }

  // 段 ⇄ 篮子: 段 g 的篮子 / 篮子 b 所在的段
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
  //   each  枚举: 一只一日所属的篮子 fn(b) (b 升序; in = 当日所在的子池位集, ind = 源行行业, cs = 所属概念 (概念表下标升序))
  //   judge 验证: 一只的各篮子共用当格位集 / 行业和母集仓位。概念成分恒定, 不必逐概念走交接链。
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
  template <class Fn>
  auto judge(const PoolMask *in, const uint8_t *ind, Fn pos) const {
    namespace st = factor::stat;
    constexpr PoolMask base = pool_bit(kBasketBase);
    const auto mother = pos(st::InBit<PoolMask>{in, base});
    return [this, in, ind, pos, mother](size_t b) {
      if (b == at_pool(kBasketBase) || b >= lo_[kGroupConcept])
        return mother;
      if (b < lo_[kGroupInd])
        return pos(st::InBit<PoolMask>{in, pool_bit(pool_of(b))});
      return pos(st::InInd<PoolMask>{in, pool_bit(kBasketBase), ind, static_cast<uint8_t>(b - lo_[kGroupInd] + 1)});
    };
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
inline const BasketTable &basket_table() {
  static base::Epochal<BasketTable> t;
  return t.get();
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

// 成员两步对仗 (行情价格指数 / 回测池篮子同一套):
//   members: 选股表 → 交易日 d 的成员表 m (权与 cap 落在 D−1 收盘; 无源 → 空; global = 资产记全局 id, 否则 all.bar 轴下标; only 非空 = 只收 only[篮子])
//   drift:   成员表 m 冻结过交易日 prev → d (补段无选股表行): 权与 cap × rel [资产], 逢篮子周期换源回目标权
void members(const Picks &pk, base::Ymd d, rule::Members &m, bool global = false, std::span<const uint8_t> only = {});
void drift(rule::Members &m, base::Ymd prev, base::Ymd d, std::span<const float> rel);

inline BasketTable::BasketTable() {
  const data::asset::ConceptTable &ct = data::asset::concepts();
  const size_t NP = n_pools() - 1, NC = ct.size();
  lo_ = {0, NP, NP + kIndBaskets, NP + kIndBaskets + NC};
  hash_ = ct.hash ^ pool_hash() * base::hash::kGolden;
  key_.resize(size());
  weight_.assign(size(), kWeightCap);
  rebal_.assign(size(), kRebalDay);
  code_.resize(size()), stem_.resize(size());
  using base::hash::fnv, base::hash::kFnv;
  const uint64_t base = fnv(kFnv, store::pool_def(kBasketBase).name);
  for (size_t k = 0; k < NP; ++k) {
    const store::PoolDef &d = store::pool_def(static_cast<PoolId>(k + 1));
    const std::string_view suf = weight_suffix(d.spec.weight());
    assert(d.name_cn.ends_with(suf) && "子池显示名以权重后缀收尾");
    const size_t b = at(kGroupPool, k);
    key_[b] = fnv(kFnv, d.name);
    weight_[b] = d.spec.weight(), rebal_[b] = d.spec.rebal();
    code_[b] = d.name, stem_[b] = d.name_cn.substr(0, d.name_cn.size() - suf.size());
  }
  for (size_t k = 0; k < kIndBaskets; ++k) {
    char s[8];
    std::snprintf(s, sizeof(s), "sw%02zu", k + 1);
    const size_t b = at(kGroupInd, k);
    key_[b] = fnv(base, s);
    code_[b] = s, stem_[b] = data::fund::kSw2021L1Names[k + 1];
  }
  for (size_t k = 0; k < NC; ++k) {
    const size_t b = at(kGroupConcept, k);
    key_[b] = ct.sig[k] ^ base * base::hash::kGolden;
    code_[b] = ct.code[k], stem_[b] = ct.name[k];
  }
}

} // namespace features::pool
