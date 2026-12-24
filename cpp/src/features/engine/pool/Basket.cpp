#include "features/engine/pool/Basket.hpp"
#include "data/engine/fund/Derive.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/thread/Epoch.hpp"

#include <cassert>
#include <cstdint>
#include <cstdio>
#include <string_view>
#include <vector>

namespace features::pool {

BasketTable::BasketTable() {
  constexpr size_t kIndBaskets = data::fund::kSw2021L1Count - 1; // 0 = 未知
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

const BasketTable &basket_table() {
  static base::Epochal<BasketTable> t;
  return t.get();
}

Weigh::Weigh(const Picks &pk, base::Ymd d, Drift dr) : s_(pk.strip.get()), bt_(&basket_table()), ct_(&data::asset::concepts()), dr_(dr) {
  for (int rb = 0; rb < kRebals; ++rb)
    src_[static_cast<size_t>(rb)] = src_of(static_cast<Rebal>(rb), s_->dates, d);
  q_ = src_[kRebalDay];
}

BasketSlice::BasketSlice(std::span<const uint32_t> keys) {
  if (keys.empty())
    return;
  const BasketTable &bt = basket_table();
  slot.assign(bt.size(), UINT32_MAX);
  for (size_t k = 0; k < keys.size(); ++k) {
    assert(keys[k] < bt.size() && (!k || keys[k - 1] < keys[k]));
    slot[keys[k]] = static_cast<uint32_t>(k);
  }
  if (bt.group(keys.front()) != kGroupConcept)
    return;
  const auto &of = data::asset::concepts().of;
  for (size_t g = 0; g < of.size(); ++g) {
    for (const uint16_t c : of[g])
      if (const uint32_t k = slot[bt.first(kGroupConcept) + c]; k != UINT32_MAX)
        concepts.v.push_back(k);
    concepts.off.push_back(static_cast<uint32_t>(concepts.v.size()));
  }
}

void members(const Picks &pk, base::Ymd d, rule::Members &m, const BasketSlice *slice) {
  m.clear();
  const Weigh w(pk, d, Drift::Price);
  if (w.empty())
    return;
  const Strip &s = *pk.strip;
  const size_t A = s.A(), q = w.row();
  if (slice && slice->concepts.size()) {
    for (const Aid a : pk.of(kBasketBase, d)) {
      const uint32_t g = s.axis.global(a);
      if (g >= slice->concepts.size() || slice->concepts[g].empty())
        continue;
      if (const float x = s.omega(q, q, a, kWeightCap, Drift::Price); x > 0) {
        for (const uint32_t k : slice->concepts[g])
          m.add(k, x);
        m.next(g, s.mcap[q * A + a]);
      }
    }
    return;
  }
  thread_local std::vector<PoolMask> in;
  in.assign(A, 0);
  pk.pools(d, in);
  for (size_t a = 0; a < A; ++a) {
    if (!in[a])
      continue;
    w.each(a, in[a], [&](size_t b, float x) {
      const uint32_t k = slice && !slice->slot.empty() ? slice->slot[b] : static_cast<uint32_t>(b);
      if (k != UINT32_MAX)
        m.add(k, x);
    });
    m.next(s.axis.global(a), s.mcap[q * A + a]);
  }
}

void drift(rule::Members &m, base::Ymd prev, base::Ymd d, std::span<const float> rel, std::span<const uint32_t> global) {
  assert(m.id.empty() || m.id.back() < rel.size());
  const BasketTable &bt = basket_table();
  bool reb[kRebals];
  for (int k = 0; k < kRebals; ++k)
    reb[k] = rebal_at(static_cast<Rebal>(k), prev, d);
  m.scale([&](uint32_t a) { return rel[a]; });
  for (size_t k = 0; k < m.size(); ++k)
    for (rule::Members::Weight &w : m.of(k)) {
      const uint32_t b = global.empty() ? w.key : global[w.key];
      if (reb[bt.rebal(b)])
        w.w = static_cast<float>(omega(bt.weight(b), m.cap[k], 1.0));
    }
}

} // namespace features::pool
