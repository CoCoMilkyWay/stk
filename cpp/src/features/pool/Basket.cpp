#include "features/pool/Basket.hpp"

#include <cassert>
#include <cstdint>
#include <vector>

namespace features::pool {

Weigh::Weigh(const Picks &pk, base::Ymd d, Drift dr) : s_(pk.strip.get()), dr_(dr) {
  for (int rb = 0; rb < kRebals; ++rb)
    src_[static_cast<size_t>(rb)] = src_of(static_cast<Rebal>(rb), s_->dates, d);
  q_ = src_[kRebalDay];
}

Weigh::Cell Weigh::of(size_t a) const {
  assert(q_ < s_->days());
  Cell c;
  for (int rb = 0; rb < kRebals; ++rb)
    if (const size_t r = src_[static_cast<size_t>(rb)]; r != SIZE_MAX)
      for (int w = 0; w < kWeights; ++w)
        c.v[rb][w] = s_->omega(r, q_, a, static_cast<Weight>(w), dr_);
  return c;
}

void members(const Picks &pk, base::Ymd d, rule::Members &m, bool global, std::span<const uint8_t> only) {
  m.clear();
  const Weigh w(pk, d, Drift::Price);
  if (w.empty())
    return;
  const Strip &s = *pk.strip;
  const BasketTable &bt = basket_table();
  const data::asset::ConceptTable &ct = data::asset::concepts();
  const size_t A = s.A(), q = w.row();
  thread_local std::vector<PoolMask> in;
  in.assign(A, 0);
  pk.pools(d, in);
  for (size_t a = 0; a < A; ++a) {
    const uint32_t g = s.axis.global(a);
    const Weigh::Cell wc = w.of(a);
    bt.each(in[a], s.ind[q * A + a], ct.concepts_of(g), [&](size_t b) {
      if (only.empty() || only[b])
        if (const float x = wc(bt, b); x > 0.0f)
          m.add(static_cast<uint32_t>(b), x);
    });
    m.next(global ? g : static_cast<uint32_t>(a), s.mcap[q * A + a]);
  }
}

void drift(rule::Members &m, base::Ymd prev, base::Ymd d, std::span<const float> rel) {
  assert(m.id.empty() || m.id.back() < rel.size());
  const BasketTable &bt = basket_table();
  bool reb[kRebals];
  for (int k = 0; k < kRebals; ++k)
    reb[k] = rebal_at(static_cast<Rebal>(k), prev, d);
  m.scale([&](uint32_t a) { return rel[a]; });
  for (size_t k = 0; k < m.size(); ++k)
    for (rule::Members::Weight &w : m.of(k))
      if (reb[bt.rebal(w.key)])
        w.w = static_cast<float>(omega(bt.weight(w.key), m.cap[k], 1.0));
}

} // namespace features::pool
