#include "features/pool/Basket.hpp"

#include <cassert>
#include <cstdint>
#include <vector>

namespace features::pool {

Weigh::Weigh(const Picks &pk, base::Ymd d, Drift dr) : s_(pk.strip.get()), bt_(&basket_table()), ct_(&data::asset::concepts()), dr_(dr) {
  for (int rb = 0; rb < kRebals; ++rb)
    src_[static_cast<size_t>(rb)] = src_of(static_cast<Rebal>(rb), s_->dates, d);
  q_ = src_[kRebalDay];
}

void members(const Picks &pk, base::Ymd d, rule::Members &m, bool global, std::span<const uint8_t> only) {
  m.clear();
  const Weigh w(pk, d, Drift::Price);
  if (w.empty())
    return;
  const Strip &s = *pk.strip;
  const size_t A = s.A(), q = w.row();
  thread_local std::vector<PoolMask> in;
  in.assign(A, 0);
  pk.pools(d, in);
  for (size_t a = 0; a < A; ++a) {
    w.each(a, in[a], [&](size_t b, float x) {
      if (only.empty() || only[b])
        m.add(static_cast<uint32_t>(b), x);
    });
    m.next(global ? s.axis.global(a) : static_cast<uint32_t>(a), s.mcap[q * A + a]);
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
