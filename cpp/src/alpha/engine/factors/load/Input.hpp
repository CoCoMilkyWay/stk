#pragma once

#include "features/engine/schema/MetaCol.hpp"
#include "features/engine/store/read/Plan.hpp"
#include "lib/factor/contract/Domain.hpp"
#include "lib/factor/contract/Plane.hpp"
#include <cassert>
#include <cstdint>
#include <map>
#include <span>
#include <string>
#include <vector>

namespace alpha::factors {

struct Leaf : factor::HostPlane {
  mutable std::map<factor::Dom, std::string> dom;
};

// ---- 一日的装载核 (回测块装载 ⇄ 实盘因子同一份): 源只在视图的日源 (盘上 DiskDay ⇄ 内存 intraday::Bar), 调度只在行段 [t0, t1) (回测整日 ⇄ 实盘逐拍接续) ----
// 叶一日的行 [t0, t1) (平面列 [0, out.size()) = 各叶): 门控不过 / 无源 / 不合值域口径 (metacol::keep) = 无效格; off = 本日首行的格偏移
template <class ViewFn>
void leaf_day(const ViewFn &view, size_t t0, size_t t1, size_t A, std::span<Leaf> out, size_t off) {
  features::FeatureFloat x;
  float g;
  for (size_t t = t0; t < t1; ++t) {
    const size_t row = off + t * A;
    for (size_t i = 0; i < out.size(); ++i) {
      const features::store::RowView w = view(i, t);
      float *v = out[i].v.data() + row;
      uint8_t *m = out[i].m.data() + row;
      for (size_t a = 0; a < A; ++a) {
        const bool ok = w.get(a, x, g) && features::metacol::keep(g, w.vt, x);
        v[a] = ok ? static_cast<float>(x) : 0.f;
        m[a] = ok;
      }
    }
  }
}
// 截面门控一日的行 [t0, t1): gate[t][a] = cs_valid ∧ 本日至行 t 已有成交行 (因果: 每行只看到它及之前); gate = 本日首行;
//   has = [A] 本日已累计的成交位 (t0 = 0 即清零, 否则接着行 [0, t0) 的)
template <class ViewFn>
void gate_day(const ViewFn &view, size_t ts_i, size_t cs_i, size_t t0, size_t t1, size_t A, std::vector<uint8_t> &has, uint8_t *gate) {
  features::FeatureFloat x;
  if (t0 == 0)
    has.assign(A, 0);
  assert(has.size() == A);
  for (size_t t = t0; t < t1; ++t) {
    const features::store::RowView weight = view(ts_i, t), wc = view(cs_i, t);
    for (size_t a = 0; a < A; ++a) {
      has[a] |= weight.get(a, x) && features::metacol::data_valid(static_cast<float>(x));
      gate[t * A + a] = wc.get(a, x) && features::metacol::data_valid(static_cast<float>(x)) && has[a];
    }
  }
}

} // namespace alpha::factors
