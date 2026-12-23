#include "lib/factor/stat/model/Lines.hpp"

namespace factor::stat {

void LedgerLines::reset(int n_, int P_, float fill) {
  mapped.reset();
  n = n_, P = P_;
  v.assign(static_cast<size_t>(n) * static_cast<size_t>(P), fill);
}

void BookLines::reset(int n, int periods, bool imp) {
  ret.reset(n, periods);
  for (int f = 0; f < rule::kFlowFields; ++f)
    if (f < rule::flow_fields(imp))
      flow[f].reset(n, periods);
    else
      flow[f] = {};
}

void BookLines::add(const Realize &z, int u, std::span<const BookRow> batch) {
  assert(batch.size() == static_cast<size_t>(ret.n) && u >= 0 && u < z.T && ret.P == z.T);
  const int v = z.exit(u);
  const int nf = rule::flow_fields(flow[rule::kFlowImp].n != 0);
  for (int i = 0; i < ret.n; ++i) {
    const BookRow &x = batch[i];
    if (v >= 0 && x.ret != 0.0)
      ret.at(i)[v] += static_cast<float>(x.ret / z.span);
    for (int f = 0; f < nf; ++f)
      if (x.flow[f] != 0.0)
        flow[f].at(i)[u] += static_cast<float>(x.flow[f] / z.span);
  }
}

size_t BookLines::bytes() const {
  size_t n = ret.v.size();
  for (const LedgerLines &c : flow)
    n += c.v.size();
  return n * sizeof(float);
}

} // namespace factor::stat
