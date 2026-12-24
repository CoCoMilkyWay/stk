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

size_t BookLines::bytes() const {
  size_t n = ret.v.size();
  for (const LedgerLines &c : flow)
    n += c.v.size();
  return n * sizeof(float);
}

} // namespace factor::stat
