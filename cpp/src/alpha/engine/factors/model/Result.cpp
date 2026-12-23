#include "alpha/engine/factors/model/Result.hpp"
#include <ctime>

namespace alpha::factors {

BufGrid HoldEval::grid(rule::AmountId amount, const rule::Fee &fee) const {
  BufGrid g;
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int j = 0; j < factor::stat::kBufs; ++j)
      g.c[r][j] = {buf_pnl({r, j}, amount, fee), buf.c[r][j].hold};
  return g;
}

BufAt BufGrid::best(BufMetric metric) const {
  BufAt b;
  const double sign = metric == BufMetric::Turn ? -1.0 : 1.0;
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int n = 0; n < factor::stat::kBufs; ++n)
      if (const BufCell &x = c[r][n]; x.ok() && (!b.valid() || sign * x.value(metric) > sign * at(b).value(metric)))
        b = {r, n};
  return b;
}

std::string now_str() {
  const std::time_t t = std::time(nullptr);
  char buf[32];
  std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M", std::localtime(&t));
  return buf;
}

} // namespace alpha::factors
