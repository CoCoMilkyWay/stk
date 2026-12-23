#include "lib/factor/stat/reduce/Fold.hpp"

namespace factor::stat {

Moments MomAcc::finish(int h) const {
  Moments m;
  if (n < 3)
    return m;
  const double nn = n, mu = s1 / nn;
  const double m2 = std::fmax(s2 - nn * mu * mu, 0.0);
  const double m3 = s3 - 3.0 * mu * s2 + 2.0 * nn * mu * mu * mu;
  const double m4 = std::fmax(s4 - 4.0 * mu * s3 + 6.0 * mu * mu * s2 - 3.0 * nn * mu * mu * mu * mu, 0.0);
  const double sd = std::sqrt(m2 / (nn - 1));
  m.mean = static_cast<float>(mu);
  m.sd = static_cast<float>(sd);
  m.pos = static_cast<float>(npos / nn);
  if (sd > 0.0) {
    m.ir = static_cast<float>(mu / sd);
    m.t = static_cast<float>(mu / sd * std::sqrt(nn / h));
    const double v = m2 / nn;
    m.skew = static_cast<float>((m3 / nn) / (v * std::sqrt(v)));
    m.kurt = static_cast<float>((m4 / nn) / (v * v) - 3.0);
  }
  return m;
}

double mono_of(const double (&g)[kGroups]) {
  constexpr int vx = kGroups * (kGroups * kGroups - 1) / 3;
  int cxy = 0, vy = 0;
  for (int i = 0; i < kGroups; ++i) {
    assert(std::isfinite(g[i]));
    int dy = 0;
    for (int j = 0; j < kGroups; ++j)
      dy += (g[j] < g[i]) - (g[j] > g[i]);
    cxy += (2 * i + 1 - kGroups) * dy;
    vy += dy * dy;
  }
  return vy ? cxy / std::sqrt(static_cast<double>(vx) * vy) : 0.0;
}

Sum Sum::reversed() const {
  Sum w = *this;
  w.h.ric = h.ric.negated(), w.h.ls = h.ls.negated(), w.h.slm = -h.slm;
  for (int j = 0; j < kTails; ++j)
    std::swap(w.h.tail[kTop][j], w.h.tail[kBot][j]), std::swap(w.h.tail_n[kTop][j], w.h.tail_n[kBot][j]);
  for (int k = 0; k < kGroups; ++k)
    w.group[k] = group[kGroups - 1 - k], w.n_held[k] = n_held[kGroups - 1 - k];
  return w;
}

HoldStat Sum::finish(const rule::Hold &hd, const rule::Daily &dl) const {
  const int hr = hd.lap();
  assert(hr >= 1);
  HoldStat s = HoldStat::sample(hd, h.ric.n, h.rows);
  s.n_rac = h.rac.n;
  s.n_trig = h.n_trig;
  s.ric = h.ric.finish(hr);
  s.rac = h.rac.finish(hr);
  s.ls = h.ls.finish(hr);
  if (s.n < 3)
    return s;
  s.ann = static_cast<float>(dl.ann());
  s.sharpe = static_cast<float>(dl.sharpe());
  double g[kGroups];
  for (int k = 0; k < kGroups; ++k)
    g[k] = group[k] / static_cast<double>(s.n_all);
  const double nn = s.n, mmk = h.smk / nn;
  s.cap = static_cast<float>(h.cap / nn);
  const double vmk = std::fmax(h.smk2 - nn * mmk * mmk, 0.0);
  if (vmk > 0.0)
    s.beta = static_cast<float>((h.slm - h.ls.s1 * mmk) / vmk);
  for (int k = 0; k < kGroups; ++k)
    s.group[k] = static_cast<float>(g[k]);
  s.mono = static_cast<float>(mono_of(g));
  const double ne = n_held[end_group(kTop)] + n_held[end_group(kBot)];
  s.end_n = s.n_trig > 0 ? static_cast<float>(ne / (2.0 * s.n_trig)) : 0.f;
  return s;
}

HoldStat stat_of(std::span<const Sum> d, const rule::Hold &hd) {
  Sum s;
  for (const Sum &x : d)
    s.merge(x);
  rule::Daily dl;
  ls_days(d, hd, 1, [&](double r) { dl.add(r); });
  return s.finish(hd, dl);
}

} // namespace factor::stat
