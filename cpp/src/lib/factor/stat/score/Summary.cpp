#include "lib/factor/stat/score/Summary.hpp"
#include "lib/math/stat/Median.hpp"

namespace factor::stat {

Summary summarize(std::span<const Sum> d, const rule::Hold &hd, bool orient, std::vector<double> *wins) {
  Summary out;
  Roll &r = out.roll;
  r.win = roll_win(static_cast<int>(d.size()));
  const size_t W = static_cast<size_t>(r.win);
  if (wins)
    wins->assign(d.size(), std::numeric_limits<double>::quiet_NaN());
  struct Prefix {
    int n = 0;
    double group[kGroups] = {};
  };
  std::vector<Prefix> pre(W);
  std::vector<size_t> ends;
  ends.reserve(d.size());
  math::RunMedian<double> med;
  Sum sum;
  for (size_t b = 1; b <= d.size(); ++b) {
    sum.merge(d[b - 1]);
    Prefix &p = pre[b % W];
    const int n = sum.ok() - p.n;
    p.n = sum.ok();
    double group[kGroups];
    for (int k = 0; k < kGroups; ++k) {
      group[k] = sum.group[k] - p.group[k];
      p.group[k] = sum.group[k];
    }
    if (b < W || n < kRollMinRows)
      continue;
    const double w = mono_of(group);
    ends.push_back(b);
    med.push(w);
    r.mean += w;
    if (wins)
      (*wins)[b - 1] = w;
  }
  r.n = static_cast<int>(ends.size());
  if (r.ok()) {
    r.med = med.mid();
    r.mean /= r.n;
    if (orient && r.med < 0) {
      out.sign = -1;
      sum = sum.reversed();
      r.med = -r.med, r.mean = -r.mean;
      if (wins)
        for (size_t b : ends)
          (*wins)[b - 1] = -(*wins)[b - 1];
    }
  }
  rule::Path path;
  path.pre.reserve(d.size() + 1);
  ls_days(d, hd, out.sign, [&](double x) { path.add(x); });
  out.hold = sum.finish(hd, path.pre.back());
  math::RunMedian<double> ann;
  for (size_t b : ends)
    ann.push(path.win(b - W, b).ann());
  if (r.ok())
    r.ann_med = ann.mid();
  return out;
}

} // namespace factor::stat
