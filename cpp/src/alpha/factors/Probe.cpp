// Probe — include Stat 账集头 (book_rows, 经 Probe.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/factors/Probe.hpp"

#include "lib/factor/stat/Book.hpp" // book_rows / FactorBooks

#include <algorithm>
#include <cassert>
#include <cmath>
#include <limits>
#include <span>

namespace alpha::factors {

void cover_rows(base::exec::ForkJoin &ex, const uint16_t *rx, const uint8_t *m, const uint8_t *gate, int t0, int t1, int A, Cover &o) {
  assert(A >= 1 && A <= factor::stat::kMaxA);
  const int nt = ex.threads();
  std::vector<Cover> part(static_cast<size_t>(nt));
  ex.rows(t1 - t0, [&](int r0, int r1, int tid) {
    uint16_t s0[factor::stat::kMaxA], s1[factor::stat::kMaxA];
    int c0[256], c1[256];
    Cover &c = part[static_cast<size_t>(tid)];
    for (int t = t0 + r0; t < t0 + r1; ++t) {
      const uint16_t *r = rx + static_cast<size_t>(t) * A;
      const uint8_t *mr = m + static_cast<size_t>(t) * A, *gr = gate + static_cast<size_t>(t) * A;
      std::fill_n(c0, 256, 0);
      std::fill_n(c1, 256, 0);
      int nv = 0, nb = 0;
      for (int a = 0; a < A; ++a) {
        nv += mr[a] & gr[a];
        c.all += gr[a];
        if (const uint16_t x = r[a]; x != factor::stat::kRankNone) {
          s0[nb++] = x;
          ++c0[x & 0xFFu];
          ++c1[x >> 8];
        }
      }
      c.on += static_cast<uint64_t>(nv);
      assert(nb <= nv && "有秩格须在池内有效格里");
      if (nv == 0)
        continue;
      for (int b = 0, p0 = 0, p1 = 0; b < 256; ++b) {
        const int n0 = c0[b], n1 = c1[b];
        c0[b] = p0, p0 += n0;
        c1[b] = p1, p1 += n1;
      }
      for (int i = 0; i < nb; ++i)
        s1[c0[s0[i] & 0xFFu]++] = s0[i];
      for (int i = 0; i < nb; ++i)
        s0[c1[s1[i] >> 8]++] = s1[i];
      const int wmax = (nv + factor::stat::kGroups - 1) / factor::stat::kGroups;
      int good = 0;
      for (int i = 0; i < nb;) {
        int j = i + 1;
        while (j < nb && s0[j] == s0[i])
          ++j;
        if (j - i <= wmax)
          good += j - i;
        i = j;
      }
      c.sum += static_cast<double>(good) / nv;
      ++c.rows;
    }
  });
  for (const Cover &c : part)
    o.merge(c);
}

rule::HoldRows peak_rows(const Tod &t, const rule::Holds &hd, const rule::HoldRows &pin) {
  rule::HoldRows o = pin;
  for (int hi = 0; hi < hd.n; ++hi) {
    if (pin.r[hd.k[hi]] >= 0)
      continue;
    int best = -1;
    double top = 0.0;
    for (int j = 0; j < t.S; ++j) {
      const size_t i = static_cast<size_t>(hi) * static_cast<size_t>(t.S) + static_cast<size_t>(j);
      if (t.n[i] < 3)
        continue;
      const double m = t.s[i] / t.n[i];
      if (best < 0 || m > top)
        best = j, top = m;
    }
    o.r[hd.k[hi]] = static_cast<int16_t>(best);
  }
  return o;
}

MiniTod mini_tod_of(const Tod &t, int hi) {
  MiniTod o;
  const int w = tod_bin(t.S);
  o.n = (t.S + w - 1) / w;
  assert(o.n <= kMiniTodPts);
  for (int b = 0; b < o.n; ++b) {
    double s = 0.0;
    int n = 0;
    for (int j = b * w; j < std::min(t.S, (b + 1) * w); ++j) {
      const size_t i = static_cast<size_t>(hi) * static_cast<size_t>(t.S) + static_cast<size_t>(j);
      s += t.s[i], n += t.n[i];
    }
    o.y[b] = n ? static_cast<float>(s / n) : std::numeric_limits<float>::quiet_NaN();
  }
  return o;
}

std::vector<YearStat> years_of(const std::vector<base::Ymd> &dates, const HoldP &h, const TurnP &c, int hi) {
  const std::vector<factor::stat::Sum> &ds = h.day[hi];
  const std::vector<double> &wins = h.wins[hi];
  assert(ds.size() == dates.size() && static_cast<size_t>(c.bs.periods()) == dates.size() && wins.size() == dates.size() && "逐日原料与评估期日期不齐");
  std::vector<YearStat> out;
  by_year(dates, [&](int y, size_t a, size_t b) {
    const factor::stat::HoldStat s = factor::stat::stat_of(std::span(ds).subspan(a, b - a), h.hd(hi));
    if (s.n < 3)
      return;
    const TurnStat tt = c.turn(hi, a, b);
    std::vector<double> w;
    for (size_t i = a; i < b; ++i) {
      if (!std::isnan(wins[i]))
        w.push_back(wins[i]);
    }
    std::sort(w.begin(), w.end());
    const double med = w.empty() ? 0.0 : 0.5 * (w[(w.size() - 1) / 2] + w[w.size() / 2]);
    out.push_back({.year = y,
                   .n = s.n,
                   .wins = static_cast<int>(w.size()),
                   .mono = s.mono,
                   .ls = static_cast<float>(factor::stat::ls_period(s)),
                   .ric = s.ric.mean,
                   .med = static_cast<float>(med),
                   .turn = static_cast<float>(factor::stat::turn_ann(s, tt.lv[0]))});
  });
  return out;
}

void alpha_dist(base::exec::ForkJoin &ex, const float *v, const uint8_t *m, const uint16_t *rx, int T, int A, int d, AlphaDist &o) {
  constexpr int K = factor::stat::kGroups;
  constexpr size_t kBuf = 4096;
  const int nt = ex.threads();
  const bool rev = d == factor::stat::kRev;
  const auto ok = [&](size_t i) { return rx[i] != factor::stat::kRankNone && m[i] != 0; };
  const auto val = [&](size_t i) { return rev ? -v[i] : v[i]; };
  std::vector<math::distribution::Kll> kll;
  const auto sketch_begin = [&] {
    kll.clear();
    for (int i = 0; i < nt; ++i)
      kll.emplace_back(math::distribution::kAggKllCap, math::distribution::kAggKllResolution);
  };
  const auto sketch_end = [&]() -> math::distribution::Kll & {
    for (int i = 1; i < nt; ++i)
      kll[0].merge(kll[static_cast<size_t>(i)]);
    return kll[0];
  };
  struct Acc {
    double bsum[K - 1] = {}, gsum[K] = {};
    uint64_t bcnt[K - 1] = {}, gn[K] = {};
  };
  std::vector<Acc> acc(static_cast<size_t>(nt));
  std::vector<float> row_mean(static_cast<size_t>(T));
  std::vector<uint8_t> row_has(static_cast<size_t>(T));

  sketch_begin();
  ex.rows(T, [&](int t0, int t1, int tid) {
    std::vector<float> buf;
    buf.reserve(kBuf);
    Acc &c = acc[static_cast<size_t>(tid)];
    for (int t = t0; t < t1; ++t) {
      float mn[K] = {}, mx[K] = {};
      int n_group[K] = {};
      double s = 0.0;
      for (int a = 0; a < A; ++a) {
        const size_t i = static_cast<size_t>(t) * A + a;
        if (!ok(i))
          continue;
        const float x = val(i);
        const int g = factor::stat::group_of(rx[i]); // rx 已定向
        mn[g] = n_group[g] ? std::min(mn[g], x) : x;
        mx[g] = n_group[g] ? std::max(mx[g], x) : x;
        ++n_group[g];
        c.gsum[g] += x;
        s += x;
        buf.push_back(x);
        if (buf.size() == kBuf) {
          kll[static_cast<size_t>(tid)].add(buf);
          buf.clear();
        }
      }
      int n = 0;
      for (int k = 0; k < K; ++k) {
        n += n_group[k];
        c.gn[k] += static_cast<uint64_t>(n_group[k]);
      }
      for (int k = 0; k + 1 < K; ++k)
        if (n_group[k] && n_group[k + 1]) {
          c.bsum[k] += 0.5 * (static_cast<double>(mx[k]) + mn[k + 1]);
          ++c.bcnt[k];
        }
      row_has[static_cast<size_t>(t)] = n > 0;
      row_mean[static_cast<size_t>(t)] = n > 0 ? static_cast<float>(s / n) : 0.f;
    }
    if (!buf.empty())
      kll[static_cast<size_t>(tid)].add(buf);
  });
  const math::distribution::Kll &all = sketch_end();
  o = AlphaDist{};
  o.n = all.count();
  if (o.n < 3)
    return;
  const math::distribution::Kll::Moments &mo = all.moments();
  o.mean = static_cast<float>(mo.mean);
  o.sd = static_cast<float>(std::sqrt(std::max(0.0, mo.var)));
  o.skew = static_cast<float>(mo.skew);
  o.kurt = static_cast<float>(mo.kurt);
  o.lo = all.quantile(kAlphaTail), o.hi = all.quantile(1.0f - kAlphaTail);
  Acc tot;
  for (const Acc &c : acc)
    for (int k = 0; k < K; ++k) {
      tot.gsum[k] += c.gsum[k], tot.gn[k] += c.gn[k];
      if (k + 1 < K)
        tot.bsum[k] += c.bsum[k], tot.bcnt[k] += c.bcnt[k];
    }
  for (int k = 0; k < K; ++k) {
    o.share[k] = static_cast<float>(static_cast<double>(tot.gn[k]) / static_cast<double>(o.n));
    o.gmean[k] = tot.gn[k] ? static_cast<float>(tot.gsum[k] / static_cast<double>(tot.gn[k])) : 0.f;
    if (k + 1 < K)
      o.bound[k] = tot.bcnt[k] ? static_cast<float>(tot.bsum[k] / static_cast<double>(tot.bcnt[k])) : (k ? o.bound[k - 1] : o.lo);
  }
  for (int t = 0; t < T; ++t)
    if (row_has[static_cast<size_t>(t)])
      o.series.push_back(row_mean[static_cast<size_t>(t)]);

  sketch_begin();
  const float lo = o.lo, hi = o.hi;
  ex.rows(T, [&](int t0, int t1, int tid) {
    std::vector<float> buf;
    buf.reserve(kBuf);
    for (size_t i = static_cast<size_t>(t0) * A; i < static_cast<size_t>(t1) * A; ++i) {
      if (!ok(i))
        continue;
      const float x = val(i);
      if (x < lo || x > hi)
        continue;
      buf.push_back(x);
      if (buf.size() == kBuf) {
        kll[static_cast<size_t>(tid)].add(buf);
        buf.clear();
      }
    }
    if (!buf.empty())
      kll[static_cast<size_t>(tid)].add(buf);
  });
  o.pdf.fill(sketch_end(), 3);
}

MiniPdf mini_pdf_of(const math::distribution::AggPdf &p) {
  MiniPdf o;
  const int n = static_cast<int>(p.n_pts);
  if (n < 2 || !(p.x[static_cast<size_t>(n - 1)] > p.x[0]))
    return o;
  o.lo = p.x[0], o.hi = p.x[static_cast<size_t>(n - 1)];
  float peak = 0.f;
  int j = 0;
  for (int i = 0; i < kMiniPdfPts; ++i) {
    const float x = o.lo + (o.hi - o.lo) * static_cast<float>(i) / (kMiniPdfPts - 1);
    while (j + 2 < n && p.x[static_cast<size_t>(j + 1)] < x)
      ++j;
    const float x0 = p.x[static_cast<size_t>(j)], x1 = p.x[static_cast<size_t>(j + 1)];
    assert(x1 >= x0 && "PDF x 须升序");
    const float u = x1 > x0 ? std::clamp((x - x0) / (x1 - x0), 0.f, 1.f) : 0.f;
    o.y[i] = std::max(0.f, p.y[static_cast<size_t>(j)] + u * (p.y[static_cast<size_t>(j + 1)] - p.y[static_cast<size_t>(j)]));
    peak = std::max(peak, o.y[i]);
  }
  if (peak > 0.f)
    for (float &y : o.y)
      y /= peak;
  return o;
}

} // namespace alpha::factors
