#include "beta/risk/Study.hpp"

#include "features/schema/MetaCol.hpp" // lab_ok / entry_code / data_valid
#include "features/store/Reader.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/factor/stat/Contract.hpp" // kEoBuy
#include "lib/math/stat/Stat.hpp"       // quantile_sorted

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cmath>
#include <map>
#include <string>

namespace beta::risk {

namespace {

using features::pool::Strip;

// 直读列 (DayCol 之外另起一套: 窗只要这几列)
enum WinCol : size_t { kWTs,
                       kWOpen,
                       kWHigh,
                       kWPre,
                       kWLim,
                       kWCs,
                       kWEo,
                       kWLab, // kH 列 lb_<h>, kHolds 序
                       kWCols = kWLab + kH };

std::vector<size_t> win_cols() {
  const std::vector<size_t> k = features::kline_cols(features::L_1day);
  std::vector<std::string> names = {"pre_close", "lim_dn", "cs_valid", "lb_entry_ok"};
  for (const rule::HoldId h : kHolds)
    names.push_back("lb_" + std::string(rule::hold_token(h)));
  std::vector<features::ColDef> defs;
  for (const std::string &s : names)
    defs.push_back({s.c_str()});
  std::vector<size_t> c = {k[features::kKTs], k[features::kKOpen], k[features::kKHigh]};
  for (const size_t x : features::level_cols(features::TierId::Bar, features::L_1day, defs))
    c.push_back(x);
  assert(c.size() == kWCols);
  return c;
}

Dist dist_of(std::vector<float> &v) {
  std::erase_if(v, [](float x) { return !std::isfinite(x); });
  Dist d;
  d.n = static_cast<uint32_t>(v.size());
  if (v.empty())
    return d;
  std::ranges::sort(v);
  double s = 0.0;
  size_t neg = 0;
  for (const float x : v)
    s += x, neg += x < 0.0f;
  const std::span<const float> sv(v);
  const auto q = [&](double p) { return static_cast<float>(math::quantile_sorted(sv, p)); };
  d.mean = static_cast<float>(s / static_cast<double>(v.size()));
  d.med = q(0.5), d.p5 = q(0.05), d.p25 = q(0.25), d.p75 = q(0.75), d.p95 = q(0.95);
  d.neg = static_cast<float>(static_cast<double>(neg) / static_cast<double>(v.size()));
  return d;
}

} // namespace

std::shared_ptr<const Windows> windows(const features::store::Lib &lib, std::shared_ptr<const Strip> t, std::shared_ptr<const Events> ev,
                                       const features::pool::Cancel *cancel, const features::pool::Tick &tick) {
  const auto cancelled = [&] { return cancel && cancel->load(std::memory_order_relaxed); };
  const size_t E = ev->events.size(), R = t->days(), A = t->A();
  auto w = std::make_shared<Windows>();
  w->events = ev, w->strip = t;
  w->r0.assign(E, -1), w->sub.assign(E, 0), w->cell.assign(E * kW, {}), w->lab.assign(E * kLabs, {});
  // 行 → 落在其上的窗格 (事件 · kW + 窗内位)
  std::vector<std::pair<uint32_t, uint32_t>> at;
  for (size_t e = 0; e < E; ++e) {
    const Event &x = ev->events[e];
    const size_t a = t->axis.sub_of(x.id), up = base::upper(t->dates, x.d);
    if (a == A || up == 0 || x.d > t->dates.back())
      continue;
    const int r0 = static_cast<int>(up) - 1;
    w->r0[e] = r0, w->sub[e] = static_cast<uint16_t>(a);
    for (int k = kLo; k <= kHi; ++k)
      if (const int r = r0 + k; r >= 0 && r < static_cast<int>(R))
        at.push_back({static_cast<uint32_t>(r), static_cast<uint32_t>(e * kW + static_cast<size_t>(k - kLo))});
  }
  const base::Csr<uint32_t> by = base::bucket(R, at, [](const auto &p) { return p.first; }, [](const auto &p) { return p.second; });
  std::vector<uint32_t> rows;
  for (uint32_t r = 0; r < R; ++r)
    if (!by[r].empty())
      rows.push_back(r);

  const features::store::Reader rd(lib);
  const std::vector<size_t> cols = win_cols();
  base::exec::ForkJoin ex(base::exec::fit(rows.size()));
  std::vector<features::store::Reader::DayColumns> dc(static_cast<size_t>(ex.threads()));
  for (features::store::Reader::DayColumns &c : dc)
    c.bind(A, features::L_1day, cols);
  if (tick.begin)
    tick.begin(rows.size());
  ex.tasks(static_cast<int>(rows.size()), [&](int i, int tid) {
    if (cancelled())
      return;
    features::store::Reader::DayColumns &c = dc[static_cast<size_t>(tid)];
    const uint32_t r = rows[static_cast<size_t>(i)];
    rd.read(t->dates[r], c);
    for (const uint32_t g : by[r]) {
      const size_t e = g / kW, a = w->sub[e];
      const int k = static_cast<int>(g % kW) + kLo;
      const bool ts = features::metacol::data_valid(c.at(0, kWTs, a)), gate = ts && features::metacol::data_valid(c.at(0, kWCs, a));
      w->cell[g] = {c.at(0, kWOpen, a), c.at(0, kWHigh, a), c.at(0, kWLim, a), c.at(0, kWPre, a), static_cast<uint8_t>(ts), features::metacol::entry_code(gate, c.get(0, kWEo, a))};
      if (k < kLabLo || k >= kLabLo + kLabs)
        continue;
      Lab &l = w->lab[e * kLabs + static_cast<size_t>(k - kLabLo)];
      for (int h = 0; h < kH; ++h) {
        const features::FeatureFloat x = c.get(0, kWLab + static_cast<size_t>(h), a);
        l.lv[h] = features::metacol::lab_ok(gate, x, x, false) ? static_cast<float>(x) : kNaN;
      }
    }
    if (tick.step)
      tick.step();
  });
  if (cancelled() || rd.stale())
    return nullptr;
  return w;
}

std::vector<double> bench(const Strip &t, const features::pool::Picks *pk, features::PoolId p) {
  const size_t R = t.days(), A = t.A();
  std::vector<double> b(R, 1.0);
  for (size_t r = 1; r < R; ++r) {
    double s = 0.0;
    size_t n = 0;
    const auto add = [&](size_t a) {
      const float g0 = t.grow[(r - 1) * A + a], g1 = t.grow[r * A + a];
      if (g0 > 0.0f && g1 > 0.0f)
        s += static_cast<double>(g1) / g0 - 1.0, ++n;
    };
    if (pk)
      for (const features::pool::Aid a : pk->of(p, t.dates[r]))
        add(a);
    else
      for (size_t a = 0; a < A; ++a)
        if (t.cls[(r - 1) * A + a] != features::pool::kOut)
          add(a);
    b[r] = b[r - 1] * (1.0 + (n ? s / static_cast<double>(n) : 0.0));
  }
  return b;
}

Study study(const Windows &w, std::span<const double> bm, const features::pool::Picks *pk, const Filter &f) {
  const Events &ev = *w.events;
  const Strip &t = *w.strip;
  const int R = static_cast<int>(t.days());
  const size_t A = t.A();
  assert(bm.size() == static_cast<size_t>(R) && (f.pool == features::kAllPool) == !pk);
  const double tax[kViews] = {f.fee.tax(rule::kSell), f.fee.tax(rule::kBuy) + f.fee.tax(rule::kSell)};
  const auto g = [&](int r, size_t a) { return static_cast<double>(t.grow[static_cast<size_t>(r) * A + a]); };
  Study out;
  out.conds.resize(kCondCount);
  for (size_t c = 0; c < kCondCount; ++c) {
    CondStat &cs = out.conds[c];
    out.lo[c] = static_cast<uint32_t>(out.rows.size());
    std::vector<float> car[kRefs][kCarW];
    std::map<int, uint32_t> years;
    uint32_t stuck = 0, susp = 0;
    for (uint32_t e = ev.lo[c]; e < ev.lo[c + 1]; ++e) {
      const Event &x = ev.events[e];
      const int r0 = w.r0[e];
      if (r0 < 0) {
        ++cs.outside;
        continue;
      }
      const int b = r0 + f.shift;
      const size_t a = w.sub[e];
      const int y = base::year_of(x.d);
      if (b < 0 || !(w.at(e, f.shift).pre > 0.0f) || !(f.boards >> x.board & 1) || (f.period == kPeriodIn && y >= f.split) || (f.period == kPeriodOut && y < f.split))
        continue;
      if (pk) {
        const std::span<const features::pool::Aid> m = pk->of(f.pool, t.dates[static_cast<size_t>(b)]);
        if (!std::ranges::binary_search(m, static_cast<features::pool::Aid>(a)))
          continue;
      }
      Row &row = out.rows.emplace_back();
      row.ev = e;
      std::fill_n(&row.y[0][0][0][0], sizeof(row.y) / sizeof(float), kNaN);
      const auto ret = [&](int r0_, int r1) { return static_cast<float>(g(r1, a) / g(r0_, a) - 1.0); };
      const auto bret = [&](int r0_, int r1) { return static_cast<float>(bm[static_cast<size_t>(r1)] / bm[static_cast<size_t>(r0_)] - 1.0); };
      for (int v = 0; v < kViews; ++v) {
        const int bv = b + v, k0 = bv - r0;
        if (bv >= R || (v == kViewBuy && !(w.at(e, k0).eo & factor::stat::kEoBuy)))
          continue;
        const Lab &l = w.lab_at(e, k0);
        const float tx = static_cast<float>(tax[v]);
        for (int h = 0; h < kH; ++h) {
          const int n = rule::hold_days(kHolds[h]);
          if (bv + n >= R)
            continue;
          const bool open = rule::hold_kind(kHolds[h]) == rule::HoldKind::Open;
          // 首个可交易: 标签 (超额减到名义平仓日)
          const float first = l.lv[h] - tx;
          row.y[v][kExitFirst][kRaw][h] = first;
          row.y[v][kExitFirst][kExcess][h] = open ? kNaN : first - bret(bv, bv + n);
          // 首个可交易收盘: 名义平仓日 (T+1O = 次日) 起首个收盘可卖的日; 到 bv + kSettle 仍不可卖 → 其收盘结清
          int x1 = -1;
          for (int r = bv + n; r <= bv + kSettle && r < R; ++r)
            if (w.at(e, r - r0).eo & factor::stat::kEoSell) {
              x1 = r;
              break;
            }
          if (x1 < 0 && bv + kSettle < R)
            x1 = bv + kSettle;
          if (x1 >= 0) {
            row.y[v][kExitClose][kRaw][h] = ret(bv, x1) - tx;
            row.y[v][kExitClose][kExcess][h] = ret(bv, x1) - tx - bret(bv, x1);
          }
        }
      }
      // 持有: 次日开盘 / 首个可卖日 (窗内位 = 行 − r0)
      if (b + 1 < R) {
        const Cell &c1 = w.at(e, f.shift + 1), &c0 = w.at(e, f.shift);
        row.stuck = !c1.ts ? 2 : c1.open <= c0.lim ? 1
                                                   : 0;
        ++cs.next_n, stuck += row.stuck != 0, susp += row.stuck == 2;
      }
      for (int k = 1; k <= kPost; ++k) {
        if (b + k >= R)
          break;
        const Cell &ck = w.at(e, f.shift + k), &cp = w.at(e, f.shift + k - 1);
        if (ck.ts && !(ck.high <= cp.lim)) {
          row.sell = static_cast<int8_t>(k);
          break;
        }
        if (k == kPost)
          row.sell = 0;
      }
      if (row.sell >= 0)
        ++cs.sell_n, ++cs.sell[sell_bin(row.sell)];
      for (int k = -kPre; k <= kCar; ++k)
        if (const int r = b + k; r >= 0 && r < R) {
          car[kRaw][k + kPre].push_back(ret(b, r));
          car[kExcess][k + kPre].push_back(ret(b, r) - bret(b, r));
        }
      ++cs.events, ++years[y];
    }
    const uint32_t lo = out.lo[c], hi = static_cast<uint32_t>(out.rows.size());
    std::vector<float> v;
    for (int vw = 0; vw < kViews; ++vw)
      for (int ga = 0; ga < kExits; ++ga)
        for (int rf = 0; rf < kRefs; ++rf)
          for (int h = 0; h < kH; ++h) {
            v.clear();
            for (uint32_t i = lo; i < hi; ++i)
              v.push_back(out.rows[i].y[vw][ga][rf][h]);
            cs.d[vw][ga][rf][h] = dist_of(v);
          }
    if (cs.next_n) {
      cs.stuck = static_cast<float>(stuck) / static_cast<float>(cs.next_n);
      cs.susp = static_cast<float>(susp) / static_cast<float>(cs.next_n);
    }
    for (int rf = 0; rf < kRefs; ++rf)
      for (int k = 0; k < kCarW; ++k) {
        const Dist d = dist_of(car[rf][k]);
        cs.car[rf][kBandMed][k] = d.med, cs.car[rf][kBandLo][k] = d.p25, cs.car[rf][kBandHi][k] = d.p75;
      }
    cs.years.assign(years.begin(), years.end());
  }
  out.lo[kCondCount] = static_cast<uint32_t>(out.rows.size());
  return out;
}

} // namespace beta::risk
