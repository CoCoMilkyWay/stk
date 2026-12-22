#include "beta/risk/Study.hpp"

#include "features/schema/MetaCol.hpp" // entry_code / data_valid
#include "features/store/Reader.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/factor/stat/Contract.hpp" // kEoSell
#include "lib/math/stat/Stat.hpp"       // quantile_sorted

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cmath>
#include <map>

namespace beta::risk {

namespace {

using features::pool::Strip;

// 直读列 (DayCol 之外另起一套: 窗只要这几列)
enum WinCol : size_t { kWTs,
                       kWOpen,
                       kWHigh,
                       kWClose,
                       kWPre,
                       kWLim,
                       kWCs,
                       kWEo,
                       kWCols };

std::vector<size_t> win_cols() {
  const std::vector<size_t> k = features::kline_cols(features::L_1day);
  constexpr features::ColDef kTail[] = {{"pre_close"}, {"lim_dn"}, {"cs_valid"}, {"lb_entry_ok"}};
  std::vector<size_t> c = {k[features::kKTs], k[features::kKOpen], k[features::kKHigh], k[features::kKClose]};
  for (const size_t x : features::level_cols(features::TierId::Bar, features::L_1day, kTail))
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
  w->b.assign(E, -1), w->sub.assign(E, 0), w->cell.assign(E * kW, {}), w->night.assign(R * A, kNaN);
  // 行 → 落在其上的窗格 (事件 · kW + 窗内位)
  std::vector<std::pair<uint32_t, uint32_t>> at;
  for (size_t e = 0; e < E; ++e) {
    const Event &x = ev->events[e];
    const Doc &d = ev->docs[ev->of[e][0]];
    const size_t a = t->axis.sub_of(x.id), cut = d.minute >= kAfterClose ? base::upper(t->dates, d.d) : base::lower(t->dates, d.d); // cut = 反应日行
    if (a == A || cut == 0 || cut >= R)
      continue;
    const int b = static_cast<int>(cut) - 1;
    w->b[e] = b, w->sub[e] = static_cast<uint16_t>(a);
    for (int k = 0; k < kW && b + k < static_cast<int>(R); ++k)
      at.push_back({static_cast<uint32_t>(b + k), static_cast<uint32_t>(e * kW + static_cast<size_t>(k))});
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
    // 隔夜 = 开盘 / 前收 = 日收益 (后复权收盘之比) × 开盘 / 收盘
    if (r > 0)
      for (size_t a = 0; a < A; ++a) {
        const float o = c.at(0, kWOpen, a), cl = c.at(0, kWClose, a), g0 = t->grow[(r - 1) * A + a], g1 = t->grow[r * A + a];
        if (features::metacol::data_valid(c.at(0, kWTs, a)) && o > 0.0f && cl > 0.0f && g0 > 0.0f && g1 > 0.0f)
          w->night[r * A + a] = static_cast<float>(static_cast<double>(g1) / g0 * o / cl - 1.0);
      }
    for (const uint32_t g : by[r]) {
      const size_t a = w->sub[g / kW];
      const bool ts = features::metacol::data_valid(c.at(0, kWTs, a)), gate = ts && features::metacol::data_valid(c.at(0, kWCs, a));
      w->cell[g] = {c.at(0, kWOpen, a), c.at(0, kWHigh, a), c.at(0, kWLim, a), c.at(0, kWPre, a), static_cast<uint8_t>(ts), features::metacol::entry_code(gate, c.get(0, kWEo, a))};
    }
    if (tick.step)
      tick.step();
  });
  if (cancelled() || rd.stale())
    return nullptr;
  return w;
}

Bench bench(const Windows &w, const features::pool::Picks *pk, features::PoolId p) {
  const Strip &t = *w.strip;
  const size_t R = t.days(), A = t.A();
  Bench b{std::vector<double>(R, 1.0), std::vector<float>(R, kNaN)};
  for (size_t r = 1; r < R; ++r) {
    double s = 0.0, sn = 0.0;
    size_t n = 0, nn = 0;
    const auto add = [&](size_t a) {
      const float g0 = t.grow[(r - 1) * A + a], g1 = t.grow[r * A + a], x = w.night[r * A + a];
      if (g0 > 0.0f && g1 > 0.0f)
        s += static_cast<double>(g1) / g0 - 1.0, ++n;
      if (std::isfinite(x))
        sn += x, ++nn;
    };
    if (pk)
      for (const features::pool::Aid a : pk->of(p, t.dates[r]))
        add(a);
    else
      for (size_t a = 0; a < A; ++a)
        if (t.cls[(r - 1) * A + a] != features::pool::kOut)
          add(a);
    b.close[r] = b.close[r - 1] * (1.0 + (n ? s / static_cast<double>(n) : 0.0));
    if (nn)
      b.night[r] = static_cast<float>(sn / static_cast<double>(nn));
  }
  return b;
}

Study study(const Windows &w, const Bench &bm, const features::pool::Picks *pk, const Filter &f) {
  const Events &ev = *w.events;
  const Strip &t = *w.strip;
  const int R = static_cast<int>(t.days());
  const size_t A = t.A();
  assert(bm.close.size() == static_cast<size_t>(R) && (f.pool == features::kAllPool) == !pk);
  const float tx = static_cast<float>(f.fee.tax(rule::kSell));
  const auto g = [&](int r, size_t a) { return static_cast<double>(t.grow[static_cast<size_t>(r) * A + a]); };
  const auto bret = [&](int r0, int r1) { return static_cast<float>(bm.close[static_cast<size_t>(r1)] / bm.close[static_cast<size_t>(r0)] - 1.0); };
  Study out;
  out.conds.resize(kCondCount);
  for (size_t c = 0; c < kCondCount; ++c) {
    CondStat &cs = out.conds[c];
    out.lo[c] = static_cast<uint32_t>(out.rows.size());
    std::vector<float> car[kCarW];
    std::map<int, uint32_t> years;
    uint32_t fills[kH][3] = {}; // [持有期][可卖 / 封跌停 / 停牌]
    for (uint32_t e = ev.lo[c]; e < ev.lo[c + 1]; ++e) {
      const Event &x = ev.events[e];
      const int b = w.b[e];
      if (b < 0) {
        ++cs.outside;
        continue;
      }
      const size_t a = w.sub[e];
      if (!(w.at(e, 0).pre > 0.0f))
        continue;
      if (pk) {
        const std::span<const features::pool::Aid> m = pk->of(f.pool, t.dates[static_cast<size_t>(b)]);
        if (!std::ranges::binary_search(m, static_cast<features::pool::Aid>(a)))
          continue;
      }
      Row &row = out.rows.emplace_back();
      row.ev = e;
      std::fill_n(&row.y[0][0], sizeof(row.y) / sizeof(float), kNaN);
      std::fill_n(row.fill, kH, kFillNa);
      const auto ret = [&](int r0, int r1) { return static_cast<float>(g(r1, a) / g(r0, a) - 1.0); };
      // 行 r (窗内) 的开盘 / 跌停价 自 b 收盘起的收益 (前收 = 行 r − 1 的次日前收)
      const auto at_px = [&](int r, float px) { return static_cast<float>(g(r - 1, a) / g(b, a)) * (px / w.at(e, r - 1 - b).pre) - 1.0f; };
      for (int h = 0; h < kH; ++h) {
        const Term &tm = kTerms[static_cast<size_t>(h)];
        const int n = tm.n, st = settle_of(tm);
        if (b + n >= R)
          continue;
        // 名义价点 (窗内位 = 行 − b): 毛 + 成交状态; 基准到名义平仓时点 (T+1O = 基准隔夜)
        float m;
        const Cell &cn = w.at(e, n), &cp = w.at(e, n - 1);
        if (tm.open) {
          m = bm.night[static_cast<size_t>(b + n)];
          row.fill[h] = !cn.ts ? kFillHalt : cn.open <= cp.lim ? kFillLimit
                                                               : kFillOk;
          if (cn.ts && cn.open > 0.0f && cp.pre > 0.0f)
            row.y[kGross][h] = at_px(b + n, cn.open) - m;
        } else {
          m = bret(b, b + n);
          row.fill[h] = !cn.ts ? kFillHalt : !(cn.eo & factor::stat::kEoSell) ? kFillLimit
                                                                              : kFillOk;
          row.y[kGross][h] = ret(b, b + n) - m;
        }
        ++fills[h][row.fill[h]];
        // 净 · 首个可交易 (日线近似): 名义价点可卖即其价; 否则逐日 开盘 > 跌停 → 开盘价, 最高 > 跌停 → 跌停价; 到结清日仍不可卖 → 其收盘
        float first = kNaN;
        if (row.fill[h] == kFillOk)
          first = tm.open ? at_px(b + n, cn.open) : ret(b, b + n);
        else
          for (int r = b + n + (tm.open ? 0 : 1); r <= b + st && r < R; ++r) {
            const Cell &cr = w.at(e, r - b), &p = w.at(e, r - 1 - b);
            const bool up = cr.ts && p.pre > 0.0f;
            if (up && (!std::isfinite(p.lim) || cr.open > p.lim)) { // 无跌停限制 = 开盘即可卖
              first = at_px(r, cr.open);
              break;
            }
            if (up && cr.high > p.lim) {
              first = at_px(r, p.lim);
              break;
            }
            if (r == b + st)
              first = ret(b, r);
          }
        row.y[kFirst][h] = first - tx - m;
        // 净 · 首个可交易收盘: 名义平仓日 (T+1O = 次日) 起首个收盘可卖的日; 到结清日仍不可卖 → 其收盘结清
        int x1 = -1;
        for (int r = b + n; r <= b + st && r < R; ++r)
          if (w.at(e, r - b).eo & factor::stat::kEoSell) {
            x1 = r;
            break;
          }
        if (x1 < 0 && b + st < R)
          x1 = b + st;
        if (x1 >= 0)
          row.y[kClose][h] = ret(b, x1) - tx - bret(b, x1);
      }
      // 首个可卖日
      for (int k = 1; k <= kPost; ++k) {
        if (b + k >= R)
          break;
        const Cell &ck = w.at(e, k), &cp = w.at(e, k - 1);
        if (ck.ts && !(ck.high <= cp.lim)) {
          row.sell = static_cast<int8_t>(k);
          break;
        }
        if (k == kPost)
          row.sell = 0;
      }
      if (row.sell >= 0)
        ++cs.sell_n, ++cs.sell[sell_bin(row.sell)];
      for (int k = -kPre; k <= kMaxDays; ++k)
        if (const int r = b + k; r >= 0 && r < R)
          car[k + kPre].push_back(ret(b, r) - bret(b, r));
      ++cs.events, ++years[base::year_of(x.d)];
    }
    const uint32_t lo = out.lo[c], hi = static_cast<uint32_t>(out.rows.size());
    std::vector<float> v;
    for (int ln = 0; ln < kLines; ++ln)
      for (int h = 0; h < kH; ++h) {
        v.clear();
        for (uint32_t i = lo; i < hi; ++i)
          v.push_back(out.rows[i].y[ln][h]);
        cs.d[ln][h] = dist_of(v);
      }
    for (int h = 0; h < kH; ++h) {
      const uint32_t n = fills[h][kFillOk] + fills[h][kFillLimit] + fills[h][kFillHalt];
      cs.ok[h] = n ? static_cast<float>(fills[h][kFillOk]) / static_cast<float>(n) : kNaN;
      cs.halt[h] = n ? static_cast<float>(fills[h][kFillHalt]) / static_cast<float>(n) : kNaN;
    }
    for (int k = 0; k < kCarW; ++k) {
      const Dist d = dist_of(car[k]);
      cs.car[kBandMed][k] = d.med, cs.car[kBandLo][k] = d.p25, cs.car[kBandHi][k] = d.p75;
    }
    cs.years.assign(years.begin(), years.end());
  }
  out.lo[kCondCount] = static_cast<uint32_t>(out.rows.size());
  return out;
}

} // namespace beta::risk
