#include "beta/engine/risk/Study.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "data/engine/asset/Notice.hpp"       // react_at
#include "features/engine/schema/MetaCol.hpp" // entry_code / data_valid
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/read/Reader.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/factor/stat/model/Mode.hpp" // kEoSell
#include "lib/math/stat/Stat.hpp"         // quantile_sorted / median

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <map>
#include <span>
#include <type_traits>
#include <unordered_map>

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

Dist dist_of(std::span<float> v) {
  const auto end = std::partition(v.begin(), v.end(), [](float x) { return std::isfinite(x); });
  v = v.first(static_cast<size_t>(end - v.begin()));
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

// 日对数收益每格只取一次。按原日期序累加窗口, 避免滚动减法的误差改变分档边界。
std::vector<float> volatility(const Strip &t, base::exec::ForkJoin &ex) {
  const size_t A = t.A(), R = t.days();
  std::vector<float> out(R * A, kNaN);
  ex.rows(static_cast<int>(A), [&](int a0, int a1, int) {
    std::vector<double> ret(R);
    std::vector<int> count(R);
    for (int a = a0; a < a1; ++a)
      for (size_t b = 1; b < R; ++b) {
        const size_t i = b * A + static_cast<size_t>(a);
        const float g0 = t.grow[i - A], g1 = t.grow[i];
        const bool ok = t.eo[i] && g0 > 0.0f && g1 > 0.0f;
        ret[b] = ok ? std::log(static_cast<double>(g1) / g0) : 0.0;
        count[b] = count[b - 1] + ok;
        const size_t lo = b > kVolDays ? b - kVolDays : 0;
        const int n = count[b] - count[lo];
        if (n < kVolMin)
          continue;
        double s = 0.0, s2 = 0.0;
        for (size_t j = lo + 1; j <= b; ++j)
          s += ret[j], s2 += ret[j] * ret[j];
        const double m = s / n;
        out[i] = static_cast<float>(std::sqrt(std::max(0.0, s2 / n - m * m)));
      }
  });
  return out;
}

} // namespace

std::shared_ptr<const Windows> windows(const features::store::Lib &lib, std::shared_ptr<const Strip> t, std::shared_ptr<const Events> ev,
                                       const std::atomic<bool> &cancel, base::Progress &prog) {
  const auto cancelled = [&] { return cancel.load(std::memory_order_relaxed); };
  const size_t E = ev->events.size(), R = t->days(), A = t->A();
  auto w = std::make_shared<Windows>();
  w->events = ev, w->strip = t;
  w->win.assign(E, kNoWin), w->night.assign(R * A, kNaN);
  std::unordered_map<uint64_t, uint32_t> key; // (基准行, 轴下标) → 窗
  for (size_t e = 0; e < E; ++e) {
    const Event &x = ev->events[e];
    const Doc &d = ev->docs[ev->of[e][0]];
    const size_t a = t->axis.sub_of(x.id), cut = data::asset::react_at(t->dates, d.d, d.minute); // cut = 反应日行
    if (a == A || cut == 0 || cut >= R)
      continue;
    const int b = static_cast<int>(cut) - 1;
    const auto [it, fresh] = key.try_emplace(static_cast<uint64_t>(b) << 16 | a, static_cast<uint32_t>(w->wins()));
    if (fresh)
      w->wb.push_back(b), w->ws.push_back(static_cast<uint16_t>(a));
    w->win[e] = it->second;
  }
  // 按基准行分桶。行 r 覆盖的窗恰是基准行 [r - kW + 1, r] 的连续一段。
  const size_t W = w->wins();
  w->cell.assign(W * kW, {});
  std::vector<uint32_t> wins(W);
  for (uint32_t v = 0; v < W; ++v)
    wins[v] = v;
  const auto row = [&](uint32_t v) { return w->wb[v]; };
  const auto id = [](uint32_t v) { return v; };
  const auto by = base::bucket(R, wins, row, id);
  const auto first = [&](uint32_t r) { return by.off[r >= kW ? r - kW + 1 : 0]; };
  std::vector<uint32_t> rows;
  for (uint32_t r = 0; r < R; ++r)
    if (by.off[r + 1] != first(r))
      rows.push_back(r);

  const features::store::Reader rd(lib);
  const std::vector<size_t> cols = win_cols();
  base::exec::ForkJoin ex(base::exec::fit(rows.size()));
  std::vector<features::store::Reader::DayColumns> dc(static_cast<size_t>(ex.threads()));
  for (features::store::Reader::DayColumns &c : dc)
    c.bind(A, features::L_1day, cols);
  prog.begin(base::Phase::Loading, rows.size());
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
    for (uint32_t i = first(r); i < by.off[r + 1]; ++i) {
      const size_t v = by.v[i], a = w->ws[v], g = v * kW + (r - static_cast<uint32_t>(w->wb[v]));
      const bool ts = features::metacol::data_valid(c.at(0, kWTs, a)), gate = ts && features::metacol::data_valid(c.at(0, kWCs, a));
      w->cell[g] = {c.at(0, kWOpen, a), c.at(0, kWHigh, a), c.at(0, kWLim, a), c.at(0, kWPre, a), static_cast<uint8_t>(ts), features::metacol::entry_code(gate, c.get(0, kWEo, a))};
    }
    prog.publish(1);
  });
  if (cancelled() || rd.stale())
    return nullptr;
  std::erase_if(wins, [&](uint32_t v) { return !(w->at(v, 0).pre > 0.0f); });
  w->by_base = base::bucket(R, wins, row, id);
  for (size_t e = 0; e < E; ++e)
    if (const uint32_t v = w->win[e]; v != kNoWin && w->at(v, 0).pre > 0.0f)
      ++w->market[ev->events[e].cond];
  w->vol = volatility(*t, ex);
  return w;
}

namespace {

// 波动 v 所在档 (cut = kVolBins − 1 个升序切点; 缺 → 全体组)
int group_of(float v, const float *cut) {
  if (!std::isfinite(v))
    return kAllGroup;
  int g = 0;
  while (g < kVolBins - 1 && v > cut[g])
    ++g;
  return g;
}

} // namespace

void smooth(const float *y, float *out) {
  float v[2 * (kMaxDays / 10) + 1];
  for (int h = 0; h < kH; ++h) {
    const int k = h / 10;
    size_t n = 0;
    for (int j = std::max(1, h - k); j <= std::min(kH - 1, h + k); ++j)
      if (std::isfinite(y[j]))
        v[n++] = y[j];
    out[h] = k == 0 || !n ? y[h] : static_cast<float>(math::median(std::span<float>(v, n)));
  }
}

features::PoolId member_pool(features::PoolId p) {
  if (p == features::kAllPool)
    return p;
  const auto pools = features::store::feature_pools();
  const auto spec = features::pool::unweighted(pools[p].spec);
  for (features::PoolId i = 1; i < p; ++i)
    if (features::pool::unweighted(pools[i].spec) == spec)
      return i;
  return p;
}

Bench bench(const Windows &w, const features::pool::Picks *pk, features::PoolId p, base::exec::ForkJoin &ex) {
  using features::pool::Aid;
  const Strip &t = *w.strip;
  const int R = static_cast<int>(t.days());
  const size_t A = t.A();
  assert((p == features::kAllPool) == !pk);
  Bench o;
  o.groups.resize(t.days() * kGroups);
  o.of.resize(w.wins());
  struct Scratch {
    std::vector<Aid> members, bins[kVolBins];
    std::vector<uint32_t> wins;
    std::vector<float> values;
  };
  std::vector<Scratch> scratch(static_cast<size_t>(ex.threads()));
  ex.tasks(R, [&](int b, int tid) {
    const size_t r = static_cast<size_t>(b);
    if (w.by_base[r].empty())
      return;
    auto &[members, bins, wins, values] = scratch[static_cast<size_t>(tid)];
    members.clear();
    each_member(t, pk, p, r, [&](size_t a) { members.push_back(static_cast<Aid>(a)); });
    wins.clear();
    for (const uint32_t v : w.by_base[r])
      if (!pk || std::ranges::binary_search(members, w.ws[v]))
        wins.push_back(v);
    if (wins.empty())
      return;

    const float *vol = w.vol.data() + r * A;
    values.clear();
    for (const Aid a : members)
      if (std::isfinite(vol[a]))
        values.push_back(vol[a]);
    std::ranges::sort(values);
    float cut[kVolBins - 1];
    for (int q = 0; q < kVolBins - 1; ++q)
      cut[q] = values.empty() ? kNaN : values[values.size() * static_cast<size_t>(q + 1) / kVolBins];
    auto *groups = o.groups.data() + r * kGroups;
    for (const uint32_t v : wins) {
      auto &g = groups[group_of(vol[w.ws[v]], cut)];
      if (!g)
        g = std::make_unique_for_overwrite<Baseline>();
      o.of[v] = g.get();
    }
    for (auto &bin : bins)
      bin.clear();
    for (const Aid a : members)
      if (const int g = group_of(vol[a], cut); g != kAllGroup && groups[g])
        bins[g].push_back(a);

    const float *base = t.grow.data() + r * A;
    for (int g = 0; g < kGroups; ++g) {
      if (!groups[g])
        continue;
      Baseline &dst = *groups[g];
      const auto &mem = g == kAllGroup ? members : bins[g];
      values.resize(mem.size());
      for (int k = std::max(-b, -kPre); k < kW && b + k < R; ++k) {
        const float *close = t.grow.data() + static_cast<size_t>(b + k) * A;
        for (size_t j = 0; j < mem.size(); ++j) {
          const Aid a = mem[j];
          values[j] = base[a] > 0.0f && close[a] > 0.0f ? static_cast<float>(static_cast<double>(close[a]) / base[a] - 1.0) : kNaN;
        }
        dst.ret[k + kPre] = static_cast<float>(math::median(values));
      }
      for (int d = 1; d <= kPlanDays && b + d < R; ++d) {
        const float *prev = base + static_cast<size_t>(d - 1) * A, *night = w.night.data() + (r + d) * A;
        for (size_t j = 0; j < mem.size(); ++j) {
          const Aid a = mem[j];
          values[j] = base[a] > 0.0f && prev[a] > 0.0f ? static_cast<float>(static_cast<double>(prev[a]) / base[a] * (1.0 + night[a]) - 1.0) : kNaN;
        }
        dst.open[d] = static_cast<float>(math::median(values));
      }
    }
  });
  return o;
}

namespace {

// 相邻列成块收集, 同一事件的路径只寻址一次。列内保留事件日序, 分期直接切片。
template <class Read, class Write>
void columns(base::exec::ForkJoin &ex, const Study &st, int width, Read read, Write write, const bool *enabled = nullptr) {
  constexpr int kBlock = 8;
  const int blocks = (width + kBlock - 1) / kBlock;
  std::vector<std::vector<float>> scratch(static_cast<size_t>(ex.threads()));
  ex.tasks(static_cast<int>(kCondCount) * blocks, [&](int t, int tid) {
    const size_t c = static_cast<size_t>(t / blocks);
    const int j = t % blocks * kBlock, count = std::min(kBlock, width - j);
    const uint32_t lo = st.lo[c], n = st.lo[c + 1] - lo;
    if (!n || (enabled && !enabled[c]))
      return;
    auto &buf = scratch[static_cast<size_t>(tid)];
    if (buf.size() < size_t{n} * count)
      buf.resize(size_t{n} * count);
    for (uint32_t i = 0; i < n; ++i) {
      const float *src = read(c, lo + i);
      for (int k = 0; k < count; ++k)
        buf[size_t{n} * k + i] = src[j + k];
    }
    for (int k = 0; k < count; ++k)
      write(c, j + k, std::span<float>(buf.data() + size_t{n} * k, n));
  });
}

float trough(const float *med, float *curve, int &at) {
  smooth(med, curve);
  float drop = kNaN;
  for (int h = 0; h < kH; ++h)
    if (std::isfinite(curve[h]) && !(curve[h] >= drop))
      drop = curve[h], at = h;
  return drop;
}

void classify(CondStat &cs, const CondDef &def) {
  cs.sell1 = cs.sell_n ? static_cast<float>(cs.sell[0]) / static_cast<float>(cs.sell_n) : kNaN;
  cs.open1 = cs.gross[0].med;
  for (auto &line : cs.curve)
    std::ranges::fill(line, kNaN);
  if (cs.market < kMinEvents || !cs.events)
    return;
  float gm[kH];
  for (int h = 0; h < kH; ++h)
    gm[h] = cs.gross[h].med;
  float *gs = cs.curve[0];
  cs.drop = trough(gm, gs, cs.trough);
  cs.severe = cs.sell1 < kSevereSell;
  // 短窗组合不拿远期谷底定档。中位虽跌、均值却为正的反弹型样本不挂牌。
  if (def.gate != Gate::None) {
    const Dist &d = cs.gross[20];
    if (d.n >= kMinEvents && d.neg >= kJointNeg && d.mean < 0 && d.med <= kMidDrop) {
      cs.strength = d.med <= kStrongDrop ? kStrong : kMidStrength;
      cs.release = def.hold;
    }
    return;
  }
  cs.strength = cs.drop <= kStrongDrop ? kStrong : cs.drop <= kMidDrop ? kMidStrength
                                                                       : kWeak;
  if (cs.strength < kMidStrength)
    return;
  float low = kNaN;
  cs.release_left = cs.trough;
  cs.release_block = 0;
  for (int h = kH - 1; h >= 0; --h) {
    if (std::isfinite(gs[h]) && !(gs[h] >= low))
      low = gs[h];
    if (h <= cs.trough && gs[h] - low < kReleaseLeft)
      cs.release_left = h;
    if (!cs.release_block && std::isfinite(cs.ok[h]) && 1.0f - cs.ok[h] > kReleaseBlock)
      cs.release_block = h + 1;
  }
  cs.release = std::max(cs.release_left, cs.release_block);
}

template <class Read>
void plan_stats(base::exec::ForkJoin &ex, Study &st, Read read) {
  bool enabled[kCondCount];
  for (size_t c = 0; c < kCondCount; ++c)
    enabled[c] = st.conds[c].strength >= kMidStrength;
  columns(ex, st, kPlans, read, [&](size_t c, int q, std::span<float> v) { st.conds[c].plan[q] = static_cast<float>(math::median(v)); }, enabled);
  for (CondStat &cs : st.conds)
    if (cs.strength >= kMidStrength)
      for (int q = 0; q < kPlans; ++q)
        if (std::isfinite(cs.plan[q]) && (cs.best < 0 || cs.plan[q] > cs.plan[cs.best]))
          cs.best = q;
}

template <bool Page, class Get>
void fills(const Windows &w, Study &out, Get path, base::exec::ForkJoin &ex) {
  ex.tasks(static_cast<int>(kCondCount), [&](int ci, int) {
    const size_t c = static_cast<size_t>(ci);
    CondStat &cs = out.conds[c];
    std::map<int, uint32_t> years;
    uint32_t count[kH][3]{};
    for (uint32_t i = out.lo[c]; i < out.lo[c + 1]; ++i) {
      const Holding &p = path(i);
      for (int h = 0; h < kH; ++h)
        if (p.fill[h] != kFillNa)
          ++count[h][static_cast<size_t>(p.fill[h])];
      if (p.sell >= 0)
        ++cs.sell_n, ++cs.sell[sell_bin(p.sell)];
      if constexpr (Page)
        ++years[base::year_of(w.events->events[out.rows[i]].d)];
    }
    if constexpr (Page)
      cs.years.assign(years.begin(), years.end());
    for (int h = 0; h < kH; ++h) {
      const auto &f = count[h];
      const uint32_t n = f[kFillOk] + f[kFillLimit] + f[kFillHalt];
      cs.ok[h] = n ? static_cast<float>(f[kFillOk]) / static_cast<float>(n) : kNaN;
      if constexpr (Page)
        cs.halt[h] = n ? static_cast<float>(f[kFillHalt]) / static_cast<float>(n) : kNaN;
    }
  });
}

void page_stats(const Windows &w, Study &out, size_t npaths, base::exec::ForkJoin &ex) {
  const Paths &ps = *out.paths;
  const auto path = [&](uint32_t i) -> const Path & { return out.path_of(w, out.rows[i]); };
  fills<true>(w, out, path, ex);
  const auto car = [&](size_t c, int j, const Dist &d) {
    auto &y = out.conds[c].car;
    y[kBandMed][j] = d.med, y[kBandLo][j] = d.p25, y[kBandHi][j] = d.p75;
  };
  for (CondStat &cs : out.conds) {
    for (auto &band : cs.car)
      std::ranges::fill(band, kNaN);
    std::ranges::fill(cs.plan, kNaN);
    std::ranges::fill(cs.net, kNaN);
  }
  columns(ex, out, kH, [&](size_t, uint32_t i) { return path(i).gross; }, [&](size_t c, int h, std::span<float> v) {
    Dist &d = out.conds[c].gross[h];
    d = dist_of(v);
    if (h)
      car(c, kPre + h, d); });
  columns(ex, out, kPre + 1, [&](size_t, uint32_t i) { return path(i).pre; }, [&](size_t c, int j, std::span<float> v) { car(c, j, dist_of(v)); });
  ex.tasks(static_cast<int>(kCondCount), [&](int ci, int) { classify(out.conds[static_cast<size_t>(ci)], kConds[ci]); });
  plan_stats(ex, out, [&](size_t, uint32_t i) { return path(i).plan; });
  bool enabled[kCondCount];
  for (size_t c = 0; c < kCondCount; ++c)
    enabled[c] = out.conds[c].best >= 0;
  columns(ex, out, kH, [&](size_t c, uint32_t i) { return path(i).net[plan_line(out.conds[c].best)]; }, [&](size_t c, int h, std::span<float> v) { out.conds[c].net[h] = static_cast<float>(math::median(v)); }, enabled);

  // 窗 → 计入事件的条件 (路径序; 条件升序)
  std::vector<std::pair<uint32_t, CondId>> wc_at;
  for (size_t c = 0; c < kCondCount; ++c)
    for (uint32_t i = out.lo[c]; i < out.lo[c + 1]; ++i)
      wc_at.push_back({ps.slot[w.win[out.rows[i]]], static_cast<CondId>(c)});
  const base::Csr<CondId> wc = base::bucket(npaths, wc_at, [](const auto &p) { return size_t{p.first}; }, [](const auto &p) { return p.second; });

  std::vector<std::vector<float>> buf(static_cast<size_t>(ex.threads()));
  ex.tasks(static_cast<int>(kCondCount), [&](int ci, int tid) {
    const size_t c = static_cast<size_t>(ci);
    CondStat &cs = out.conds[c];
    const uint32_t lo = out.lo[c], hi = out.lo[c + 1];
    std::vector<float> &v = buf[static_cast<size_t>(tid)];
    if (cs.market < kMinEvents)
      return;
    // 最优方案名义点的毛 + 预期卖出: 照最优方案执行的实际卖出时点 → 中位 + 到它累计已卖出的占比
    if (cs.best >= 0) {
      smooth(cs.net, cs.curve[1]);
      v.clear();
      for (uint32_t i = lo; i < hi; ++i)
        v.push_back(path(i).ideal[ideal_of(cs.best)]);
      cs.ideal = static_cast<float>(math::median(v));
      std::vector<int8_t> at;
      for (uint32_t i = lo; i < hi; ++i)
        if (const int8_t x = path(i).exit[cs.best]; x >= 0)
          at.push_back(x);
      if (!at.empty()) {
        std::ranges::sort(at);
        cs.expect = at[(at.size() - 1) / 2];
        cs.expect_rate = static_cast<float>(std::ranges::upper_bound(at, cs.expect) - at.begin()) / static_cast<float>(at.size());
      }
    }
    // 重叠: 共窗的别的条件 ⇄ 独占的事件
    const int h = cs.trough;
    std::vector<uint32_t> cnt(kCondCount, 0);
    v.clear();
    for (uint32_t i = lo; i < hi; ++i) {
      const std::span<const CondId> cw = wc[ps.slot[w.win[out.rows[i]]]];
      if (cw.size() == 1) {
        ++cs.solo;
        if (h >= 0)
          v.push_back(path(i).gross[h]);
      }
      for (const CondId o : cw)
        if (o != c)
          ++cnt[o];
    }
    cs.solo_med = static_cast<float>(math::median(v));
    for (size_t o = 0; o < kCondCount; ++o)
      if (cnt[o])
        cs.overlap.push_back({static_cast<CondId>(o), cnt[o]});
    std::ranges::sort(cs.overlap, [](const auto &a, const auto &b) { return a.second != b.second ? a.second > b.second : a.first < b.first; });
    if (cs.overlap.size() > kOverlapTop)
      cs.overlap.resize(kOverlapTop);
  });
}

// 计入事件按条件、事件日排列; 同一窗只占一个路径槽。
std::vector<uint32_t> select(const Windows &w, const Bench &bm, Study &out, std::vector<uint32_t> &slot) {
  const Events &ev = *w.events;
  assert(bm.of.size() == w.wins());
  out.conds.resize(kCondCount);
  slot.assign(w.wins(), kNoWin);
  std::vector<uint32_t> used; // paths 下标 → 窗
  for (size_t c = 0; c < kCondCount; ++c) {
    out.lo[c] = static_cast<uint32_t>(out.rows.size());
    out.conds[c].market = w.market[c];
    for (uint32_t e = ev.lo[c]; e < ev.lo[c + 1]; ++e) {
      const uint32_t v = w.win[e];
      if (v == kNoWin) {
        ++out.conds[c].outside;
        continue;
      }
      if (!bm.of[v])
        continue;
      out.rows.push_back(e);
      if (slot[v] == kNoWin)
        slot[v] = static_cast<uint32_t>(used.size()), used.push_back(v);
    }
    out.conds[c].events = static_cast<uint32_t>(out.rows.size()) - out.lo[c];
  }
  out.lo[kCondCount] = static_cast<uint32_t>(out.rows.size());
  return used;
}

// 页面一次填全路径; 训练先取持有路径, 分类后再给需要的窗填卖出方案。
template <class P>
std::unique_ptr<P[]> paths(const Windows &w, const Bench &bm, const rule::Fee &fee, std::span<const uint32_t> used, base::exec::ForkJoin &ex) {
  const Strip &t = *w.strip;
  const int R = static_cast<int>(t.days());
  const size_t A = t.A();
  const float tx = static_cast<float>(fee.tax(rule::kSell));
  const auto g = [&](int r, size_t a) { return static_cast<double>(t.grow[static_cast<size_t>(r) * A + a]); };
  auto out = std::make_unique_for_overwrite<P[]>(used.size());
  ex.tasks(static_cast<int>(used.size()), [&](int i, int) {
    P &p = out[static_cast<size_t>(i)];
    const size_t v = used[static_cast<size_t>(i)];
    const Baseline &ref = *bm.of[v];
    const int b = w.wb[v];
    const size_t a = w.ws[v];
    const auto ret = [&](int r0, int r1) { return static_cast<float>(g(r1, a) / g(r0, a) - 1.0); };
    const auto bret = [&](int r1) { return ref.at(r1 - b); };
    // 行 r (窗内) 的开盘 / 跌停价 自 b 收盘起的收益 (前收 = 行 r − 1 的次日前收)
    const auto at_px = [&](int r, float px) { return static_cast<float>(g(r - 1, a) / g(b, a)) * (px / w.at(v, r - 1 - b).pre) - 1.0f; };
    // 名义在第 n 日 开盘 / 收盘 卖: 成交状态 ⇄ 首个可交易的收益 (日线近似: 名义价点可卖即其价; 否则逐日 开盘 > 跌停 → 开盘价, 最高 > 跌停 → 跌停价;
    //   到结清日仍不可卖 → 其收盘); 实际卖出时点写进 *at (可空; exit_slot 编码)
    const auto put = [](int8_t *at, int k, bool close) {
      if (at)
        *at = exit_slot(k, close);
    };
    const auto fill_at = [&](int n, bool open) {
      const Cell &cn = w.at(v, n), &cp = w.at(v, n - 1);
      if (!cn.ts)
        return cp.pre > 0.0f ? kFillHalt : kFillNa; // 无成交: 在市 = 停牌, 已不在市 (退市) = 不计
      return (open ? cn.open <= cp.lim : !(cn.eo & factor::stat::kEoSell)) ? kFillLimit : kFillOk;
    };
    const auto first_exit = [&](int n, bool open, Fill fl, int8_t *at) {
      if (fl == kFillOk) {
        put(at, n, !open);
        return open ? at_px(b + n, w.at(v, n).open) : ret(b, b + n);
      }
      const int st = settle_of(Term{n, open});
      for (int r = b + n + (open ? 0 : 1); r <= b + st && r < R; ++r) {
        const Cell &cr = w.at(v, r - b), &pc = w.at(v, r - 1 - b);
        const bool up = cr.ts && pc.pre > 0.0f;
        if (up && (!std::isfinite(pc.lim) || cr.open > pc.lim)) { // 无跌停限制 = 开盘即可卖
          put(at, r - b, false);
          return at_px(r, cr.open);
        }
        if (up && cr.high > pc.lim) { // 盘中打开跌停: 记作当日收
          put(at, r - b, true);
          return at_px(r, pc.lim);
        }
      }
      if (b + st >= R)
        return kNaN;
      put(at, st, true);
      return ret(b, b + st);
    };
    // 名义在第 n 日 开盘 / 收盘 卖的基准 (到名义时点)
    const auto nominal = [&](int n, bool open) { return open ? ref.open[n] : ref.at(n); };
    // 首个可交易收盘的超额: 名义价点可卖即其价 (基准到名义时点); 否则名义日起首个收盘可卖的日收盘, 到结清日仍不可卖 → 其收盘 (基准到实际卖出日收盘)
    const auto close_exit = [&](int n, bool open, Fill fl, int8_t *at) {
      if (fl == kFillOk) {
        put(at, n, !open);
        return (open ? at_px(b + n, w.at(v, n).open) : ret(b, b + n)) - nominal(n, open);
      }
      const int st = settle_of(Term{n, open});
      for (int r = b + n; r <= b + st && r < R; ++r)
        if (w.at(v, r - b).eo & factor::stat::kEoSell) {
          put(at, r - b, true);
          return ret(b, r) - bret(r);
        }
      if (b + st >= R)
        return kNaN;
      put(at, st, true);
      return ret(b, b + st) - bret(b + st);
    };
    // 名义在第 n 日 开盘 / 收盘 卖, 卖不出按顺延法 ln: 净超额 (减卖出税佣); 实际卖出时点写进 *at (可空)
    const auto net = [&](Line ln, int n, bool open, Fill fl, int8_t *at = nullptr) {
      return (ln == kFirst ? first_exit(n, open, fl, at) - nominal(n, open) : close_exit(n, open, fl, at)) - tx;
    };
    const auto gross = [&](int n, bool open) {
      if (!open)
        return ret(b, b + n) - ref.at(n);
      const Cell &cn = w.at(v, n);
      return cn.ts && cn.open > 0.0f && w.at(v, n - 1).pre > 0.0f ? at_px(b + n, cn.open) - ref.open[n] : kNaN;
    };
    if constexpr (std::is_base_of_v<Holding, P>) {
      const int end = std::min(kH, R - b);
      for (int h = 0; h < end; ++h) {
        const auto [n, open] = kTerms[static_cast<size_t>(h)];
        const Fill fl = fill_at(n, open);
        p.fill[h] = fl;
        p.gross[h] = gross(n, open);
        if constexpr (std::is_same_v<P, Path>) {
          p.net[kFirst][h] = net(kFirst, n, open, fl);
          p.net[kClose][h] = net(kClose, n, open, fl);
        }
      }
      std::fill(p.gross + end, p.gross + kH, kNaN);
      std::fill(p.fill + end, p.fill + kH, kFillNa);
      if constexpr (std::is_same_v<P, Path>)
        for (auto &line : p.net)
          std::fill(line + end, line + kH, kNaN);
      p.sell = b + kPost < R ? 0 : -1;
      for (int k = 1; k <= kPost && b + k < R; ++k) {
        const Cell &ck = w.at(v, k);
        if (ck.ts && !(ck.high <= w.at(v, k - 1).lim)) {
          p.sell = static_cast<int8_t>(k);
          break;
        }
      }
    }
    if constexpr (std::is_base_of_v<Plans, P>) {
      for (int q = 0; q < kPlans; q += 2) {
        const int n = plan_day(q);
        const bool open = plan_open(q);
        int8_t *first = nullptr, *close = nullptr;
        if constexpr (std::is_same_v<P, Path>) {
          first = &p.exit[q], close = &p.exit[q + 1];
          *first = *close = -1;
          p.ideal[ideal_of(q)] = b + n < R ? gross(n, open) : kNaN;
        }
        if (b + n >= R) {
          p.plan[q] = p.plan[q + 1] = kNaN;
          continue;
        }
        const Fill fl = fill_at(n, open);
        p.plan[q] = net(kFirst, n, open, fl, first);
        p.plan[q + 1] = net(kClose, n, open, fl, close);
      }
    }
    if constexpr (std::is_same_v<P, Path>)
      for (int k = -kPre; k <= 0; ++k)
        p.pre[k + kPre] = b + k >= 0 ? ret(b, b + k) - ref.at(k) : kNaN;
  });
  return out;
}

// 分期只取毛中位。先在两段内各自选中位, 再在原地求全期, 无须复制列或重读路径。
void fit_stats(const Windows &w, Studies &st, std::span<const Holding *const> rows, base::exec::ForkJoin &ex) {
  Study &full = st.full;
  const bool page = full.paths != nullptr;
  if (!page)
    fills<false>(w, full, [&](uint32_t i) -> const Holding & { return *rows[i]; }, ex);
  struct Curves {
    float in[kH], out[kH];
  };
  std::vector<Curves> med(kCondCount);
  for (size_t c = 0; c < kCondCount; ++c) {
    const auto first = full.rows.begin() + full.lo[c], last = full.rows.begin() + full.lo[c + 1];
    const auto mid = std::partition_point(first, last, [&](uint32_t e) { return period_of(w.events->events[e].d) == kIn; });
    st.in[c].events = static_cast<uint32_t>(mid - first);
    st.out[c].events = static_cast<uint32_t>(last - mid);
  }
  columns(ex, full, kH, [&](size_t, uint32_t i) { return rows[i]->gross; }, [&](size_t c, int h, std::span<float> v) {
    CondStat &cs = full.conds[c];
    if (cs.market >= kMinEvents && st.in[c].events && st.out[c].events) {
      const size_t n = st.in[c].events;
      med[c].in[h] = static_cast<float>(math::median(v.first(n)));
      med[c].out[h] = static_cast<float>(math::median(v.subspan(n)));
    }
    if (!page) {
      Dist &d = cs.gross[h];
      if (h == 20)
        d = dist_of(v);
      else if (cs.market >= kMinEvents || h == 0 || h == 5 || h == 60)
        d.med = static_cast<float>(math::median(v));
    } });
  ex.tasks(static_cast<int>(kCondCount), [&](int ci, int) {
    const size_t c = static_cast<size_t>(ci);
    CondStat &cs = full.conds[c];
    if (!page)
      classify(cs, kConds[c]);
    if (cs.market < kMinEvents || !cs.events)
      return;
    if (!st.in[c].events)
      st.out[c].drop = cs.drop;
    else if (!st.out[c].events)
      st.in[c].drop = cs.drop;
    else {
      float curve[kH];
      int at = -1;
      st.in[c].drop = trough(med[c].in, curve, at);
      st.out[c].drop = trough(med[c].out, curve, at);
    }
  });
}

} // namespace

Study study(const Windows &w, const Bench &bm, const rule::Fee &fee, base::exec::ForkJoin &ex) {
  Study out;
  auto ps = std::make_shared<Paths>();
  const auto used = select(w, bm, out, ps->slot);
  ps->path = paths<Path>(w, bm, fee, used, ex);
  out.paths = std::move(ps);
  page_stats(w, out, used.size(), ex);
  return out;
}

Studies fit_study(const Windows &w, const Bench &bm, const rule::Fee &fee, const Study *have, base::exec::ForkJoin &ex, StudyTime &time) {
  using Clock = std::chrono::steady_clock;
  auto start = Clock::now();
  const auto lap = [&](double &sec) {
    const auto end = Clock::now();
    sec += std::chrono::duration<double>(end - start).count();
    start = end;
  };
  Studies st;
  Study &full = st.full;
  std::vector<uint32_t> slot;
  {
    std::unique_ptr<Holding[]> held;
    std::vector<const Holding *> rows;
    if (have) {
      full = *have;
      rows.reserve(full.rows.size());
      for (const uint32_t e : full.rows)
        rows.push_back(&full.path_of(w, e));
    } else {
      const auto used = select(w, bm, full, slot);
      held = paths<Holding>(w, bm, fee, used, ex);
      rows.reserve(full.rows.size());
      for (const uint32_t e : full.rows)
        rows.push_back(&held[slot[w.win[e]]]);
    }
    lap(time.path);
    fit_stats(w, st, rows, ex);
    lap(time.stats);
  }
  if (have)
    return st;

  // 只为中强条件的窗做方案, 共窗仍只算一次。
  std::ranges::fill(slot, kNoWin);
  std::vector<uint32_t> used;
  for (size_t c = 0; c < kCondCount; ++c)
    if (full.conds[c].strength >= kMidStrength)
      for (uint32_t i = full.lo[c]; i < full.lo[c + 1]; ++i) {
        const uint32_t v = w.win[full.rows[i]];
        if (slot[v] == kNoWin)
          slot[v] = static_cast<uint32_t>(used.size()), used.push_back(v);
      }
  const auto plans = paths<Plans>(w, bm, fee, used, ex);
  lap(time.path);
  plan_stats(ex, full, [&](size_t, uint32_t i) { return plans[slot[w.win[full.rows[i]]]].plan; });
  lap(time.stats);
  return st;
}

} // namespace beta::risk
