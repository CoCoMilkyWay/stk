#include "beta/risk/Study.hpp"

#include "features/schema/MetaCol.hpp" // entry_code / data_valid
#include "features/store/Reader.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/factor/stat/Contract.hpp" // kEoSell
#include "lib/math/stat/Stat.hpp"       // quantile_sorted

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <map>
#include <span>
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
  w->win.assign(E, kNoWin), w->night.assign(R * A, kNaN);
  std::unordered_map<uint64_t, uint32_t> key; // (基准行, 轴下标) → 窗
  for (size_t e = 0; e < E; ++e) {
    const Event &x = ev->events[e];
    const Doc &d = ev->docs[ev->of[e][0]];
    const size_t a = t->axis.sub_of(x.id), cut = d.minute >= kAfterClose ? base::upper(t->dates, d.d) : base::lower(t->dates, d.d); // cut = 反应日行
    if (a == A || cut == 0 || cut >= R)
      continue;
    const int b = static_cast<int>(cut) - 1;
    const auto [it, fresh] = key.try_emplace(static_cast<uint64_t>(b) << 16 | a, static_cast<uint32_t>(w->wins()));
    if (fresh)
      w->wb.push_back(b), w->ws.push_back(static_cast<uint16_t>(a));
    w->win[e] = it->second;
  }
  // 行 → 落在其上的窗格 (窗 · kW + 窗内位)
  const size_t W = w->wins();
  w->cell.assign(W * kW, {});
  std::vector<std::pair<uint32_t, uint32_t>> at;
  for (size_t v = 0; v < W; ++v)
    for (int k = 0; k < kW && w->wb[v] + k < static_cast<int>(R); ++k)
      at.push_back({static_cast<uint32_t>(w->wb[v] + k), static_cast<uint32_t>(v * kW + static_cast<size_t>(k))});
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
      const size_t a = w->ws[g / kW];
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

namespace {

// 资产 a 在行 b 的波动率: 行 (b − kVolDays, b] 里有成交的日 (原料带建仓码非 0; 上市前 / 停牌的平价不计) 的后复权日对数收益的标准差 (有效日 < kVolMin → NaN)
float vol_at(const Strip &t, size_t a, int b) {
  const size_t A = t.A();
  double s = 0.0, s2 = 0.0;
  int n = 0;
  for (int r = std::max(1, b - kVolDays + 1); r <= b; ++r) {
    const size_t i = static_cast<size_t>(r) * A + a;
    const float g0 = t.grow[i - A], g1 = t.grow[i];
    if (t.eo[i] && g0 > 0.0f && g1 > 0.0f) {
      const double x = std::log(static_cast<double>(g1) / g0);
      s += x, s2 += x * x, ++n;
    }
  }
  if (n < kVolMin)
    return kNaN;
  const double m = s / n;
  return static_cast<float>(std::sqrt(std::max(0.0, s2 / n - m * m)));
}
// 波动 v 所在档 (cut = kVolBins − 1 个升序切点; 缺 → 全体组)
int group_of(float v, const float *cut) {
  if (!std::isfinite(v))
    return kAllGroup;
  int g = 0;
  while (g < kVolBins - 1 && v > cut[g])
    ++g;
  return g;
}
float median_of(std::vector<float> &v) {
  if (v.empty())
    return kNaN;
  const auto mid = v.begin() + static_cast<std::ptrdiff_t>(v.size() / 2);
  std::nth_element(v.begin(), mid, v.end());
  return *mid;
}

} // namespace

void smooth(const float *y, float *out) {
  std::vector<float> v;
  for (int h = 0; h < kH; ++h) {
    const int k = h / 10;
    v.clear();
    for (int j = std::max(1, h - k); j <= std::min(kH - 1, h + k); ++j)
      if (std::isfinite(y[j]))
        v.push_back(y[j]);
    out[h] = h == 0 || k == 0 || v.empty() ? y[h] : median_of(v);
  }
}

Bench bench(const Windows &w, const features::pool::Picks *pk, features::PoolId p) {
  const Strip &t = *w.strip;
  const int R = static_cast<int>(t.days());
  const size_t A = t.A(), W = w.wins();
  Bench o;
  o.slot.assign(static_cast<size_t>(R), -1);
  std::vector<int> rows; // 槽 → 基准行
  for (size_t v = 0; v < W; ++v)
    if (const int b = w.wb[v]; o.slot[static_cast<size_t>(b)] < 0)
      o.slot[static_cast<size_t>(b)] = static_cast<int32_t>(rows.size()), rows.push_back(b);
  const size_t S = rows.size();
  o.ret.assign(S * kGroups * kBk, kNaN), o.open.assign(S * kGroups * kBo, kNaN), o.group.assign(W, kAllGroup);
  std::vector<std::array<float, kVolBins - 1>> cuts(S);
  base::exec::ForkJoin ex(base::exec::fit(S));
  ex.tasks(static_cast<int>(S), [&](int i, int) {
    const int b = rows[static_cast<size_t>(i)];
    // 成员 + 波动 → 组 (各成员恒在全体组)
    std::vector<features::pool::Aid> mem;
    if (pk) {
      const std::span<const features::pool::Aid> m = pk->of(p, t.dates[static_cast<size_t>(b)]);
      mem.assign(m.begin(), m.end());
    } else
      for (size_t a = 0; a < A; ++a)
        if (t.cls[static_cast<size_t>(b) * A + a] != features::pool::kOut)
          mem.push_back(static_cast<features::pool::Aid>(a));
    std::vector<float> vol(mem.size()), fin;
    for (size_t j = 0; j < mem.size(); ++j)
      if (std::isfinite(vol[j] = vol_at(t, mem[j], b)))
        fin.push_back(vol[j]);
    std::ranges::sort(fin);
    float *cut = cuts[static_cast<size_t>(i)].data();
    for (int q = 0; q < kVolBins - 1; ++q)
      cut[q] = fin.empty() ? kNaN : fin[fin.size() * static_cast<size_t>(q + 1) / kVolBins];
    std::vector<uint8_t> grp(mem.size());
    for (size_t j = 0; j < mem.size(); ++j)
      grp[j] = static_cast<uint8_t>(group_of(vol[j], cut));
    // 各组各 k 的收盘收益中位 + 各 d 的开盘收益中位
    std::vector<float> by[kGroups];
    const auto put = [&](size_t j, float x) {
      if (!std::isfinite(x))
        return;
      by[kAllGroup].push_back(x);
      if (grp[j] != kAllGroup)
        by[grp[j]].push_back(x);
    };
    const auto settle = [&](float *dst, size_t stride) {
      for (int g = 0; g < kGroups; ++g) {
        dst[static_cast<size_t>(g) * stride] = median_of(by[g]);
        by[g].clear();
      }
    };
    float *ret = o.ret.data() + static_cast<size_t>(i) * kGroups * kBk;
    for (int k = -kPre; k < kW; ++k) {
      const int r = b + k;
      if (r < 0 || r >= R)
        continue;
      for (size_t j = 0; j < mem.size(); ++j) {
        const float g0 = t.grow[static_cast<size_t>(b) * A + mem[j]], g1 = t.grow[static_cast<size_t>(r) * A + mem[j]];
        put(j, g0 > 0.0f && g1 > 0.0f ? static_cast<float>(static_cast<double>(g1) / g0 - 1.0) : kNaN);
      }
      settle(ret + (k + kPre), kBk);
    }
    float *open = o.open.data() + static_cast<size_t>(i) * kGroups * kBo;
    for (int d = 1; d <= kPlanDays && b + d < R; ++d) { // 到第 d 日开盘 = 到前一日收盘 × 第 d 日隔夜
      for (size_t j = 0; j < mem.size(); ++j) {
        const float g0 = t.grow[static_cast<size_t>(b) * A + mem[j]], g1 = t.grow[static_cast<size_t>(b + d - 1) * A + mem[j]], x = w.night[static_cast<size_t>(b + d) * A + mem[j]];
        put(j, g0 > 0.0f && g1 > 0.0f ? static_cast<float>(static_cast<double>(g1) / g0 * (1.0 + x) - 1.0) : kNaN);
      }
      settle(open + d, kBo);
    }
  });
  for (size_t v = 0; v < W; ++v)
    o.group[v] = static_cast<uint8_t>(group_of(vol_at(t, w.ws[v], w.wb[v]), cuts[static_cast<size_t>(o.slot[static_cast<size_t>(w.wb[v])])].data()));
  return o;
}

namespace {

// out.rows / lo / paths 已定 → 各条件的统计 (conds 的 outside 由调用方先填): 轻量的逐条件扫 ⇄ 重的分布按 (条件 × 列) 摊开并行 ⇄ 依赖分布的分类 / 方案 / 重叠逐条件
void stats(const Windows &w, Study &out) {
  const Events &ev = *w.events;
  const Paths &ps = *out.paths;
  const auto path = [&](uint32_t i) -> const Path & { return ps.path[ps.slot[w.win[out.rows[i]]]]; };
  base::exec::ForkJoin ex(base::exec::fit(kCondCount * 64));
  std::vector<std::vector<float>> buf(static_cast<size_t>(ex.threads()));

  // 一 · 逐条件扫: 成交状态 / 首个可卖日 / 按年
  std::vector<std::array<std::array<uint32_t, 3>, kH>> fills(kCondCount);
  ex.tasks(static_cast<int>(kCondCount), [&](int ci, int) {
    const size_t c = static_cast<size_t>(ci);
    CondStat &cs = out.conds[c];
    std::map<int, uint32_t> years;
    for (auto &f : fills[c])
      f.fill(0);
    for (uint32_t i = out.lo[c]; i < out.lo[c + 1]; ++i) {
      const Path &p = path(i);
      for (int h = 0; h < kH; ++h)
        if (p.fill[h] != kFillNa)
          ++fills[c][static_cast<size_t>(h)][static_cast<size_t>(p.fill[h])];
      if (p.sell >= 0)
        ++cs.sell_n, ++cs.sell[sell_bin(p.sell)];
      ++years[base::year_of(ev.events[out.rows[i]].d)];
    }
    cs.events = out.lo[c + 1] - out.lo[c];
    cs.years.assign(years.begin(), years.end());
  });

  // 二 · 分布 (条件 × 列): 列 = 三条线 × 期限 ⇄ CAR 各日 ⇄ 卖出方案
  constexpr int kDistCols = kLines * kH, kCols = kDistCols + kCarW + kPlans;
  ex.tasks(static_cast<int>(kCondCount) * kCols, [&](int t, int tid) {
    const size_t c = static_cast<size_t>(t / kCols);
    const int j = t % kCols;
    CondStat &cs = out.conds[c];
    std::vector<float> &v = buf[static_cast<size_t>(tid)];
    v.clear();
    const auto at = [&](uint32_t i) {
      const Path &p = path(i);
      return j < kDistCols ? p.y[j / kH][j % kH] : j < kDistCols + kCarW ? p.car(j - kDistCols - kPre)
                                                                         : p.plan[j - kDistCols - kCarW];
    };
    for (uint32_t i = out.lo[c]; i < out.lo[c + 1]; ++i)
      v.push_back(at(i));
    const Dist d = dist_of(v);
    if (j < kDistCols)
      cs.d[j / kH][j % kH] = d;
    else if (j < kDistCols + kCarW)
      cs.car[kBandMed][j - kDistCols] = d.med, cs.car[kBandLo][j - kDistCols] = d.p25, cs.car[kBandHi][j - kDistCols] = d.p75;
    else
      cs.plan[j - kDistCols - kCarW] = d.med;
  });

  // 窗 → 计入事件的条件 (路径序; 条件升序)
  std::vector<std::pair<uint32_t, CondId>> wc_at;
  for (size_t c = 0; c < kCondCount; ++c)
    for (uint32_t i = out.lo[c]; i < out.lo[c + 1]; ++i)
      wc_at.push_back({ps.slot[w.win[out.rows[i]]], static_cast<CondId>(c)});
  const base::Csr<CondId> wc = base::bucket(ps.path.size(), wc_at, [](const auto &p) { return size_t{p.first}; }, [](const auto &p) { return p.second; });

  // 三 · 逐条件: 卖出占比 / 分类 / 最优方案 / 预期卖出 / 重叠
  ex.tasks(static_cast<int>(kCondCount), [&](int ci, int tid) {
    const size_t c = static_cast<size_t>(ci);
    CondStat &cs = out.conds[c];
    const uint32_t lo = out.lo[c], hi = out.lo[c + 1];
    std::vector<float> &v = buf[static_cast<size_t>(tid)];
    for (int h = 0; h < kH; ++h) {
      const auto &f = fills[c][static_cast<size_t>(h)];
      const uint32_t n = f[kFillOk] + f[kFillLimit] + f[kFillHalt];
      cs.ok[h] = n ? static_cast<float>(f[kFillOk]) / static_cast<float>(n) : kNaN;
      cs.halt[h] = n ? static_cast<float>(f[kFillHalt]) / static_cast<float>(n) : kNaN;
    }
    cs.sell1 = cs.sell_n ? static_cast<float>(cs.sell[0]) / static_cast<float>(cs.sell_n) : kNaN;
    cs.open1 = cs.d[kGross][0].med;
    std::fill_n(&cs.curve[0][0], 2 * kH, kNaN);
    if (cs.market < kMinEvents)
      return;
    // 分类: 毛的中位曲线 (平滑) 的谷底 → 强度; 次日可卖率 → 危险
    float gm[kH], gs[kH];
    for (int h = 0; h < kH; ++h)
      gm[h] = cs.d[kGross][h].med;
    smooth(gm, gs);
    for (int h = 0; h < kH; ++h)
      if (std::isfinite(gs[h]) && !(gs[h] >= cs.drop))
        cs.drop = gs[h], cs.trough = h;
    cs.strength = cs.drop <= kStrongDrop ? kStrong : cs.drop <= kMidDrop ? kMidStrength
                                                                         : kWeak;
    cs.severe = cs.sell1 < kSevereSell;
    // 风险解除: 预期剩余最大跌幅 (此后最低点到此期之差) < kReleaseLeft ⇄ 卖不出 (卖出图的 封跌停 + 停牌) 自此都 ≤ kReleaseBlock
    if (cs.strength >= kMidStrength) {
      float low = kNaN; // 自 h 到期限末的最低点
      cs.release_left = cs.trough;
      for (int h = kH - 1; h >= 0; --h) {
        if (std::isfinite(gs[h]) && !(gs[h] >= low))
          low = gs[h];
        if (h <= cs.trough && gs[h] - low < kReleaseLeft)
          cs.release_left = h;
      }
      cs.release_block = 0;
      for (int h = kH - 1; h >= 0; --h)
        if (std::isfinite(cs.ok[h]) && 1.0f - cs.ok[h] > kReleaseBlock) {
          cs.release_block = h + 1;
          break;
        }
      cs.release = std::max(cs.release_left, cs.release_block);
    }
    // 卖出方案: 强度 ≥ 中 取净超额中位最高的
    for (int q = 0; q < kPlans; ++q)
      if (cs.strength >= kMidStrength && std::isfinite(cs.plan[q]) && (cs.best < 0 || cs.plan[q] > cs.plan[cs.best]))
        cs.best = q;
    // 收益图的显示曲线: 毛 = 分类用的那条 ⇄ 净 = 最优方案的卖法
    std::copy_n(gs, kH, cs.curve[0]);
    if (cs.best >= 0) {
      float nm[kH];
      for (int h = 0; h < kH; ++h)
        nm[h] = cs.d[plan_line(cs.best)][h].med;
      smooth(nm, cs.curve[1]);
    }
    // 最优方案名义点的毛 + 预期卖出: 照最优方案执行的实际卖出时点 → 中位 + 到它累计已卖出的占比
    if (cs.best >= 0) {
      v.clear();
      for (uint32_t i = lo; i < hi; ++i)
        v.push_back(path(i).ideal[ideal_of(cs.best)]);
      cs.ideal = dist_of(v).med;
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
          v.push_back(path(i).y[kGross][h]);
      }
      for (const CondId o : cw)
        if (o != c)
          ++cnt[o];
    }
    cs.solo_med = dist_of(v).med;
    for (size_t o = 0; o < kCondCount; ++o)
      if (cnt[o])
        cs.overlap.push_back({static_cast<CondId>(o), cnt[o]});
    std::ranges::sort(cs.overlap, [](const auto &a, const auto &b) { return a.second != b.second ? a.second > b.second : a.first < b.first; });
    if (cs.overlap.size() > kOverlapTop)
      cs.overlap.resize(kOverlapTop);
  });
}

} // namespace

Study restrict(const Windows &w, const Study &full, base::Ymd lo, base::Ymd hi) {
  const Events &ev = *w.events;
  Study out;
  out.conds.resize(kCondCount);
  out.paths = full.paths;
  for (size_t c = 0; c < kCondCount; ++c) {
    out.lo[c] = static_cast<uint32_t>(out.rows.size());
    out.conds[c].outside = full.conds[c].outside, out.conds[c].market = full.conds[c].market;
    for (uint32_t i = full.lo[c]; i < full.lo[c + 1]; ++i)
      if (const base::Ymd d = ev.events[full.rows[i]].d; (!lo || d >= lo) && (!hi || d <= hi))
        out.rows.push_back(full.rows[i]);
  }
  out.lo[kCondCount] = static_cast<uint32_t>(out.rows.size());
  stats(w, out);
  return out;
}

Study study(const Windows &w, const Bench &bm, const features::pool::Picks *pk, const Filter &f) {
  const Events &ev = *w.events;
  const Strip &t = *w.strip;
  const int R = static_cast<int>(t.days());
  const size_t A = t.A();
  assert(bm.slot.size() == static_cast<size_t>(R) && bm.group.size() == w.wins() && (f.pool == features::kAllPool) == !pk);
  const float tx = static_cast<float>(f.fee.tax(rule::kSell));
  const auto g = [&](int r, size_t a) { return static_cast<double>(t.grow[static_cast<size_t>(r) * A + a]); };
  Study out;
  out.conds.resize(kCondCount);
  std::vector<uint32_t> slot(w.wins(), kNoWin);

  // 计入的事件 (条件序; 不在库内 / 反应日不在市 / 事件日在区间外 / 不在池的不计) + 用到的窗
  std::vector<uint32_t> used; // paths 下标 → 窗
  for (size_t c = 0; c < kCondCount; ++c) {
    out.lo[c] = static_cast<uint32_t>(out.rows.size());
    for (uint32_t e = ev.lo[c]; e < ev.lo[c + 1]; ++e) {
      const uint32_t v = w.win[e];
      if (v == kNoWin) {
        ++out.conds[c].outside;
        continue;
      }
      if (!(w.at(v, 0).pre > 0.0f))
        continue;
      ++out.conds[c].market;
      if ((f.lo && ev.events[e].d < f.lo) || (f.hi && ev.events[e].d > f.hi))
        continue;
      if (pk) {
        const std::span<const features::pool::Aid> m = pk->of(f.pool, t.dates[static_cast<size_t>(w.wb[v])]);
        if (!std::ranges::binary_search(m, static_cast<features::pool::Aid>(w.ws[v])))
          continue;
      }
      out.rows.push_back(e);
      if (slot[v] == kNoWin)
        slot[v] = static_cast<uint32_t>(used.size()), used.push_back(v);
    }
  }
  out.lo[kCondCount] = static_cast<uint32_t>(out.rows.size());

  // 各窗的持有路径 (窗 v: 资产 a, 基准行 b; 窗内位 = 行 − b)
  const auto fill_path = [&](Path &p, size_t v) {
    const int b = w.wb[v];
    const size_t a = w.ws[v];
    std::fill_n(&p.y[0][0], sizeof(p.y) / sizeof(float), kNaN);
    std::fill_n(p.fill, kH, kFillNa);
    std::fill_n(p.pre, kPre + 1, kNaN);
    std::fill_n(p.exit, kPlans, int8_t{-1});
    std::fill_n(p.ideal, kIdeal, kNaN);
    p.sell = -1;
    const auto ret = [&](int r0, int r1) { return static_cast<float>(g(r1, a) / g(r0, a) - 1.0); };
    const auto bret = [&](int r1) { return bm.at(v, b, r1 - b); }; // 基准: 同组成员自 b 收盘到 r1 收盘的收益中位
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
    const auto nominal = [&](int n, bool open) { return open ? bm.at_open(v, b, n) : bret(b + n); };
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
    const auto net = [&](Line ln, int n, bool open, int8_t *at = nullptr) {
      const Fill fl = fill_at(n, open);
      return (ln == kFirst ? first_exit(n, open, fl, at) - nominal(n, open) : close_exit(n, open, fl, at)) - tx;
    };
    for (int h = 0; h < kH; ++h) {
      const Term &tm = kTerms[static_cast<size_t>(h)];
      const int n = tm.n;
      if (b + n >= R)
        continue;
      // 名义价点: 毛 + 成交状态; 基准到名义平仓时点
      const float m = nominal(n, tm.open);
      const Cell &cn = w.at(v, n), &cp = w.at(v, n - 1);
      p.fill[h] = fill_at(n, tm.open);
      if (!tm.open)
        p.y[kGross][h] = ret(b, b + n) - m;
      else if (cn.ts && cn.open > 0.0f && cp.pre > 0.0f)
        p.y[kGross][h] = at_px(b + n, cn.open) - m;
      p.y[kFirst][h] = net(kFirst, n, tm.open);
      p.y[kClose][h] = net(kClose, n, tm.open);
    }
    // 卖出方案: 名义在第 d 日 开盘 / 收盘 × 顺延法
    for (int q = 0; q < kPlans; ++q)
      p.plan[q] = b + plan_day(q) < R ? net(plan_line(q), plan_day(q), plan_open(q), &p.exit[q]) : kNaN;
    // 各名义点的毛 (同期限的毛: 开盘 = 开盘价, 收盘 = 后复权收盘; 基准到名义时点)
    for (int d = 1; d <= kPlanDays && b + d < R; ++d) {
      const Cell &cn = w.at(v, d), &cp = w.at(v, d - 1);
      if (cn.ts && cn.open > 0.0f && cp.pre > 0.0f)
        p.ideal[2 * (d - 1)] = at_px(b + d, cn.open) - nominal(d, true);
      p.ideal[2 * (d - 1) + 1] = ret(b, b + d) - nominal(d, false);
    }
    // 首个可卖日
    for (int k = 1; k <= kPost; ++k) {
      if (b + k >= R)
        break;
      const Cell &ck = w.at(v, k), &cp = w.at(v, k - 1);
      if (ck.ts && !(ck.high <= cp.lim)) {
        p.sell = static_cast<int8_t>(k);
        break;
      }
      if (k == kPost)
        p.sell = 0;
    }
    // 理想 CAR 的事件前段 (第 0 日起 = 毛)
    for (int k = -kPre; k <= 0; ++k)
      if (const int r = b + k; r >= 0)
        p.pre[k + kPre] = ret(b, r) - bret(r);
  };
  auto ps = std::make_shared<Paths>();
  ps->slot = std::move(slot);
  ps->path.resize(used.size());
  base::exec::ForkJoin ex(base::exec::fit(used.size()));
  ex.tasks(static_cast<int>(used.size()), [&](int i, int) { fill_path(ps->path[static_cast<size_t>(i)], used[static_cast<size_t>(i)]); });
  out.paths = std::move(ps);
  stats(w, out);
  return out;
}

} // namespace beta::risk
