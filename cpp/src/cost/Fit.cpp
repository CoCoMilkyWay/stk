#include "cost/Fit.hpp"
#include "cost/Sample.hpp"
#include "features/Bar1mDay.hpp"
#include "fundamental/AssetAxis.hpp"
#include "fundamental/Scan.hpp"
#include "fundamental/Spec.hpp"
#include "fundamental/Store.hpp"
#include "misc/exec.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace cost {

namespace {

using misc::Ymd;
constexpr int kWin = 20;                                          // 日频回看窗 (交易日)
constexpr std::size_t kPerDay = kSampleStocks * (120 + 117);      // 一日样本数上限: 只数 × 连续竞价分钟
constexpr double kFixed = 1e-3;                                   // 现行固定冲击 (Fee::impact)
constexpr double kNaN = std::numeric_limits<double>::quiet_NaN(); //
constexpr const char *kBar1d = "cn_stock_real_bar1d";

// ---------------------------------------------------------------- 日线

// 样本日 j 的 [全局 id] 聚合: 前 kWin 日 (窗) + 前一日 + 当日
struct DayAgg {
  std::vector<double> amt, hl, deal; // 窗内和
  std::vector<uint8_t> n_amt, n_ret, n_hl;
  std::vector<float> amt1, close1, pre, up, dn;
  std::vector<float> rets; // 前一日全市场各股收益
  double mret1 = kNaN;     // 前一日全市场中位收益 (%)
  explicit DayAgg(std::size_t A)
      : amt(A), hl(A), deal(A), n_amt(A), n_ret(A), n_hl(A), amt1(A, NAN), close1(A, NAN), pre(A, NAN), up(A, NAN), dn(A, NAN) {}
};

enum Role : uint8_t { kWinDay,
                      kPrev,
                      kToday };

// 样本日 → 日线聚合; 样本日须在交易日历上且前有 kWin 日
std::vector<DayAgg> daily(const fundamental::Catalog &cat, const fundamental::Ids &ids, std::span<const Ymd> days) {
  const std::vector<Ymd> cal = fundamental::calendar(cat, misc::today_ymd());
  std::unordered_map<Ymd, std::vector<std::pair<int, Role>>> roles; // 日 → (样本日, 角色)
  Ymd lo = days.front();
  for (std::size_t j = 0; j < days.size(); ++j) {
    const auto it = std::lower_bound(cal.begin(), cal.end(), days[j]);
    assert(it != cal.end() && *it == days[j] && it - cal.begin() >= kWin && "样本日不在交易日历上, 或前不足 20 个交易日");
    for (auto w = it - kWin; w < it; ++w)
      roles[*w].push_back({static_cast<int>(j), kWinDay});
    roles[it[-1]].push_back({static_cast<int>(j), kPrev});
    roles[*it].push_back({static_cast<int>(j), kToday});
    lo = std::min(lo, it[-kWin]);
  }
  std::vector<DayAgg> agg;
  for (std::size_t j = 0; j < days.size(); ++j)
    agg.emplace_back(ids.size());
  const auto months = [&](std::string_view table, auto &&fn) {
    for (const fundamental::Shard &sh : cat.shards(table))
      if (sh.ym() >= misc::ym_of(lo) && sh.ym() <= misc::ym_of(days.back()))
        fn(sh);
  };
  fundamental::Scratch xs;
  static const std::vector<std::string> kBarCols = {"close", "pre_close", "amount", "high", "low", "deal_number"};
  months(kBar1d, [&](const fundamental::Shard &sh) {
    const fundamental::Rows r = xs.open(sh, fundamental::spec(kBar1d), kBarCols, ids);
    const misc::pq::Col cl = r.col("close"), pc = r.col("pre_close"), am = r.col("amount"), hi = r.col("high"), lw = r.col("low"), dn = r.col("deal_number");
    r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
      const auto it = roles.find(d);
      if (it == roles.end())
        return;
      const double c = cl.f32(i), p = pc.f32(i), v = am.f32(i), h = hi.f32(i), l = lw.f32(i), n = dn.f32(i);
      const double ret = std::log(c / p), hl = std::log(h / l);
      for (const auto [j, role] : it->second) {
        DayAgg &g = agg[static_cast<std::size_t>(j)];
        if (role == kWinDay) {
          if (std::isfinite(v))
            g.amt[a] += v, ++g.n_amt[a];
          if (std::isfinite(ret))
            ++g.n_ret[a];
          if (std::isfinite(hl))
            g.hl[a] += hl, ++g.n_hl[a];
          if (std::isfinite(n))
            g.deal[a] += n;
        } else if (role == kPrev) {
          g.amt1[a] = static_cast<float>(v), g.close1[a] = static_cast<float>(c);
          if (std::isfinite(ret))
            g.rets.push_back(static_cast<float>(ret));
        } else {
          g.pre[a] = static_cast<float>(p);
        }
      }
    });
    xs.release();
  });
  static const std::vector<std::string> kLimCols = {"upper_limit", "lower_limit"};
  const char *kLimit = "cn_stock_limit_price";
  months(kLimit, [&](const fundamental::Shard &sh) {
    const fundamental::Rows r = xs.open(sh, fundamental::spec(kLimit), kLimCols, ids);
    const misc::pq::Col up = r.col("upper_limit"), dn = r.col("lower_limit");
    r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
      if (const auto it = roles.find(d); it != roles.end())
        for (const auto [j, role] : it->second)
          if (role == kToday)
            agg[static_cast<std::size_t>(j)].up[a] = up.f32(i), agg[static_cast<std::size_t>(j)].dn[a] = dn.f32(i);
    });
    xs.release();
  });
  for (DayAgg &g : agg)
    if (!g.rets.empty()) {
      std::nth_element(g.rets.begin(), g.rets.begin() + static_cast<std::ptrdiff_t>(g.rets.size() / 2), g.rets.end());
      g.mret1 = g.rets[g.rets.size() / 2] * 100.0;
      g.rets = {};
    }
  return agg;
}

// ---------------------------------------------------------------- 分钟 K

// bar1m 的 241 根 (09:25 撮合 + 09:31..11:30 + 13:01..15:00) → L_1min 行 / 结束时刻 (自零点的秒)
struct Grid {
  int row[241];
  int32_t end[241];
  constexpr Grid() : row{}, end{} {
    row[0] = 10, end[0] = (9 * 60 + 25) * 60;
    for (int k = 1; k <= 120; ++k)
      row[k] = 14 + k, end[k] = (9 * 60 + 30 + k) * 60;
    for (int k = 121; k <= 240; ++k)
      row[k] = 14 + k, end[k] = (13 * 60 + k - 120) * 60;
  }
};
constexpr Grid kGrid;

// 时刻 T 已走完的根 → (px, hl1m)
std::pair<double, double> minute(const Bar1m *b, int32_t T) {
  const int m = static_cast<int>(std::upper_bound(kGrid.end, kGrid.end + 241, T) - kGrid.end);
  assert(m >= 1 && "T 须在 09:25 撮合之后");
  double px = kNaN;
  for (int g = m - 1; g >= 0 && !(px > 0); --g)
    if (b[kGrid.row[g]].close > 0.0f)
      px = b[kGrid.row[g]].close;
  double s = 0;
  int n = 0;
  for (int g = std::max(1, m - kWindow); g < m; ++g)
    if (const Bar1m &x = b[kGrid.row[g]]; x.volume > 0 && x.low > 0.0f)
      s += std::log(static_cast<double>(x.high) / x.low), ++n;
  return {px, n ? s / n : kNaN};
}

// ---------------------------------------------------------------- 行

struct Row {
  float in[kInputs];
  float n1; // 价差跳数 − 1
  float h;  // 半价差 (比例)
  float e[kSides][kAmts];
  int16_t year;
};

// 一条样本 → 行; 不合 (单边 / 无日线 / 无分钟 K) → 无
std::optional<Row> row_of(const Record &r, const DayAgg &g, const Bar1m *b, double mret1) {
  const uint32_t a = r.asset;
  if (r.flags != (kHasBid | kHasAsk) || !(r.mid > 0) || !b)
    return std::nullopt;
  const double mid = r.mid, n_tick = std::rint((r.ask1 - r.bid1) / kTick), h = (r.ask1 - r.bid1) / (2.0 * mid);
  const bool full = g.n_amt[a] >= kWin / 2 && g.n_ret[a] >= kWin / 2;
  const double adv = g.amt[a] / std::max<int>(g.n_amt[a], 1), hl = g.hl[a] / std::max<int>(g.n_hl[a], 1), ats = g.amt[a] / g.deal[a];
  const double pre = std::isfinite(g.pre[a]) ? g.pre[a] : g.close1[a];
  const auto [px, hl1m] = minute(b, r.clock);
  const auto pos = [](double v) { return std::isfinite(v) && v > 0; };
  if (!(n_tick >= 1) || !full || !pos(adv) || !pos(ats) || !pos(hl) || !pos(g.amt1[a]) || !pos(px) || !pos(pre) || !std::isfinite(mret1))
    return std::nullopt;
  Row o;
  o.in[kPx] = static_cast<float>(px), o.in[kAdv] = static_cast<float>(adv), o.in[kHl] = static_cast<float>(hl), o.in[kAts] = static_cast<float>(ats);
  o.in[kAmt1] = static_cast<float>(g.amt1[a] / adv), o.in[kHl1m] = static_cast<float>(hl1m), o.in[kRday] = static_cast<float>(std::log(px / pre) * 100.0);
  o.in[kMret1] = static_cast<float>(mret1);
  o.n1 = static_cast<float>(n_tick - 1), o.h = static_cast<float>(h), o.year = static_cast<int16_t>(r.date / 10000);
  for (int s = 0; s < kSides; ++s) {
    const double lim = s == kBuy ? g.up[a] : g.dn[a];
    for (int k = 0; k < kAmts; ++k) {
      const double Q = kWan[k] * 1e4, v = r.vwap[s][k], left = r.left[s][k];
      const double sh = (v > 0 ? (Q - left) / v : 0.0) + (left > 0 ? left / lim : 0.0), avg = Q / sh;
      const double c = s == kBuy ? avg / mid - 1.0 : 1.0 - avg / mid;
      if (!std::isfinite(c))
        return std::nullopt;
      o.e[s][k] = static_cast<float>(std::clamp(c - h, 0.0, kCap));
    }
  }
  return o;
}

// ---------------------------------------------------------------- PPML

using Vec = std::array<double, kExpos>;

// (H + ridge) x = g, H 对称正定 (Cholesky)
Vec solve(std::array<Vec, kExpos> H, Vec g) {
  double tr = 0;
  for (int i = 0; i < kExpos; ++i)
    tr += H[i][i];
  for (int i = 0; i < kExpos; ++i)
    H[i][i] += 1e-10 * tr / static_cast<double>(kExpos);
  for (int j = 0; j < kExpos; ++j) {
    for (int k = 0; k < j; ++k)
      H[j][j] -= H[j][k] * H[j][k];
    assert(H[j][j] > 0 && "PPML: Hessian 非正定");
    H[j][j] = std::sqrt(H[j][j]);
    for (int i = j + 1; i < kExpos; ++i) {
      for (int k = 0; k < j; ++k)
        H[i][j] -= H[i][k] * H[j][k];
      H[i][j] /= H[j][j];
    }
  }
  for (int i = 0; i < kExpos; ++i) {
    for (int k = 0; k < i; ++k)
      g[i] -= H[i][k] * g[k];
    g[i] /= H[i][i];
  }
  for (int i = kExpos - 1; i >= 0; --i) {
    for (int k = i + 1; k < kExpos; ++k)
      g[i] -= H[k][i] * g[k];
    g[i] /= H[i][i];
  }
  return g;
}

// E[y] = exp(B·θ) 的泊松伪极大似然 (Newton, 泊松下 Fisher 信息即 Hessian); B 行主序 n × kExpos, 首列常数, 初值置 ln ȳ
Vec ppml(const std::vector<double> &B, const std::vector<double> &y) {
  const std::size_t n = y.size();
  Vec th{};
  double ybar = 0;
  for (const double v : y)
    ybar += v;
  th[0] = std::log(std::max(ybar / static_cast<double>(n), 1e-12));
  for (int it = 0; it < 60; ++it) {
    std::array<Vec, kExpos> H{};
    Vec g{};
    for (std::size_t i = 0; i < n; ++i) {
      const double *x = B.data() + i * kExpos;
      double z = 0;
      for (int j = 0; j < kExpos; ++j)
        z += x[j] * th[j];
      const double mu = std::exp(std::clamp(z, -50.0, 30.0)), r = y[i] - mu;
      for (int j = 0; j < kExpos; ++j) {
        g[j] += r * x[j];
        const double w = mu * x[j];
        for (int k = 0; k <= j; ++k)
          H[j][k] += w * x[k];
      }
    }
    for (int j = 0; j < kExpos; ++j)
      for (int k = j + 1; k < kExpos; ++k)
        H[j][k] = H[k][j];
    const Vec step = solve(H, g);
    double m = 0;
    for (const double s : step)
      m = std::max(m, std::abs(s));
    for (int j = 0; j < kExpos; ++j)
      th[j] += step[j] * std::min(1.0, 2.0 / std::max(m, 1e-300));
    if (m < 1e-8)
      break;
  }
  return th;
}

// rows 上拟合价差 + 各侧各档走簿 (一式一任务)
void fit(Model &m, const std::vector<Row> &rows, std::span<const uint32_t> idx, misc::exec::ForkJoin &ex) {
  std::vector<double> B(idx.size() * kExpos);
  for (std::size_t i = 0; i < idx.size(); ++i) {
    const Row &r = rows[idx[i]];
    Inputs in;
    for (int j = 0; j < kInputs; ++j)
      in[j] = r.in[j];
    const Expos x = m.x(in);
    std::copy(x.begin(), x.end(), B.begin() + static_cast<std::ptrdiff_t>(i * kExpos));
  }
  ex.tasks(1 + kSides * kAmts, [&](int t, int) {
    std::vector<double> y(idx.size());
    for (std::size_t i = 0; i < idx.size(); ++i) {
      const Row &r = rows[idx[i]];
      y[i] = t == 0 ? r.n1 : r.e[(t - 1) / kAmts][(t - 1) % kAmts];
    }
    const Vec th = ppml(B, y);
    double *out = t == 0 ? m.spread : m.walk[(t - 1) / kAmts][(t - 1) % kAmts];
    std::copy(th.begin(), th.end(), out);
  });
}

// 至多 n 个下标 (定种子抽, 升序)
std::vector<uint32_t> pick(std::vector<uint32_t> idx, std::size_t n) {
  if (idx.size() > n) {
    std::shuffle(idx.begin(), idx.end(), std::mt19937_64(kSeed));
    idx.resize(n);
    std::sort(idx.begin(), idx.end());
  }
  return idx;
}

double quantile(std::vector<double> v, double q) {
  assert(!v.empty());
  const auto at = v.begin() + static_cast<std::ptrdiff_t>(q * static_cast<double>(v.size() - 1));
  std::nth_element(v.begin(), at, v.end());
  return *at;
}

// (日, 资产, 时刻) → [0, 1) 哈希
double unit_hash(const Record &r) {
  uint64_t z = (static_cast<uint64_t>(r.date) << 32 | r.asset) * 0x9E3779B97F4A7C15ull + static_cast<uint64_t>(r.clock);
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
  return static_cast<double>((z ^ (z >> 31)) >> 11) * 0x1.0p-53;
}

} // namespace

std::optional<Model> train(Progress &p, const std::atomic<bool> &cancel) {
  const std::vector<Ymd> days = sample_days();
  assert(!days.empty() && "本地没有逐笔日文件");
  drop_stale(days);
  const fundamental::Catalog cat;
  fundamental::Ids ids(fundamental::Ids::Cover::Full);
  for (std::size_t g = 0; g < asset_axis().size(); ++g)
    ids.add(asset_axis().code(g));
  p.begin(Phase::Loading, days.size());
  const std::vector<DayAgg> agg = daily(cat, ids, days);

  // 样本日 → 行 (留 kKeep 行)
  const double keep = std::min(1.0, static_cast<double>(kKeep) / static_cast<double>(days.size() * kPerDay));
  Sampler sampler;
  Bar1mDay bd;
  fundamental::Scratch xs;
  std::vector<Row> rows;
  Model m;
  for (std::size_t j = 0; j < days.size(); ++j) {
    if (cancel.load(std::memory_order_relaxed))
      return std::nullopt;
    const std::vector<Record> recs = sampler.day(days[j]);
    if (cat.find("bar1m", days[j])) {
      bd.load(cat, ids, xs, days[j]);
      const std::size_t n0 = rows.size();
      for (const Record &r : recs)
        if (unit_hash(r) < keep)
          if (const std::optional<Row> o = row_of(r, agg[j], r.asset < bd.A ? bd.asset(r.asset) : nullptr, agg[j].mret1))
            rows.push_back(*o);
      if (rows.size() > n0) {
        m.first = m.first ? m.first : days[j], m.last = days[j];
        ++m.days;
      }
    }
    p.publish(1);
  }
  assert(!rows.empty() && "样本日都没有可用的分钟 K / 日线");
  m.rows = rows.size();

  // 变换: 连续暴露的缩尾界 (0.1% / 99.9%) + lp 中位; 输入分位
  {
    std::vector<Expos> raws(rows.size());
    for (std::size_t i = 0; i < rows.size(); ++i) {
      Inputs in;
      for (int j = 0; j < kInputs; ++j)
        in[j] = rows[i].in[j];
      raws[i] = raw(in);
    }
    std::vector<double> v(rows.size());
    for (int j = 0; j < kExpos; ++j)
      if (kWinsor[j]) {
        for (std::size_t i = 0; i < rows.size(); ++i)
          v[i] = raws[i][j];
        m.lo[j] = quantile(v, 0.001), m.hi[j] = quantile(v, 0.999);
      }
    for (std::size_t i = 0; i < rows.size(); ++i)
      v[i] = std::clamp(raws[i][kLp], m.lo[kLp], m.hi[kLp]);
    m.lp_center = quantile(v, 0.5);
    for (int j = 0; j < kInputs; ++j) {
      std::vector<double> w;
      for (const Row &r : rows)
        if (std::isfinite(r.in[j]))
          w.push_back(r.in[j]);
      for (int q = 0; q < kNQ; ++q)
        m.q[j][q] = quantile(w, kQs[q]);
    }
  }

  misc::exec::ForkJoin ex(misc::exec::fit(1 + kSides * kAmts));
  p.begin(Phase::Running, 2);
  // 留出最后一年: 之前各年拟合 → 留出年各侧各档 R² / MAE 的均值 (总成本 = h + e)
  const int test = std::ranges::max(rows, {}, &Row::year).year;
  std::vector<uint32_t> tr, te;
  for (uint32_t i = 0; i < rows.size(); ++i)
    (rows[i].year < test ? tr : te).push_back(i);
  if (!tr.empty()) {
    if (cancel.load(std::memory_order_relaxed))
      return std::nullopt;
    Model a = m;
    fit(a, rows, pick(tr, kFitRows), ex);
    double sse[kSides][kAmts] = {}, sst[kSides][kAmts] = {}, ab[kSides][kAmts] = {}, fx[kSides][kAmts] = {}, mean[kSides][kAmts] = {};
    for (const uint32_t i : te)
      for (int s = 0; s < kSides; ++s)
        for (int k = 0; k < kAmts; ++k)
          mean[s][k] += rows[i].h + rows[i].e[s][k];
    for (int s = 0; s < kSides; ++s)
      for (int k = 0; k < kAmts; ++k)
        mean[s][k] /= static_cast<double>(te.size());
    for (const uint32_t i : te) {
      Inputs in;
      for (int j = 0; j < kInputs; ++j)
        in[j] = rows[i].in[j];
      const Cost c = a.predict(in);
      for (int s = 0; s < kSides; ++s)
        for (int k = 0; k < kAmts; ++k) {
          const double y = rows[i].h + rows[i].e[s][k], d = c.c[s][k] - y;
          sse[s][k] += d * d, sst[s][k] += (y - mean[s][k]) * (y - mean[s][k]), ab[s][k] += std::abs(d), fx[s][k] += std::abs(kFixed - y);
        }
    }
    for (int s = 0; s < kSides; ++s)
      for (int k = 0; k < kAmts; ++k) {
        m.r2 += (1.0 - sse[s][k] / sst[s][k]) / (kSides * kAmts);
        m.mae += ab[s][k] / static_cast<double>(te.size()) / (kSides * kAmts);
        m.mae_fixed += fx[s][k] / static_cast<double>(te.size()) / (kSides * kAmts);
      }
    m.test_year = test, m.test_rows = te.size();
  }
  p.publish(1);
  if (cancel.load(std::memory_order_relaxed))
    return std::nullopt;
  std::vector<uint32_t> all(rows.size());
  for (uint32_t i = 0; i < all.size(); ++i)
    all[i] = i;
  fit(m, rows, pick(std::move(all), kFitRows), ex);
  p.publish(1);
  return m;
}

} // namespace cost
