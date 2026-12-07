#include "cost/Fit.hpp"
#include "cost/Sample.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "fundamental/AssetAxis.hpp"
#include "misc/exec.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace cost {

namespace {

using misc::Ymd;
constexpr std::size_t kPerDay = kSampleStocks * (120 + 117);      // 一日样本数上限: 只数 × 连续竞价分钟
constexpr double kFixed = 1e-3;                                   // 对照: 固定千 1
constexpr double kNaN = std::numeric_limits<double>::quiet_NaN(); //

// ---------------------------------------------------------------- all.bar 库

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

// 时刻 T 已走完的最后一个 L_1min 行
int row_at(int32_t T) {
  const int m = static_cast<int>(std::upper_bound(kGrid.end, kGrid.end + 241, T) - kGrid.end);
  assert(m >= 1 && "T 须在 09:25 撮合之后");
  return kGrid.row[m - 1];
}

// 层 lvl 的列 names → 列下标
template <size_t N>
std::vector<size_t> fields(size_t lvl, const char *const (&names)[N]) {
  const LevelInfo &li = level_info(TierId::Bar, lvl);
  std::vector<size_t> o;
  for (const char *n : names) {
    size_t i = 0;
    while (i < li.field_count && std::strcmp(li.fields[i].code, n) != 0)
      ++i;
    assert(i < li.field_count && "all.bar 缺成本模型的输入列 (库须按当前字段表重算)");
    o.push_back(i);
  }
  return o;
}

// all.bar 的读侧: 样本日 D 的 L_1min + 前一交易日 (D−1) 的 L_1day + 再前一日的全市场列
constexpr const char *kDay1Cols[] = {"amount_day", "amt_20d", "hl_20d", "close_day", "lim_up", "lim_dn", "close_adj_day", "ts_valid"}; // 前 4 = kDayCols
constexpr size_t kUp = 4, kDn = 5, kAdj = 6, kValid = 7;
static_assert(std::size(kDayCols) == 4);
struct Bar {
  const FeatureLib &lib;
  FeatureRead rd;
  std::vector<uint32_t> sub; // 全局 id → 库轴下标 (不在轴上 = ~0u)
  std::vector<size_t> min_f = fields(L_1min, kMinCols), day_f = fields(L_1day, kDay1Cols);
  FeatureRead::DayColumns mc, d1, d2;
  double mret = kNaN;

  explicit Bar(const FeatureLib &l) : lib(l), rd(l), sub(asset_axis().size(), ~0u) {
    for (size_t s = 0; s < lib.axis.size(); ++s)
      sub[lib.axis.global(s)] = static_cast<uint32_t>(s);
    mc.preallocate(lib.axis.size(), L_1min, min_f.size());
    d1.preallocate(lib.axis.size(), L_1day, day_f.size());
    d2.preallocate(lib.axis.size(), L_1day, day_f.size());
  }
  float at(const FeatureRead::DayColumns &c, size_t t, size_t i, uint32_t a) const { return static_cast<float>(c.get(t, i, a)); }
  // D 与前两个交易日都落了盘 → 读入; 否则 false
  bool load(Ymd d) {
    const auto it = std::lower_bound(lib.dates.begin(), lib.dates.end(), d);
    if (it == lib.dates.end() || *it != d || it - lib.dates.begin() < 2 || !rd.has_date(d) || !rd.has_date(it[-1]) || !rd.has_date(it[-2]))
      return false;
    rd.load_day_columns(d, min_f, mc);
    rd.load_day_columns(it[-1], day_f, d1);
    rd.load_day_columns(it[-2], day_f, d2);
    const size_t A = lib.axis.size();
    std::vector<float> c1(A), v1(A), c2(A), v2(A);
    for (uint32_t a = 0; a < A; ++a)
      c1[a] = at(d1, 0, kAdj, a), v1[a] = at(d1, 0, kValid, a), c2[a] = at(d2, 0, kAdj, a), v2[a] = at(d2, 0, kValid, a);
    mret = market_ret(c1.data(), v1.data(), c2.data(), v2.data(), A);
    return true;
  }
};

// ---------------------------------------------------------------- 行

struct Row {
  float in[kInputs];
  float n1; // 价差跳数 − 1
  float h;  // 半价差 (比例)
  float e[kSides][kAmts];
  int16_t year;
};

// 一条样本 → 行; 不合 (单边 / 不在库轴 / 输入不可用) → 无
std::optional<Row> row_of(const Record &r, const Bar &b) {
  const uint32_t a = r.asset < b.sub.size() ? b.sub[r.asset] : ~0u;
  if (r.flags != (kHasBid | kHasAsk) || !(r.mid > 0) || a == ~0u)
    return std::nullopt;
  const double mid = r.mid, n_tick = std::rint((r.ask1 - r.bid1) / kTick), h = (r.ask1 - r.bid1) / (2.0 * mid);
  const size_t t = static_cast<size_t>(row_at(r.clock));
  const float mn[std::size(kMinCols)] = {b.at(b.mc, t, 0, a), b.at(b.mc, t, 1, a)};
  float dy[std::size(kDayCols)];
  for (size_t i = 0; i < std::size(kDayCols); ++i)
    dy[i] = b.at(b.d1, 0, i, a);
  const std::optional<Inputs> in = inputs_of(mn, dy, b.mret);
  if (!(n_tick >= 1) || !in)
    return std::nullopt;
  Row o;
  for (int j = 0; j < kInputs; ++j)
    o.in[j] = static_cast<float>((*in)[j]);
  o.n1 = static_cast<float>(n_tick - 1), o.h = static_cast<float>(h), o.year = static_cast<int16_t>(r.date / 10000);
  for (int s = 0; s < kSides; ++s) {
    const double lim = b.at(b.d1, 0, s == kBuy ? kUp : kDn, a); // 前一日行的涨跌停 = 当日适用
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
  const FeatureLib lib = load_lib(kAllBar);
  assert(lib.ready() && "all.bar 特征库未建 (先 Beta → Compute)");
  Bar bar(lib);
  p.begin(Phase::Loading, days.size());

  // 样本日 → 行 (留 kKeep 行)
  const double keep = std::min(1.0, static_cast<double>(kKeep) / static_cast<double>(days.size() * kPerDay));
  Sampler sampler;
  std::vector<Row> rows;
  Model m;
  for (const Ymd d : days) {
    if (cancel.load(std::memory_order_relaxed))
      return std::nullopt;
    const std::vector<Record> recs = sampler.day(d);
    if (bar.load(d)) {
      const std::size_t n0 = rows.size();
      for (const Record &r : recs)
        if (unit_hash(r) < keep)
          if (const std::optional<Row> o = row_of(r, bar))
            rows.push_back(*o);
      if (rows.size() > n0) {
        m.first = m.first ? m.first : d, m.last = d;
        ++m.days;
      }
    }
    p.publish(1);
  }
  assert(!rows.empty() && "样本日都不在 all.bar 库的落盘日里");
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
      double edge[kHistBins + 1];
      for (int b = 0; b <= kHistBins; ++b)
        edge[b] = hist_edge(m.q[j], j, b);
      for (const double v : w)
        if (v >= edge[0] && v <= edge[kHistBins])
          m.hist[j][std::min<int>(kHistBins - 1, static_cast<int>(std::upper_bound(edge, edge + kHistBins + 1, v) - edge) - 1)] += 1.0 / static_cast<double>(w.size());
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
