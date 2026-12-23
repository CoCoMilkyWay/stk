// fund — 行情派生 build_market (长窗时序 + 全市场 / 行业截面 + 股本同比)
// 注意: 本文件依赖 NaN 语义, 必须在 CMake MATH_PRECISE 列表里 (-fno-fast-math).
#include "features/engine/fund/Data.hpp"

#include "data/engine/fund/Derive.hpp"
#include "lib/math/fit/Lsq.hpp"
#include "lib/math/stat/Stat.hpp"

#include <utility>

namespace features::fund::detail {

// 成对样本 (x, y) 一个 (缺对 → 空)
inline math::PairSums pair_of(bool ok, double x, double y) {
  math::PairSums p;
  if (ok)
    p.add(x, y);
  return p;
}

// ============================================================================
// 行情派生 build_market: 全史网格 (切片前, g0 = 0) + 全史资产态 → Market (只留 [g0, n_d)); 数据日 T 的值落行 T+1.
//   截面一律取活跃 (build_hist 的资产态, 与节点侧 Fund live 口 / all 库 cs_valid 同一份): 数据日 T 的成员 = T 日盘前活跃 (当日池),
//   键的截面 (resvol) = T+1 日盘前活跃 (选股表在 T 收盘按次日态取切片)
//   后复权价 P_T = close_T · adj_T (停牌携带), 成交 = volume_T > 0, 日收益 r_T = P_T / P_{T−1} − 1 (T 有成交)
//   市场收益 m_T = 活跃当日有成交者 r 的等权均值 (= 活跃等权指数日收益), 市场累计 I_T = Π (1 + m) (无 m 的日计 0);
//   行业同式: 成员再按 T 日盘前申万一级分槽, 各槽等权日收益累计成行业指数 I^g (与市场同一遍截面累加, 槽 0 = 市场)
//   扩张窗: 各口标称窗 W 取 min(W, 本资产可得史) (首个有价日起; 数据起点 / 新股同一条规则, 数据起点上全市场同窗长),
//           同口的短窗 / 跳过段 / 最少样本按 窗 / W 同比例缩 ⇒ 史满 W 后即标称口径, 之前也一直有值
//   ret_12_1  P_{T−20} / P_{T−250} − 1
//   ret_k     P_T / P_{T−k} − 1, k ∈ kRetLooks (与 ind_ret_k 同窗; 扩张: k 取 min(k, 可得史))
//   turn      换手 20 日均 / 250 日均 (换手 = volume / A 股流通股本, 首个成交日起停牌计 0)
//   ivol      近 250 日 (r, m) 成对 OLS 残差标准差 (≥ 120 对)
//   beta      近 156 周周收益对市场周收益 OLS 斜率 (≥ 52 周): 周收益 = 5 日滚动收益 P_T / P_{T−5} − 1 逐日采样
//             (对 I 同取), 窗 156 × 5 日, 不依赖自然周界; 扩张期周长取 min(5, 可得史)
//   trend     均线信号 A_L(T) = MA_L(P)_T / P_T (L ∈ kTrendLags). 每日截面回归 (T−h 日活跃, T−h 与 T 皆有成交, ≥ 200 只)
//             P_T / P_{T−h} − 1 ~ 1 + A(T−h) 得系数 b_T (h = 20, 数据起点后先按 h ≤ 已过日数 / 2 扩张; 去均值 + 相对岭:
//             史不满时长短均线重合, 协方差奇异); trend = Σ_L b̄_L · A_L(T), b̄ = 近 250 日有效 b_T 均值 (≥ 120 日)
//   resvol    残差波动 (Barra RESVOL 结构, 权重数据驱动). 三项: dastd = 近 250 日日收益标准差 (与 ivol 同窗同对),
//             cmra = 近 12 月 (21 日 / 月) 月末价 (含当前) 对数极差, hsigma = ivol. 键截面上 (≥ 200 只):
//             各项 z (等权均值 / 标准差, 截 ±3) → 合成 c = Σ w z, w = 近 250 日三项相关阵均值的第一主成分 (Σ w = 1)
//             → c 对 1 + beta + log 市值 截面 OLS 取残差 e → resvol = e / σ_e
//   ind_ret_k 所属行业 (行 T + 1 的当日适用行业) 的 I^g_T / I^g_{T−k} − 1, k ∈ kRetLooks
//   shares_yoy 行 d 总股本 / 日历日 −365 的 D 轴 floor 处 (含) 之前最近一个有效总股本 − 1 (行 = 总股本口的行, 逐资产, 无截面)
//   遍: A 固定资产块并行累加截面和 (块序归约, 与线程数无关) → B 串行解市场 / 行业收益与回归系数 → C per-A 并行前缀和出各列
//       → D resvol 三次截面归约 (矩 → 相关阵 → 正交回归) + per-A 写出
// ============================================================================
constexpr int kRet12Skip = 20, kRet12Look = 250;      // ret_12_1
constexpr int kRetLooks[] = {1, 5, 20, 60, 120, 250}; // ret_{1,5,20,60,120,250}d / ind_ret_{1,5,20,60,120,250}d 同窗
static_assert(std::size(kRetLooks) == mk_ret_250d - mk_ret_1d + 1 && std::size(kRetLooks) == mk_ind_ret_250d - mk_ind_ret_1d + 1,
              "个股 / 行业收益回看窗须与 MarketItem 一一对应");
constexpr int kTurnShort = 20, kTurnLong = 250;
constexpr int kIvolWin = 250, kIvolMin = 120, kIvolFloor = 3;                           // 窗 / 最少对数 / 扩张期下限 (残差标准差须 ≥ 3 对)
constexpr int kWeek = 5, kBetaWin = 156 * kWeek, kBetaMin = 52 * kWeek, kBetaFloor = 2; // β: 周长 / 窗 / 最少对数 / 扩张期下限
constexpr int kTrendLags[] = {3, 5, 10, 20, 50, 100, 200, 300, 400};
constexpr int kTrendK = static_cast<int>(std::size(kTrendLags));
constexpr int kTrendZZ = kTrendK * (kTrendK + 1) / 2;           // Σ A Aᵀ 上三角
constexpr int kTrendAcc = 1 + kTrendK + kTrendZZ + 1 + kTrendK; // 每日截面累加: n | Σ A | Σ A Aᵀ | Σ y | Σ A y
constexpr int kTrendH = 20;
constexpr int kTrendMean = 250, kTrendMeanMin = 120;
constexpr double kTrendRidge = 1e-4; // 相对岭: 协方差对角 × (1 + λ)
constexpr int kMonth = 21, kCmraMonths = 12;
constexpr int kResK = 5;                                            // resvol 暂存项: dastd | cmra | hsigma (= ivol) | beta | log 市值 (非样本格全 NaN)
constexpr int kResMean = 250;                                       // 相关阵平滑窗
constexpr double kResClip = 3.0;                                    // z 截尾
constexpr int kCsMinN = 200;                                        // 截面最少只数 (trend / resvol)
constexpr int kMarketBlocks = 16;                                   // 截面累加的固定资产块数
constexpr int kInds = static_cast<int>(data::fund::kSw2021L1Count); // 日收益截面的槽: 0 = 全市场 (活跃成员行业皆已知, 行业 0 空出给市场), 1.. = 申万一级

// 扩张窗内按比例缩的量 k · w / W: 下取整 (跳过段) / 上取整 (短窗 / 最少样本)
constexpr int scale_dn(int k, int w, int W) { return k * w / W; }
constexpr int scale_up(int k, int w, int W) { return (k * w + W - 1) / W; }

// per-A 数据日序列 + 价格前缀和 (线程私有, 逐资产复用)
struct Quote {
  std::vector<double> P; // 后复权价 (无价 NaN)
  std::vector<float> V;  // 成交量 (无行 NaN)
  Prefix<Sums<2>> cs;    // Σ 有价 P | 有价日数
  int first = -1;        // 首个有价日 (−1 = 无)
  explicit Quote(int n_d) : P(sz(n_d)), V(sz(n_d)), cs(n_d) {}

  void load(const Data &D, int a) {
    const int n_d = D.f.n_g;
    const float *close = D.f.row(f_close, a), *adj = D.f.row(f_adj, a), *volume = D.f.row(f_volume, a);
    first = -1;
    for (int T = 0; T < n_d; ++T) {
      const float c = T + 1 < n_d ? close[T + 1] : kNaNF;
      const double v = static_cast<double>(c) * static_cast<double>(adj[T]);
      const bool ok = std::isfinite(v);
      if (ok && first < 0)
        first = T;
      P[sz(T)] = ok ? v : kNaND;
      V[sz(T)] = volume[T];
      cs.add(T, {ok ? v : 0.0, ok ? 1.0 : 0.0});
    }
  }
  bool traded(int T) const { return V[sz(T)] > 0.0f; }
  double price(int T) const { return P[sz(T)]; }
  // T 日可得的日收益数 (首个有价日起; 无价 → −1)
  int hist(int T) const { return first >= 0 && T >= first ? T - first : -1; }
  // A_L(T) = MA_L(P)_T / P_T, L 扩张到 min(L, 可得史); 窗内有缺价 / T 无价 → NaN
  double sig(int T, int L) const {
    const int h = hist(T);
    if (h < 0)
      return kNaND;
    L = std::min(L, h + 1);
    const auto w = cs.win(T + 1 - L, T + 1);
    if (w[1] != L)
      return kNaND;
    return w[0] / L / price(T);
  }
};

// 趋势截面回归 (去均值, 截距不出): 由累加 c (布局 kTrendAcc) 解 (C + λ diag C) b = c_Ay, C = 信号协方差; n 不足 / 非正定 → false
bool solve_trend(const double *c, double (&b)[kTrendK]) {
  const double n = c[0];
  if (n < kCsMinN)
    return false;
  const double *sa = c + 1, *saa = sa + kTrendK, sy = saa[kTrendZZ], *say = saa + kTrendZZ + 1;
  double C[kTrendK * kTrendK];
  for (int i = 0; i < kTrendK; ++i) {
    for (int j = i; j < kTrendK; ++j)
      C[j * kTrendK + i] = saa[math::lsq::tri_index(i, j, kTrendK)] - sa[i] * sa[j] / n;
    C[i * kTrendK + i] *= 1.0 + kTrendRidge;
    b[i] = say[i] - sa[i] * sy / n;
  }
  if (!math::lsq::chol(C, kTrendK, 1e-12))
    return false;
  math::lsq::chol_solve(C, kTrendK, b);
  return true;
}

// 截面归约: 资产按下标模 kMarketBlocks 交错分成固定块并行 (老股全史 / 新股短史混匀, 块块重轻相当),
// put(a, tid, at) 经 at(i) 往第 i 行 [W] 累加 (i ∈ [0, n)), 块序求和 → [n × W] (与线程数无关)
template <class F>
std::vector<double> cross_sum(base::exec::ForkJoin &pool, int n_a, int n, int W, F put) {
  const std::size_t span = sz(n) * sz(W);
  std::vector<double> acc(sz(kMarketBlocks) * span, 0.0);
  pool.tasks(kMarketBlocks, [&](int blk, int tid) {
    double *base = acc.data() + sz(blk) * span;
    const auto at = [base, W](int i) { return base + sz(i) * sz(W); };
    for (int a = blk; a < n_a; a += kMarketBlocks)
      put(a, tid, at);
  });
  std::vector<double> s(span, 0.0);
  for (int blk = 0; blk < kMarketBlocks; ++blk)
    for (std::size_t j = 0; j < span; ++j)
      s[j] += acc[sz(blk) * span + j];
  return s;
}

// 正相关阵 (3×3) 第一主成分: 幂迭代 (起点全 1, 收敛到全正特征向量), 归一到 Σ w = 1
void pc1(const double (&c)[3][3], double (&w)[3]) {
  double v[3] = {1.0, 1.0, 1.0};
  for (int it = 0; it < 64; ++it) {
    double u[3], n = 0.0;
    for (int i = 0; i < 3; ++i) {
      u[i] = c[i][0] * v[0] + c[i][1] * v[1] + c[i][2] * v[2];
      n += u[i] * u[i];
    }
    n = std::sqrt(n);
    for (int i = 0; i < 3; ++i)
      v[i] = u[i] / n;
  }
  const double s = v[0] + v[1] + v[2];
  for (int i = 0; i < 3; ++i)
    w[i] = v[i] / s;
}
namespace {

struct MarketSeries {
  int first, trend_start;
  std::vector<double> returns, index;
  Prefix<Sums<kTrendK + 1>> trend;
};

MarketSeries market_series(base::exec::ForkJoin &pool, Data &D, int g0) {
  const Axes &axes = D.axes;
  const int n_a = axes.n_a, n_d = axes.n_d();
  const auto member = [&](int a, int d) { return D.u(u_live, a, d) != 0; };

  // 数据起点 t0 = 最早有价的活跃日 (趋势回归的扩张基准)
  int t0 = n_d;
  for (int a = 0; a < n_a; ++a) {
    const float *close = D.f.row(f_close, a), *adj = D.f.row(f_adj, a);
    for (int T = 0; T < std::min(t0, n_d - 1); ++T)
      if (member(a, T) && std::isfinite(static_cast<double>(close[T + 1]) * static_cast<double>(adj[T]))) {
        t0 = T;
        break;
      }
  }
  const auto horizon = [t0](int T) { return std::max(1, std::min(kTrendH, (T - t0) / 2)); };

  // ---- A: 固定资产块累加 市场收益和 | 成员数 [T], 趋势截面 [T − t_lo] ----
  const int t_lo = std::max(t0 + 1, g0 - kTrendMean); // b̄ 最早窗的起点
  const int n_t = std::max(0, n_d - t_lo);
  std::vector<double> market_sums, trend_sums;
  {
    std::vector<Quote> qs(sz(pool.threads()), Quote(n_d));
    market_sums = cross_sum(pool, n_a, n_d, 2 * kInds, [&](int a, int tid, auto at) {
      Quote &q = qs[sz(tid)];
      q.load(D, a);
      const std::uint8_t *ind = D.u.row(u_ind, a);
      for (int T = 1; T < n_d; ++T) {
        if (!(member(a, T) && q.traded(T)))
          continue;
        const double r = q.price(T) / q.price(T - 1) - 1.0;
        if (!std::isfinite(r))
          continue;
        assert(ind[T] > 0 && "活跃成员的行业已知 (State::live)");
        double *c = at(T);
        c[0] += r;
        c[1] += 1.0;
        c[2 * ind[T]] += r;
        c[2 * ind[T] + 1] += 1.0;
      }
    });
    trend_sums = cross_sum(pool, n_a, n_t, kTrendAcc, [&](int a, int tid, auto at) {
      Quote &q = qs[sz(tid)];
      q.load(D, a);
      for (int T = t_lo; T < n_d; ++T) {
        const int s = T - horizon(T);
        if (!(member(a, s) && q.traded(T) && q.traded(s)))
          continue;
        double z[kTrendK];
        bool ok = true;
        for (int k = 0; k < kTrendK && ok; ++k)
          ok = std::isfinite(z[k] = q.sig(s, kTrendLags[k]));
        const double y = q.price(T) / q.price(s) - 1.0;
        if (!(ok && std::isfinite(y)))
          continue;
        double *c = at(T - t_lo);
        double *sa = c + 1, *saa = sa + kTrendK, *say = saa + kTrendZZ + 1;
        c[0] += 1.0;
        for (int i = 0, o = 0; i < kTrendK; ++i) {
          sa[i] += z[i];
          say[i] += z[i] * y;
          for (int j = i; j < kTrendK; ++j, ++o)
            saa[o] += z[i] * z[j];
        }
        saa[kTrendZZ] += y;
      }
    });
  }

  // ---- B: 市场 / 行业日收益 → 累计指数 (槽 g: [g · n_d + T]; 槽 0 = 市场), 趋势系数前缀和 ----
  std::vector<double> returns(sz(n_d), kNaND);
  std::vector<double> index(sz(kInds) * sz(n_d), 1.0);
  for (int g = 0; g < kInds; ++g) {
    double *ig = index.data() + sz(g) * sz(n_d);
    for (int T = 1; T < n_d; ++T) {
      const double *s = market_sums.data() + sz(T) * sz(2 * kInds) + sz(2 * g);
      const double r = s[1] > 0.0 ? s[0] / s[1] : kNaND;
      if (g == 0)
        returns[sz(T)] = r;
      ig[T] = ig[T - 1] * (1.0 + (std::isfinite(r) ? r : 0.0));
    }
  }
  Prefix<Sums<kTrendK + 1>> trend(n_t); // 有效 b_T 之和 | 个数
  for (int i = 0; i < n_t; ++i) {
    double b[kTrendK];
    Sums<kTrendK + 1> x{};
    if (solve_trend(trend_sums.data() + sz(i) * kTrendAcc, b)) {
      std::copy(std::begin(b), std::end(b), x.v);
      x[kTrendK] = 1.0;
    }
    trend.add(i, x);
  }
  return {t0, t_lo, std::move(returns), std::move(index), std::move(trend)};
}

struct ResidualPanel {
  int first, warm, count;
  std::vector<float> values;

  float *at(int a, int T) { return values.data() + (sz(a) * sz(count) + sz(T - warm)) * sz(kResK); }
};

ResidualPanel asset_columns(base::exec::ForkJoin &pool, Data &D, int g0, const MarketSeries &series) {
  const Axes &axes = D.axes;
  const int n_a = axes.n_a, n_d = axes.n_d();
  const auto member = [&](int a, int d) { return D.u(u_live, a, d) != 0; };
  const auto &[t0, t_lo, returns, index, trend] = series;
  // ---- C: per-A 前缀和出各列 (数据日 T ∈ [T_lo = g0 − 1, n_d − 1) → 行 T + 1); resvol 暂存项从 T_c 起 (相关阵平滑窗); 股本同比逐行 ----
  Grid<float, kMarketCount> &mk = D.market;
  mk.alloc(n_a, g0, n_d - g0, kNaNF);
  std::vector<int> ago(sz(n_d - g0)); // 行 d 的日历日 −365 不晚于的末个 D 轴下标
  for (int d = g0; d < n_d; ++d)
    ago[sz(d - g0)] = axes.upper(base::add_days(axes.dates[sz(d)], -365)) - 1;
  const int T_lo = std::max(0, g0 - 1), T_c = std::max(0, T_lo - kResMean), n_c = n_d - 1 - T_c;
  ResidualPanel residual{T_lo, T_c, n_c, std::vector<float>(sz(n_a) * sz(n_c) * sz(kResK), kNaNF)};
  strips(pool, n_a, [&](int a0, int a1, int) {
    Quote q(n_d);
    Prefix<Sums<2>> to(n_d);                 // 换手之和 | 有效日数
    Prefix<math::PairSums> im(n_d), wk(n_d); // 日 / 周收益对市场的成对样本
    for (int a = a0; a < a1; ++a) {
      const float *close = D.f.row(f_close, a), *sh = D.f.row(f_shares, a), *fl = D.f.row(f_float, a);
      float last = kNaNF;
      for (int d = g0, j = 0; d < n_d; ++d) {
        for (; j <= ago[sz(d - g0)]; ++j)
          if (std::isfinite(sh[j]))
            last = sh[j];
        mk.g[mk_shares_yoy][mk.at(a, d)] = (std::isfinite(sh[d]) && std::isfinite(last)) ? sh[d] / last - 1.0f : kNaNF;
      }
      q.load(D, a);
      if (q.first < 0)
        continue;
      int ft = -1; // 首个成交日
      for (int T = 0; T < n_d; ++T) {
        if (ft < 0 && q.traded(T))
          ft = T;
        const double fs = fl[T];
        const double tv = (ft >= 0 && std::isfinite(fs)) ? (q.traded(T) ? q.V[sz(T)] / fs : 0.0) : kNaND;
        const bool tv_ok = std::isfinite(tv);
        to.add(T, {tv_ok ? tv : 0.0, tv_ok ? 1.0 : 0.0});
        const double r = (T > 0 && q.traded(T)) ? q.price(T) / q.price(T - 1) - 1.0 : kNaND;
        const bool pr = std::isfinite(r) && std::isfinite(returns[sz(T)]);
        im.add(T, pair_of(pr, returns[sz(T)], r));
        const int k = std::min(kWeek, q.hist(T));
        const double rw = (k > 0 && q.traded(T)) ? q.price(T) / q.price(T - k) - 1.0 : kNaND;
        const bool pw = std::isfinite(rw);
        wk.add(T, pair_of(pw, pw ? index[sz(T)] / index[sz(T - k)] - 1.0 : 0.0, rw));
      }

      for (int T = T_c; T + 1 < n_d; ++T) {
        const int h = q.hist(T);
        if (h < 0)
          continue;
        float v[kMarketCount];
        std::fill(std::begin(v), std::end(v), kNaNF);
        float *r = residual.at(a, T);
        // ivol (= hsigma) / dastd
        {
          const int win = std::min(kIvolWin, h);
          const math::PairSums s = im.win(T + 1 - win, T + 1);
          if (s.n >= std::max(kIvolFloor, scale_up(kIvolMin, win, kIvolWin))) {
            const double xx = s.cxx(), yy = s.cyy(), xy = s.cxy();
            r[0] = static_cast<float>(std::sqrt(std::max(0.0, yy / (s.n - 1))));
            if (xx > 0.0)
              r[2] = v[mk_ivol] = static_cast<float>(std::sqrt(std::max(0.0, (yy - xy * xy / xx) / (s.n - 2))));
          }
        }
        // beta
        {
          const int win = std::min(kBetaWin, h);
          const math::PairSums s = wk.win(T + 1 - win, T + 1);
          if (const double xx = s.cxx(); s.n >= std::max(kBetaFloor, scale_up(kBetaMin, win, kBetaWin)) && xx > 0.0)
            r[3] = v[mk_beta] = static_cast<float>(s.cxy() / xx);
        }
        // resvol 暂存: 样本 = 键截面 (T+1 日盘前活跃) ∧ 五项皆有限, 否则整格记无. 只供 resvol 的两项只给键截面算:
        //   cmra = 月末价 P_{T − k·L} (k = 0..K) 的对数极差, 月长 L 随可得史扩张; log 市值 = log(收盘 × 总股本)
        if (member(a, T + 1)) {
          const int L = std::max(1, std::min(kMonth * kCmraMonths, h) / kCmraMonths), K = std::min(kCmraMonths, h / L);
          double hi = q.price(T), lo = hi;
          for (int k = 1; k <= K; ++k) {
            hi = std::max(hi, q.price(T - k * L));
            lo = std::min(lo, q.price(T - k * L));
          }
          r[1] = static_cast<float>(std::log(hi / lo));
          r[4] = static_cast<float>(std::log(static_cast<double>(close[T + 1]) * static_cast<double>(sh[T])));
        }
        if (!std::isfinite(r[0] + r[1] + r[2] + r[3] + r[4]))
          std::fill_n(r, kResK, kNaNF);
        if (T < T_lo)
          continue;
        // ret_12_1 / ret_k
        if (const int look = std::min(kRet12Look, h); look > 0)
          v[mk_ret_12_1] = static_cast<float>(q.price(T - scale_dn(kRet12Skip, look, kRet12Look)) / q.price(T - look) - 1.0);
        for (std::size_t k = 0; k < std::size(kRetLooks); ++k)
          if (const int look = std::min(kRetLooks[k], h); look > 0)
            v[mk_ret_1d + k] = static_cast<float>(q.price(T) / q.price(T - look) - 1.0);
        // turn
        if (ft >= 0 && T >= ft) {
          const int lw = std::min(kTurnLong, T - ft + 1), sw = std::max(1, scale_up(kTurnShort, lw, kTurnLong));
          const auto l = to.win(T + 1 - lw, T + 1), s = to.win(T + 1 - sw, T + 1);
          if (l[1] == lw && s[1] == sw) {
            const double lo = l[0] / lw, sh_ = s[0] / sw;
            if (lo > 0.0)
              v[mk_turn_20_250] = static_cast<float>(sh_ / lo);
          }
        }
        // trend
        if (T >= t_lo) {
          const int bw = std::min(kTrendMean, T - t0);
          const auto w = trend.win(std::max(0, T + 1 - bw - t_lo), T - t_lo + 1);
          const double n = w[kTrendK];
          if (n >= std::max(1, scale_up(kTrendMeanMin, bw, kTrendMean))) {
            double e = 0.0;
            for (int k = 0; k < kTrendK; ++k)
              e += w[sz(k)] / n * q.sig(T, kTrendLags[k]);
            v[mk_trend] = static_cast<float>(e);
          }
        }
        // ind_ret: 行 T + 1 所属行业 (当日适用) 的等权指数在数据日 T 的 k 日收益
        if (const int g = D.u(u_ind, a, T + 1); g > 0) {
          const double *ig = index.data() + sz(g) * sz(n_d);
          for (std::size_t k = 0; k < std::size(kRetLooks); ++k)
            if (T >= kRetLooks[k])
              v[mk_ind_ret_1d + k] = static_cast<float>(ig[T] / ig[T - kRetLooks[k]] - 1.0);
        }
        for (std::size_t c = 0; c <= mk_ind_ret_250d; ++c)
          mk.g[c][mk.at(a, T + 1)] = v[c];
      }
    }
  });
  return residual;
}

void residual_volatility(base::exec::ForkJoin &pool, Data &D, ResidualPanel &residual) {
  const int n_a = D.axes.n_a, n_d = D.axes.n_d();
  const int T_lo = residual.first, T_c = residual.warm, n_c = residual.count;
  auto &mk = D.market;
  // ---- D: resvol (样本格 = res 有值格, C 里已判) ----
  // D1 三项截面矩: n | Σ x | Σ x²
  const std::vector<double> moms = cross_sum(pool, n_a, n_c, 7, [&](int a, int, auto at) {
    for (int i = 0; i < n_c; ++i) {
      const float *r = residual.at(a, T_c + i);
      if (!std::isfinite(r[0]))
        continue;
      double *acc = at(i);
      acc[0] += 1.0;
      for (int k = 0; k < 3; ++k) {
        acc[1 + k] += r[k];
        acc[4 + k] += static_cast<double>(r[k]) * r[k];
      }
    }
  });
  // 截面 z (截 ±kResClip); 非样本格 / 该日样本不足 / 某项无离散 → 无
  std::vector<double> mu(sz(n_c) * 3, kNaND), sd(sz(n_c) * 3, kNaND);
  for (int i = 0; i < n_c; ++i) {
    const double *s = moms.data() + sz(i) * 7, n = s[0];
    if (n < kCsMinN)
      continue;
    for (int k = 0; k < 3; ++k) {
      const double u = s[1 + k] / n, var = s[4 + k] / n - u * u;
      if (var > 0.0) {
        mu[sz(i) * 3 + sz(k)] = u;
        sd[sz(i) * 3 + sz(k)] = std::sqrt(var);
      }
    }
  }
  const auto zs = [&](int a, int T, double (&z)[3]) {
    const std::size_t i = sz(T - T_c) * 3;
    const float *r = residual.at(a, T);
    for (int k = 0; k < 3; ++k)
      z[k] = std::clamp((r[k] - mu[i + sz(k)]) / sd[i + sz(k)], -kResClip, kResClip);
    return std::isfinite(z[0] + z[1] + z[2]);
  };
  // D2 相关阵: Σ z_i z_j (上三角 00 01 02 11 12 22) → 逐日相关阵前缀和
  const std::vector<double> zz = cross_sum(pool, n_a, n_c, 6, [&](int a, int, auto at) {
    for (int t = 0; t < n_c; ++t) {
      double z[3];
      if (!zs(a, T_c + t, z))
        continue;
      double *acc = at(t);
      for (int i = 0, o = 0; i < 3; ++i)
        for (int j = i; j < 3; ++j, ++o)
          acc[o] += z[i] * z[j];
    }
  });
  Prefix<Sums<7>> rho(n_c); // 相关阵上三角之和 | 有效日数
  for (int i = 0; i < n_c; ++i) {
    const double *s = zz.data() + sz(i) * 6;
    const double d0 = std::sqrt(s[0]), d1 = std::sqrt(s[3]), d2 = std::sqrt(s[5]);
    const bool ok = d0 > 0.0 && d1 > 0.0 && d2 > 0.0; // 该日无 z (样本不足 / 无离散) ⇒ 和为 0
    rho.add(i, ok ? Sums<7>{1.0, s[1] / (d0 * d1), s[2] / (d0 * d2), 1.0, s[4] / (d1 * d2), 1.0, 1.0} : Sums<7>{});
  }
  // 合成权重 w_T = 近 kResMean 日相关阵均值的第一主成分 (T ∈ [T_lo, n_d − 1))
  const int n_o = n_d - 1 - T_lo;
  std::vector<double> weight(sz(n_o) * 3, kNaND);
  for (int T = T_lo; T + 1 < n_d; ++T) {
    const auto w = rho.win(std::max(0, T - T_c + 1 - kResMean), T - T_c + 1);
    const double n = w[6];
    if (n == 0)
      continue;
    double s[6];
    for (int k = 0; k < 6; ++k)
      s[k] = w[sz(k)] / n;
    const double c[3][3] = {{s[0], s[1], s[2]}, {s[1], s[3], s[4]}, {s[2], s[4], s[5]}};
    double pw[3];
    pc1(c, pw);
    std::copy(std::begin(pw), std::end(pw), weight.begin() + static_cast<std::ptrdiff_t>(sz(T - T_lo) * 3));
  }
  const auto comp = [&](int a, int T, double &c) {
    double z[3];
    const double *w = weight.data() + sz(T - T_lo) * 3;
    if (!zs(a, T, z))
      return false;
    c = w[0] * z[0] + w[1] * z[1] + w[2] * z[2];
    return std::isfinite(c);
  };
  // D3 正交回归 c ~ 1 + β + s: n | Σβ Σs | Σββ Σβs Σss | Σc Σβc Σsc Σcc
  const std::vector<double> reg = cross_sum(pool, n_a, n_o, 10, [&](int a, int, auto at) {
    for (int i = 0; i < n_o; ++i) {
      double c;
      if (!comp(a, T_lo + i, c))
        continue;
      const float *r = residual.at(a, T_lo + i);
      const double b = r[3], s = r[4];
      const double row[10] = {1.0, b, s, b * b, b * s, s * s, c, b * c, s * c, c * c};
      double *acc = at(i);
      for (int k = 0; k < 10; ++k)
        acc[k] += row[k];
    }
  });
  struct Fit {
    double c0, b0, s0, gb, gs, se; // 均值 c̄ β̄ s̄ | 斜率 | 残差标准差
  };
  std::vector<Fit> fit(sz(n_o), Fit{kNaND, kNaND, kNaND, kNaND, kNaND, kNaND});
  for (int i = 0; i < n_o; ++i) {
    const double *s = reg.data() + sz(i) * 10, n = s[0];
    if (n < kCsMinN)
      continue;
    const double bb = s[3] - s[1] * s[1] / n, bs_ = s[4] - s[1] * s[2] / n, ss = s[5] - s[2] * s[2] / n;
    const double bc = s[7] - s[1] * s[6] / n, sc = s[8] - s[2] * s[6] / n, cc = s[9] - s[6] * s[6] / n;
    const double det = bb * ss - bs_ * bs_;
    if (!(det > 1e-12 * bb * ss))
      continue;
    const double gb = (ss * bc - bs_ * sc) / det, gs = (bb * sc - bs_ * bc) / det;
    const double ssr = cc - gb * bc - gs * sc;
    if (ssr > 0.0)
      fit[sz(i)] = {s[6] / n, s[1] / n, s[2] / n, gb, gs, std::sqrt(ssr / n)};
  }
  pool.rows(n_a, [&](int a0, int a1, int) {
    for (int a = a0; a < a1; ++a)
      for (int T = T_lo; T + 1 < n_d; ++T) {
        double c;
        const Fit &f = fit[sz(T - T_lo)];
        const float *r = residual.at(a, T);
        if (std::isfinite(f.se) && comp(a, T, c))
          mk.g[mk_resvol][mk.at(a, T + 1)] = static_cast<float>((c - f.c0 - f.gb * (r[3] - f.b0) - f.gs * (r[4] - f.s0)) / f.se);
      }
  });
}

} // namespace

void build_market(base::exec::ForkJoin &pool, Data &D, int g0) {
  assert(D.f.g0 == 0 && D.f.n_g == D.axes.n_d() && "build_market 须在切片前");
  ResidualPanel residual = asset_columns(pool, D, g0, market_series(pool, D, g0));
  residual_volatility(pool, D, residual);
}

} // namespace features::fund::detail
