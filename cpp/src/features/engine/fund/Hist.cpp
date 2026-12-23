// fund — 资产态 + 估值史 build_hist (逐资产沿全 D 轴走一遍状态机)
// 注意: 本文件依赖 NaN 语义, 必须在 CMake MATH_PRECISE 列表里 (-fno-fast-math).
#include "features/engine/fund/State.hpp"

#include "lib/math/fit/Lsq.hpp"
#include "lib/rule/ValRoll.hpp"

namespace features::fund::detail {

// ============================================================================
// 资产态 + 估值史 build_hist: 全史状态机 + 全史网格 (切片前, g0 = 0); 逐资产沿全 D 轴走一遍, 同一遍出两样, 无截面.
//   资产态 u_live [a · n_d + d] = d 日盘前活跃 (State::live; 全系统唯一一次判定, 状态机只推事件); 行业 u_ind 同遍 replay (行业截面的分组)
//   估值史 → Hist (只留 [g0, n_d)); 只读本资产的资产态行.
//   滚动分位 = lib/rule/ValRoll.hpp (Market VAL 页同一个核), 窗长 5 年; 行 d 的值 = 数据日 d−1 收盘后可知 (同 dy_ttm).
//   七口 v: 估值口 = 收益率 EP / BP / SP / CP = 归母净利 TTM / 归母权益 MRQ / 营收 TTM / 经营现金流 TTM ÷ 收盘总市值, DY = dy_ttm;
//          质量口 = roe_ttm / roa_ttm. 可算点 = 活跃 ∧ v 有限 (收益率 ≤ 0 照排, 在最贵端)
//   键: 估值口 = 贵度 −v (高 = 贵, 即倍数口径的分位), 质量口 = v (高 = 好)
//   <口>_pct5y   = 窗内键 ≤ 当日的权重和 / 权重和 (%; 当日不可算 → NaN)
//   最低档线 L   = 窗内键加权首档 (kBandQs[0]) 分位处的 v (估值口 = 最便宜档, 质量口 = 最差档);
//                 估值口换成价格线 P^adj · v / L (VAL 主图最下一条 band; L ≤ 0 → 无, v ≤ 0 照算 = 价格线落到 ≤ 0), 质量口 = L 本身
//   <口>_lo_curv = (日 − 3 自然年, 日] 内最低档线对时间 t (年) 的 OLS 二次拟合 y = a + b t + c t² 的 2c (年⁻²);
//                 估值口 y 除以窗内 (有线日) 后复权价均值 (价恒正: 线穿 0 照常; 量纲 = 均价的倍数, 跨股可比), 质量口原值 (百分点);
//                 当日无线 / 窗内首点距今不满 1 年 / 点数 < kCurvMin → NaN.
//                 < 0 = 底部拐头向下 (基本面预期转弱), > 0 = 拐头向上
//   遍: per-A 条带动态抢单 (史长不一): 状态机沿全 D 轴出资产态与七口 v → 各口逐日推进滚动窗出分位与最低档线 → 前缀和出各日曲度;
//       一律全史算 (前缀和原点 = 首个有线日, 与切片无关) ⇒ 续算 ≡ 全量
// ============================================================================
constexpr int kHistYears = 5, kCurvYears = 3; // 分位 / 最低档窗, 曲度窗 (自然年)
constexpr int kCurvMin = 120;                 // 曲度最少点数
constexpr int kCurvAcc = 9;                   // 前缀和: n | Σ t | Σ t² | Σ t³ | Σ t⁴ | Σ y | Σ t y | Σ t² y | Σ P^adj (估值口)

void build_hist(base::exec::ForkJoin &pool, Data &D, int g0) {
  const Axes &axes = D.axes;
  const int n_a = axes.n_a, n_d = axes.n_d(), n_g = n_d - g0;
  assert(D.f.g0 == 0 && D.f.n_g == n_d && "build_hist 须在切片前");
  const rule::valroll::Axis ax(axes.dates, kHistYears); // 各资产各口共用: 日历天 / 5 年窗
  const auto ready = [&](int u, int d) { return axes.dates[sz(u)] <= rule::valroll::years_before(axes.dates[sz(d)], rule::valroll::kReady); };
  std::vector<int> lo3(sz(n_d)); // 3 年窗首日
  for (int d = 0; d < n_d; ++d)
    lo3[sz(d)] = axes.upper(rule::valroll::years_before(axes.dates[sz(d)], kCurvYears));

  Grid<_Float16, 2 * kHvCount> &h = D.hist;
  h.alloc(n_a, g0, n_g, static_cast<_Float16>(kNaNF));
  const auto put = [&](std::size_t c, int a, int d, double x) {
    h.g[c][h.at(a, d)] = static_cast<_Float16>(std::isfinite(x) && std::fabs(x) < kFp16Max ? x : kNaND);
  };

  strips(pool, n_a, [&](int a0, int a1, int) {
    std::vector<float> v[kHvCount];
    for (auto &x : v)
      x.resize(sz(n_d));
    std::vector<float> key(sz(n_d));
    std::vector<double> price(sz(n_d)), band(sz(n_d));
    Prefix<Sums<kCurvAcc>> ps(n_d);
    std::vector<int> nx(sz(n_d) + 1);
    rule::valroll::Roll roll(ax);
    for (int a = a0; a < a1; ++a) {
      State s(D, a);
      std::uint8_t *live = D.u.row(u_live, a), *ind = D.u.row(u_ind, a);
      const float *close = D.f.row(f_close, a), *adj = D.f.row(f_adj, a);
      for (int d = 0; d < n_d; ++d) {
        s.step(d);
        live[d] = s.live(d);
        ind[d] = s.ind;
        const State::Base b = s.base(d);
        const bool cap = live[d] && std::isfinite(b.m) && b.m > 0.0f;
        v[hv_pe][sz(d)] = cap ? b.np / b.m : kNaNF;
        v[hv_pb][sz(d)] = cap ? b.eq / b.m : kNaNF;
        v[hv_ps][sz(d)] = cap ? b.rev / b.m : kNaNF;
        v[hv_pcf][sz(d)] = cap ? b.cf / b.m : kNaNF;
        v[hv_dy][sz(d)] = live[d] ? b.dy : kNaNF;
        v[hv_roe][sz(d)] = live[d] ? b.roe : kNaNF;
        v[hv_roa][sz(d)] = live[d] ? b.roa : kNaNF;
        // 后复权收盘 (行 d = 数据日 d−1: close 行 d × adj 行 d−1)
        price[sz(d)] = d > 0 ? static_cast<double>(close[d]) * static_cast<double>(adj[d - 1]) : kNaND;
      }

      for (std::size_t k = 0; k < kHvCount; ++k) {
        const float *x = v[k].data();
        const bool up = k >= hv_roe;
        for (int d = 0; d < n_d; ++d)
          key[sz(d)] = up ? x[d] : -x[d];
        roll.reset(key.data());

        // ---- 滚动窗 → 分位 + 最低档线 ----
        for (int d = 0; d < n_d; ++d) {
          band[sz(d)] = kNaND;
          if (!roll.to(d))
            continue;
          if (roll.ok(d) && d >= g0)
            put(k, a, d, 100.0 * roll.le(key[sz(d)]) / roll.w());
          const double L = x[roll.at(rule::valroll::kBandQs[0])];
          band[sz(d)] = up ? L : (L > 0.0 ? price[sz(d)] * x[d] / L : kNaND);
        }

        // ---- 最低档线前缀和 (t = 距首个有线日的年数) → 各日 3 年窗二次 OLS (按窗内 t 均值中心化) ----
        nx[sz(n_d)] = n_d; // nx[u] = u 起首个有线日
        for (int d = n_d; d-- > 0;)
          nx[sz(d)] = std::isfinite(band[sz(d)]) ? d : nx[sz(d) + 1];
        if (nx[0] == n_d)
          continue;
        const int o = ax.dd[sz(nx[0])];
        for (int d = 0; d < n_d; ++d) {
          const double y = band[sz(d)];
          if (!std::isfinite(y)) {
            ps.add(d);
            continue;
          }
          const double t = (ax.dd[sz(d)] - o) / 365.25, t2 = t * t;
          ps.add(d, {1.0, t, t2, t2 * t, t2 * t2, y, t * y, t2 * y, up ? 0.0 : price[sz(d)]});
        }
        for (int d = g0; d < n_d; ++d) {
          const int l = lo3[sz(d)];
          if (!std::isfinite(band[sz(d)]) || !ready(nx[sz(l)], d))
            continue;
          const auto S = ps.win(l, d + 1);
          const double n = S[0];
          if (n < kCurvMin)
            continue;
          const double c = S[1] / n, c2 = c * c; // 中心
          const double m2 = S[2] - 2.0 * c * S[1] + c2 * n;
          const double m3 = S[3] - 3.0 * c * S[2] + 3.0 * c2 * S[1] - c2 * c * n;
          const double m4 = S[4] - 4.0 * c * S[3] + 6.0 * c2 * S[2] - 4.0 * c2 * c * S[1] + c2 * c2 * n;
          // [n 0 m2; 0 m2 m3; m2 m3 m4] (a, b, c₂) = z (t 按中心平移后的 Σ y / Σ t y / Σ t² y), 取 c₂
          double G[9] = {n, 0.0, 0.0, 0.0, m2, 0.0, m2, m3, m4};
          double z[3] = {S[5], S[6] - c * S[5], S[7] - 2.0 * c * S[6] + c2 * S[5]};
          if (!math::lsq::chol(G, 3))
            continue;
          math::lsq::chol_solve(G, 3, z);
          const double q = z[2];
          put(kHvCount + k, a, d, up ? 2.0 * q : 2.0 * q / (S[8] / n));
        }
      }
    }
  });
}

} // namespace features::fund::detail
