//   【三级 HoldStat (每 hold)】只用 ok 行 (n) / ok_rac 行 (n_rac); n_all = 攒过的全部行:
//     ric / rac / ls  逐行量沿 t 的矩 (MomAcc → Moments): mean / sd (ddof=1) / ir / pos / skew / kurt; t = ir · √(n / Hold::lap) (重叠折算)
//     每期真实收益 (派生): 不 ok 的行记 0 补满 n_all 行 —— ls_period = Σls / n_all; ann / sharpe = 日净值 LS (Realize) 的复利年化 / Sharpe
//     beta = ls 对 market 的 OLS 斜率; group[k] = Σ group / n_all; mono = Spearman(组号, group[k]); n_trig / end_n 诊断.
//     n < 3 → 标签侧全 0; n_rac < 3 → rac 全 0.
#pragma once

#include "lib/factor/stat/model/Mode.hpp"
#include "lib/rule/Annual.hpp"

namespace factor::stat {

// 一个逐行量 (rIC / rAC / LS 同一份) 的幂和 → Moments; n < 3 → 全 0
struct Moments {
  float mean = 0.f, sd = 0.f, ir = 0.f, t = 0.f, pos = 0.f, skew = 0.f, kurt = 0.f;
};

// ---- 三级输出: 每持有期一份 ----
// 口径戳: 字段不变但口径变时 +1, 落盘 stat 与之不符读取即作废 (下次 Run 重算)
inline constexpr int kStatSemver = 3;
struct HoldStat {
  int seg = 0; // 因子所在层的每段行数 (finish 填; 不落文件, 载入时由因子目录的层给): 年化 / 换手折算用
  rule::HoldId hold = rule::kHoldM1;
  int row = -1; // 调仓时刻 (Hold::row; −1 = 每行一批)
  int n = 0, n_rac = 0;
  int n_all = 0, n_trig = 0; // 攒过的全部行 (真实收益的分母) / 触发行 (ok 且两端至少一端非空)
  Moments ric, rac, ls;      // 逐行量 (ric / ls: ok 行; rac: ok_rac 行)
  float beta = 0.f, mono = 0.f;
  float end_n = 0.f;                                                // 平均每触发行一端成员数 (util_of 的分子)
  float cap = 0.f;                                                  // ok 行的平均满仓只数 (契约【持仓口径】; util_of 的分母)
  float ann = 0.f, sharpe = 0.f;                                    // 日净值 LS 的复利年化 / Sharpe (Daily)
  float group[kGroups] = {};                                        // 组每行持仓收益的均值 (Σ / n_all)
  rule::Hold hd() const { return hold_on(hold, geo_of(seg), row); } // 持有期落在因子层上的几何
  static HoldStat sample(const rule::Hold &hd, int n, int rows) {
    return {.seg = hd.g.S, .hold = hd.id, .row = hd.row, .n = n, .n_all = rows};
  }
};

// ---- 派生量 ----
// 每年满仓轮数 = kDaysPerYear · S / h̄: 金额口径的年化 (均值超额 / 均摊成本 / 换手 = 满仓一年) 走这一个
inline double span_per_year(rule::HoldId h, int seg) { return static_cast<double>(rule::kDaysPerYear) * seg / hold_on(h, geo_of(seg)).span(); }
inline double span_per_year(const HoldStat &s) { return static_cast<double>(rule::kDaysPerYear) * s.seg / s.hd().span(); }
// LS 每期真实收益
inline double ls_period(const HoldStat &s) { return s.n_all > 0 ? static_cast<double>(s.ls.mean) * s.n / s.n_all : 0.0; }
// 端 e 的每期真实收益 (与 ls_period 同分母)
inline double end_period(const HoldStat &s, int e) { return s.group[end_group(e)]; }
// 触发率 = 触发行 / ok 行 (诊断)
inline double trigger_of(const HoldStat &s) { return s.n > 0 ? static_cast<double>(s.n_trig) / s.n : 0.0; }
// 两端利用率 = 平均每触发行一端成员数 / 平均满仓, 不封顶 (诊断)
inline double util_of(const HoldStat &s) { return s.cap > 0.f ? static_cast<double>(s.end_n) / s.cap : 0.0; }

} // namespace factor::stat
