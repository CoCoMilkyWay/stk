#pragma once

#include "lib/factor/stat/model/View.hpp"
#include "lib/math/order/Ord.hpp"
#include <cmath>

namespace factor::stat {

// ---- 共享公式 (HOST_DEV: 两后端同一份) ----

// float → 保序无符号键 (lib/math/order/Ord.hpp)
using math::ord;

// 整数五和 + 计数 (rIC / rAC 的 Pearson 原料)
enum : int { kSn,
             kSx,
             kSy,
             kSxx,
             kSyy,
             kSxy,
             kSums };
HOST_DEV inline void pair_add(unsigned long long *s, unsigned x, unsigned y, bool ok) {
  s[kSn] += ok;
  s[kSx] += ok ? x : 0u;
  s[kSy] += ok ? y : 0u;
  s[kSxx] += ok ? x * x : 0u;
  s[kSyy] += ok ? y * y : 0u;
  s[kSxy] += ok ? x * y : 0u;
}

// 整数五和的 Pearson: 方差 / 协方差全在 64 位整数内精确, 只有最后一步除法/开方是浮点 (两后端逐位一致). ok = n ≥ 2 ∧ vx > 0 ∧ vy > 0
HOST_DEV inline float pearson_int(const unsigned long long *s, bool &ok) {
  const unsigned long long n = s[kSn];
  if (n < 2) {
    ok = false;
    return 0.f;
  }
  const long long vx = static_cast<long long>(n * s[kSxx]) - static_cast<long long>(s[kSx] * s[kSx]);
  const long long vy = static_cast<long long>(n * s[kSyy]) - static_cast<long long>(s[kSy] * s[kSy]);
  const long long cxy = static_cast<long long>(n * s[kSxy]) - static_cast<long long>(s[kSx] * s[kSy]);
  ok = vx > 0 && vy > 0;
  return ok ? static_cast<float>(static_cast<double>(cxy) / std::sqrt(static_cast<double>(vx) * static_cast<double>(vy))) : 0.f;
}

// 持仓分母 = max(只数, cap)
HOST_DEV inline double book_den(double n, double cap) { return n > cap ? n : cap; }
// 一本 n 只 (满仓 cap) 的绝对持仓收益 v 按口径 r 读 (唯一换算式): 超额 = v − n · market / 分母, 绝对 = v
HOST_DEV inline double ret_as(double v, double n, double market, double cap, Ret r) { return r == Ret::Abs ? v : v - n * market / book_den(n, cap); }
// 行 r 的第 k 组 / 端 e 尾部 j / 多空 ½ (G20 − G1) 按口径 ret 读 (不 ok 的行字段全 0, 读出 0)
HOST_DEV inline double group_as(const Row &r, int k, Ret ret) { return ret_as(r.group[k], r.n[k], r.market, r.cap, ret); }
HOST_DEV inline double tail_as(const Row &r, int e, int j, Ret ret) { return ret_as(r.tail[e][j], r.tail_n[e][j], r.market, r.cap * tail_frac(j), ret); }
HOST_DEV inline double ls_row(const Row &r, Ret ret) { return 0.5 * (group_as(r, end_group(kTop), ret) - group_as(r, end_group(kBot), ret)); }

// 一行标签侧的收尾 (两后端同一份): J 上整数五和 s → ric; 组和 gs / gc + 尾部和 ts / tc → group / n / tail / tail_n (绝对); 池基准 market / 满仓 cap 照录.
//   不 ok → r 标签侧字段保持 0
HOST_DEV inline void finish_row(const unsigned long long *s, double market, const double *gs, const int *gc, const double (*ts)[kTails], const int (*tc)[kTails],
                                double cap, Row &r) {
  bool icok = false;
  const float ric = pearson_int(s, icok);
  if (!icok)
    return;
  r.ok = 1;
  r.ric = ric;
  r.market = static_cast<float>(market);
  r.cap = static_cast<float>(cap);
  for (int k = 0; k < kGroups; ++k) {
    r.n[k] = static_cast<uint16_t>(gc[k]);
    r.group[k] = static_cast<float>(gs[k] / book_den(gc[k], cap));
  }
  for (int e = 0; e < kEnds; ++e)
    for (int j = 0; j < kTails; ++j) {
      r.tail_n[e][j] = static_cast<uint16_t>(tc[e][j]);
      r.tail[e][j] = static_cast<float>(ts[e][j] / book_den(tc[e][j], cap * tail_frac(j)));
    }
}

} // namespace factor::stat
