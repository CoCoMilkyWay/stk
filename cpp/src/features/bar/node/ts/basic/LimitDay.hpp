#pragma once

// =============================================================================
// LimitDay - 日涨跌停标记 + 连板 (compute=onClose; Bar 档日 K 不复权 × Fund 当日适用涨跌停价, 日频节点, 连板数跨天进 snap)
// =============================================================================
//   O / H / L / C = 日 K 原价 (day_data), P^up / P^dn = 当日适用涨 / 跌停价 (Fund 的 onSettle 晚于 onClose, 收盘时仍是当日值), 容差 ε = kPriceEps:
//     lmt_open_up   = 1[O ≥ P^up − ε]     开盘即涨停          lmt_open_dn   = 1[O ≤ P^dn + ε]
//     lmt_close_up  = 1[C ≥ P^up − ε]     收盘封涨停          lmt_close_dn  = 1[C ≤ P^dn + ε]
//     lmt_touch_up  = 1[H ≥ P^up − ε]     盘中触及涨停        lmt_touch_dn  = 1[L ≤ P^dn + ε]
//     lmt_flat_up   = 1[L ≥ P^up − ε]     一字涨停 (全日在板) lmt_flat_dn   = 1[H ≤ P^dn + ε]
//     lmt_streak_up = 连续收盘涨停的交易日数 (含当日; 当日未收板 = 0)     lmt_streak_dn 同式
//   与 5 分钟层 lmt_up / lmt_dn (箱末价在板) 同一判据; 停牌 / 无成交日 (含退市后): 五列 NaN, 连板数不计也不断;
//   无涨跌幅限制 (涨跌停价 NaN): 比较恒 false → 标记 0, 连板 0.
// =============================================================================

#include "features/schema/Input.hpp"

#include <algorithm>
#include <cstddef>

namespace features::node {

class LimitDay {
  static constexpr size_t kSides = 2; // 涨停 / 跌停

public:
  enum Out : size_t { lmt_open_up,
                      lmt_close_up,
                      lmt_touch_up,
                      lmt_flat_up,
                      lmt_streak_up,
                      lmt_open_dn,
                      lmt_close_dn,
                      lmt_touch_dn,
                      lmt_flat_dn,
                      lmt_streak_dn,
                      kCount };
  static constexpr size_t kStride = lmt_open_dn; // 一侧: 四标记 + 连板
  static_assert(kCount == kSides * kStride, "LimitDay: 两侧同形");
  float y[kCount] = {};

  LimitDay(const BinData &day, const Port &lim_up, const Port &lim_dn) : day_(day), lim_up_(lim_up), lim_dn_(lim_dn) {}

  inline void compute() {
    const bool t = day_.traded();
    const float up = lim_up_ - kPriceEps, dn = lim_dn_ + kPriceEps;
    side(0, t, day_.open >= up, day_.close >= up, day_.high >= up, day_.low >= up);
    side(1, t, day_.open <= dn, day_.close <= dn, day_.low <= dn, day_.high <= dn);
  }

  template <class Ar>
  void snap(Ar &ar) { ar(streak_); }

private:
  // 一侧: o / c / touch / flat = 开盘 / 收盘 / 盘中极值 / 全日 在板
  inline void side(size_t k, bool t, bool o, bool c, bool touch, bool flat) {
    float *s = y + k * kStride;
    if (!t) {
      std::fill(s, s + kStride, kNaN);
      return;
    }
    s[0] = o ? 1.0f : 0.0f;
    s[1] = c ? 1.0f : 0.0f;
    s[2] = touch ? 1.0f : 0.0f;
    s[3] = flat ? 1.0f : 0.0f;
    s[4] = streak_[k] = c ? streak_[k] + 1.0f : 0.0f;
  }

  const BinData &day_;
  const Port &lim_up_, &lim_dn_; // Fund 日频口 (当日适用)
  float streak_[kSides] = {};    // 连续收盘在板的交易日数
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 features/schema/Schema.hpp) ----
#define NODE_LimitDay(N) N(LimitDay, (LimitDay), (day_data, Fund.out(Fund.lim_up), Fund.out(Fund.lim_dn)), onClose)

// 一侧五列: s = 列名后缀 (up / dn), EN / CN = 涨跌停, P = 公式里的停板价, CMP = 触板方向 (≥ / ≤),
//   EXT / EXT_CN = 盘中触及所用的日极值价, FLAT / FLAT_CN = 一字判据所用的日极值价 (另一端)
#define LIMITDAY_ROWS(X, CAT1, s, EN, CN, P, CMP, EXT, EXT_CN, FLAT, FLAT_CN)                                                                                                                                                     \
  X(lmt_open_##s, CAT1, AUTO, "Limit " EN " Open", "开盘" CN, "开盘价在" CN "价(容差ε; 停牌/无成交→NaN)", R"(\mathbf{1}[P^{\mathrm{open}}_D )" CMP R"( )" P R"(])", TS(LimitDay, lmt_open_##s, None))                             \
  X(lmt_close_##s, CAT1, AUTO, "Limit " EN " Close", "收盘" CN, "收盘价在" CN "价(容差ε; 停牌/无成交→NaN)", R"(\mathbf{1}[P^{\mathrm{close}}_D )" CMP R"( )" P R"(])", TS(LimitDay, lmt_close_##s, None))                         \
  X(lmt_touch_##s, CAT1, AUTO, "Limit " EN " Touch", "盘中触及" CN, "日" EXT_CN "价触及" CN "价(容差ε; 停牌/无成交→NaN)", R"(\mathbf{1}[P^{\mathrm{)" EXT R"(}}_D )" CMP R"( )" P R"(])", TS(LimitDay, lmt_touch_##s, None))      \
  X(lmt_flat_##s, CAT1, AUTO, "Limit " EN " Flat", "一字" CN, "全日在" CN "价: 日" FLAT_CN "价亦在板(容差ε; 停牌/无成交→NaN)", R"(\mathbf{1}[P^{\mathrm{)" FLAT R"(}}_D )" CMP R"( )" P R"(])", TS(LimitDay, lmt_flat_##s, None)) \
  X(lmt_streak_##s, CAT1, AUTO, "Limit " EN " Streak", "连续" CN "天数", "连续收盘" CN "的交易日数(含当日; 未收板=0; 停牌/无成交→NaN, 不计不断)", R"(\mathrm{streak}(P^{\mathrm{close}}_D )" CMP R"( )" P R"())", TS(LimitDay, lmt_streak_##s, None))

#define FIELDS_L_1day_LimitDay(X, CAT1)                                                                             \
  LIMITDAY_ROWS(X, CAT1, up, "Up", "涨停", R"(P^{up}_{D} - \varepsilon)", R"(\geq)", "high", "最高", "low", "最低") \
  LIMITDAY_ROWS(X, CAT1, dn, "Down", "跌停", R"(P^{dn}_{D} + \varepsilon)", R"(\leq)", "low", "最低", "high", "最高")

} // namespace features::node
