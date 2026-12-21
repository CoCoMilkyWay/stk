#pragma once

// =============================================================================
// Oscillator - 经典技术指标 (compute=onClose; Bar 档日 K 后复权 + 日成交额, 日频节点, 状态跨天进 snap)
// =============================================================================
//   只在有成交日推进 (停牌 / 无成交日不入序列, 输出与上一交易日同); 序列 = 有成交日的后复权 O / H / L / C 与成交额 A (元),
//   t 为序列下标, C_{t−1} = 上一有成交日收盘. 递推口径同通达信: EMA(x, N) = EMA' + 2 / (N + 1) · (x − EMA'), SMA(x, N, M) = SMA' + M / N · (x − SMA'),
//   皆以序列首值起算; 量纲随价的指标除以当日收盘 (跨股可比), 摆动类保留 0~100 习惯刻度:
//     macd_dif   = (EMA(C, 12) − EMA(C, 26)) / C                       macd_dea = EMA(DIF, 9) / C        macd_hist = 2 (DIF − DEA) / C
//     kdj_k / d  = SMA(RSV, 3, 1) / SMA(K, 3, 1), 起点 50; RSV = (C − L₉) / (H₉ − L₉) × 100 (区间 ≤ ε → 50)       kdj_j = 3K − 2D
//     rsi_14d     = SMA(max(ΔC, 0), 14, 1) / SMA(|ΔC|, 14, 1) × 100      (分母 0 → NaN)
//     cci_14d     = (TP − MA₁₄(TP)) / (0.015 · MD₁₄),  TP = (H + L + C) / 3, MD = TP 对其均值的平均绝对偏差 (MD = 0 → NaN)
//     atr_14d     = SMA(TR, 14, 1) / C,  TR = max(H − L, |H − C_{t−1}|, |L − C_{t−1}|) (首日 H − L)
//     boll_pos   = (C − (MA₂₀ − 2σ₂₀)) / 4σ₂₀ (%b),  boll_width = 4σ₂₀ / MA₂₀;  σ = 近 20 日收盘样本标准差 (σ = 0 → %b NaN)
//     trix_12d    = (T_t / T_{t−1} − 1) × 100,  T = EMA(EMA(EMA(C, 12), 12), 12)
//     bbic       = (MA₃ + MA₆ + MA₁₂ + MA₂₄) / 4 / C
//     psy_12d     = 近 12 日 C > C_{t−1} 的天数 / 12 × 100
//     ar_26d      = Σ₂₆ (H − O) / Σ₂₆ (O − L) × 100;   br_26d = Σ₂₆ max(0, H − C_{t−1}) / Σ₂₆ max(0, C_{t−1} − L) × 100
//     cr_20d      = Σ₂₀ max(0, H − M_{t−1}) / Σ₂₀ max(0, M_{t−1} − L) × 100,  M = (H + L) / 2
//     vr_26d      = (2 A↑ + A=) / (2 A↓ + A=) × 100,  A↑ / A↓ / A= = 近 26 日 C 对 C_{t−1} 涨 / 跌 / 平日的成交额之和 (额代量: 拆分不失真)
//     mfi_14d     = 100 · A⁺ / (A⁺ + A⁻),  A⁺ / A⁻ = 近 14 日 TP 对上一日涨 / 跌日的成交额之和 (额 = 资金流; 和为 0 → NaN)
//     bull_power = (H − EMA(C, 13)) / C;   bear_power = (L − EMA(C, 13)) / C
//   各指标所需序列长度 (含 C_{t−1} 的多一日) 不足 → NaN; 分母 0 → NaN.
//   本 TU (features/compute/FeedBar.cpp) precise-math: 有限性用 isfinite 判.
// =============================================================================

#include "base/container/Ring.hpp"
#include "features/schema/Input.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>

namespace features::node {

class Oscillator {
  static constexpr size_t kRing = 27; // 最长回看: 26 日窗 + 上一日收盘 (BR / VR)

public:
  enum Out : size_t { macd_dif,
                      macd_dea,
                      macd_hist,
                      kdj_k,
                      kdj_d,
                      kdj_j,
                      rsi_14d,
                      cci_14d,
                      atr_14d,
                      boll_pos,
                      boll_width,
                      trix_12d,
                      bbic,
                      psy_12d,
                      ar_26d,
                      br_26d,
                      cr_20d,
                      vr_26d,
                      mfi_14d,
                      bull_power,
                      bear_power,
                      kCount };
  float y[kCount] = {};

  Oscillator(const BinData &day, const Port &open, const Port &high, const Port &low, const Port &close)
      : day_(day), open_(open), high_(high), low_(low), close_(close) {
    std::fill(std::begin(y), std::end(y), kNaN);
  }

  inline void compute() {
    if (!day_.traded())
      return;
    const double o = open_, h = high_, l = low_, c = close_;
    const double a = day_.bid_amount + day_.ask_amount;
    const bool first = n_ == 0;
    const double pc = first ? c : c_[c_.size() - 1];
    o_.push_back(static_cast<float>(o));
    h_.push_back(static_cast<float>(h));
    l_.push_back(static_cast<float>(l));
    c_.push_back(static_cast<float>(c));
    a_.push_back(static_cast<float>(a));
    ++n_;

    // ---- 递推量 ----
    ema12_ = ema(ema12_, c, 12);
    ema26_ = ema(ema26_, c, 26);
    const double dif = ema12_ - ema26_;
    dea_ = ema(dea_, dif, 9);
    ema13_ = ema(ema13_, c, 13);
    const double t3p = t3_;
    t1_ = ema(t1_, c, 12);
    t2_ = ema(t2_, t1_, 12);
    t3_ = ema(t3_, t2_, 12);
    const double tr = first ? h - l : std::max({h - l, std::fabs(h - pc), std::fabs(l - pc)});
    atr_ = sma(atr_, tr, 14);
    if (!first) {
      const double dc = c - pc;
      if (n_ == 2)
        up_ = std::max(dc, 0.0), ab_ = std::fabs(dc);
      else
        up_ += (std::max(dc, 0.0) - up_) / 14.0, ab_ += (std::fabs(dc) - ab_) / 14.0;
    }
    const double h9 = hi(h_, 9), l9 = lo(l_, 9);
    const double rsv = h9 - l9 > kPriceEps ? (c - l9) / (h9 - l9) * 100.0 : 50.0;
    k_ += (rsv - k_) / 3.0;
    d_ += (k_ - d_) / 3.0;

    // ---- 出值 ----
    const auto put = [&](Out out, size_t need, double v) { y[out] = n_ >= need && std::isfinite(v) ? static_cast<float>(v) : kNaN; };
    put(macd_dif, 26, dif / c);
    put(macd_dea, 34, dea_ / c);
    put(macd_hist, 34, 2.0 * (dif - dea_) / c);
    put(kdj_k, 9, k_);
    put(kdj_d, 9, d_);
    put(kdj_j, 9, 3.0 * k_ - 2.0 * d_);
    put(rsi_14d, 15, ab_ > 0.0 ? up_ / ab_ * 100.0 : kNaN);
    put(cci_14d, 14, cci(14));
    put(atr_14d, 15, atr_ / c);
    {
      const double m = mean(c_, 20), sd = sdev(c_, 20, m);
      put(boll_pos, 20, sd > 0.0 ? (c - (m - 2.0 * sd)) / (4.0 * sd) : kNaN);
      put(boll_width, 20, 4.0 * sd / m);
    }
    put(trix_12d, 37, (t3_ / t3p - 1.0) * 100.0);
    put(bbic, 24, (mean(c_, 3) + mean(c_, 6) + mean(c_, 12) + mean(c_, 24)) / 4.0 / c);
    {
      int u = 0;
      for (size_t k = 0; k < 12 && k + 1 < c_.size(); ++k)
        u += at(c_, k) > at(c_, k + 1);
      put(psy_12d, 13, u / 12.0 * 100.0);
    }
    {
      double ho = 0.0, ol = 0.0, hp = 0.0, pl = 0.0, hm = 0.0, ml = 0.0, au = 0.0, ad = 0.0, ae = 0.0, mp = 0.0, mn = 0.0;
      for (size_t k = 0; k < 26 && k < o_.size(); ++k) {
        ho += at(h_, k) - at(o_, k);
        ol += at(o_, k) - at(l_, k);
      }
      for (size_t k = 0; k < 26 && k + 1 < c_.size(); ++k) {
        const double p = at(c_, k + 1), ck = at(c_, k), ak = at(a_, k);
        hp += std::max(0.0, at(h_, k) - p);
        pl += std::max(0.0, p - at(l_, k));
        if (ck > p)
          au += ak;
        else if (ck < p)
          ad += ak;
        else
          ae += ak;
      }
      for (size_t k = 0; k < 20 && k + 1 < c_.size(); ++k) {
        const double m = (at(h_, k + 1) + at(l_, k + 1)) / 2.0;
        hm += std::max(0.0, at(h_, k) - m);
        ml += std::max(0.0, m - at(l_, k));
      }
      for (size_t k = 0; k < 14 && k + 1 < c_.size(); ++k) {
        const double tp = (at(h_, k) + at(l_, k) + at(c_, k)) / 3.0, tq = (at(h_, k + 1) + at(l_, k + 1) + at(c_, k + 1)) / 3.0;
        if (tp > tq)
          mp += at(a_, k);
        else if (tp < tq)
          mn += at(a_, k);
      }
      put(ar_26d, 26, ol > 0.0 ? ho / ol * 100.0 : kNaN);
      put(br_26d, 27, pl > 0.0 ? hp / pl * 100.0 : kNaN);
      put(cr_20d, 21, ml > 0.0 ? hm / ml * 100.0 : kNaN);
      put(vr_26d, 27, 2.0 * ad + ae > 0.0 ? (2.0 * au + ae) / (2.0 * ad + ae) * 100.0 : kNaN);
      put(mfi_14d, 15, mp + mn > 0.0 ? 100.0 * mp / (mp + mn) : kNaN);
    }
    put(bull_power, 13, (h - ema13_) / c);
    put(bear_power, 13, (l - ema13_) / c);
  }

  template <class Ar>
  void snap(Ar &ar) {
    ar(o_);
    ar(h_);
    ar(l_);
    ar(c_);
    ar(a_);
    ar(n_);
    ar(ema12_);
    ar(ema26_);
    ar(dea_);
    ar(ema13_);
    ar(t1_);
    ar(t2_);
    ar(t3_);
    ar(atr_);
    ar(up_);
    ar(ab_);
    ar(k_);
    ar(d_);
  }

private:
  using Ring = base::Ring<float, kRing>;
  // 序列首值起算的递推 (n_ = 含本日的序列长)
  double ema(double prev, double x, int span) const { return n_ == 1 ? x : prev + 2.0 / (span + 1) * (x - prev); }
  double sma(double prev, double x, int span) const { return n_ == 1 ? x : prev + (x - prev) / span; }
  // 环 r 的倒数第 k 个 (k = 0 = 本日)
  static double at(const Ring &r, size_t k) { return r[r.size() - 1 - k]; }
  static double mean(const Ring &r, size_t n) {
    if (r.size() < n)
      return kNaN;
    double s = 0.0;
    for (size_t k = 0; k < n; ++k)
      s += at(r, k);
    return s / static_cast<double>(n);
  }
  static double sdev(const Ring &r, size_t n, double m) {
    if (r.size() < n)
      return kNaN;
    double s = 0.0;
    for (size_t k = 0; k < n; ++k)
      s += (at(r, k) - m) * (at(r, k) - m);
    return std::sqrt(s / static_cast<double>(n - 1));
  }
  static double hi(const Ring &r, size_t n) {
    double v = at(r, 0);
    for (size_t k = 1; k < n && k < r.size(); ++k)
      v = std::max(v, at(r, k));
    return v;
  }
  static double lo(const Ring &r, size_t n) {
    double v = at(r, 0);
    for (size_t k = 1; k < n && k < r.size(); ++k)
      v = std::min(v, at(r, k));
    return v;
  }
  double cci(size_t n) const {
    if (c_.size() < n)
      return kNaN;
    double tp[kRing], m = 0.0;
    for (size_t k = 0; k < n; ++k)
      m += tp[k] = (at(h_, k) + at(l_, k) + at(c_, k)) / 3.0;
    m /= static_cast<double>(n);
    double md = 0.0;
    for (size_t k = 0; k < n; ++k)
      md += std::fabs(tp[k] - m);
    md /= static_cast<double>(n);
    return md > 0.0 ? (tp[0] - m) / (0.015 * md) : kNaN;
  }

  const BinData &day_;
  const Port &open_, &high_, &low_, &close_; // AdjDay 后复权 开 / 高 / 低 / 收 (同域 onClose, 拓扑序在前, 即本日值)
  Ring o_, h_, l_, c_, a_;                   // 近 27 个有成交日的 O / H / L / C / 成交额
  uint64_t n_ = 0;                           // 序列长 (有成交日数)
  double ema12_ = 0.0, ema26_ = 0.0, dea_ = 0.0, ema13_ = 0.0;
  double t1_ = 0.0, t2_ = 0.0, t3_ = 0.0; // TRIX 三重 EMA
  double atr_ = 0.0;                      // SMA(TR, 14, 1)
  double up_ = 0.0, ab_ = 0.0;            // RSI: SMA(max(ΔC, 0)) / SMA(|ΔC|)
  double k_ = 50.0, d_ = 50.0;            // KDJ
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 features/schema/Schema.hpp) ----
#define NODE_Oscillator(N) N(Oscillator, (Oscillator), (day_data, AdjDay.out(AdjDay.open), AdjDay.out(AdjDay.high), AdjDay.out(AdjDay.low), AdjDay.out(AdjDay.close)), onClose)

#define FIELDS_L_1day_Oscillator(X, CAT1)                                                                                                                                                                                                       \
  X(macd_dif, CAT1, AUTO, "MACD DIF", "MACD快线", "(EMA(C,12)-EMA(C,26))/C(后复权; 有成交日<26→NaN)", R"(\frac{\mathrm{EMA}_{12}(C) - \mathrm{EMA}_{26}(C)}{C})", TS(Oscillator, macd_dif, None))                                               \
  X(macd_dea, CAT1, AUTO, "MACD DEA", "MACD慢线", "EMA(DIF,9)/C(有成交日<34→NaN)", R"(\frac{\mathrm{EMA}_{9}(\mathrm{DIF})}{C})", TS(Oscillator, macd_dea, None))                                                                               \
  X(macd_hist, CAT1, AUTO, "MACD Histogram", "MACD柱", "2(DIF-DEA)/C(有成交日<34→NaN)", R"(\frac{2(\mathrm{DIF} - \mathrm{DEA})}{C})", TS(Oscillator, macd_hist, None))                                                                         \
  X(kdj_k, CAT1, AUTO, "KDJ K", "KDJ K值", "SMA(RSV,3,1), RSV=9日(C-L9)/(H9-L9)×100, 起点50(有成交日<9→NaN)", R"(K = \mathrm{SMA}(\mathrm{RSV}_9, 3, 1))", TS(Oscillator, kdj_k, None))                                                         \
  X(kdj_d, CAT1, AUTO, "KDJ D", "KDJ D值", "SMA(K,3,1), 起点50(有成交日<9→NaN)", R"(D = \mathrm{SMA}(K, 3, 1))", TS(Oscillator, kdj_d, None))                                                                                                   \
  X(kdj_j, CAT1, AUTO, "KDJ J", "KDJ J值", "3K-2D(有成交日<9→NaN)", R"(3K - 2D)", TS(Oscillator, kdj_j, None))                                                                                                                                  \
  X(rsi_14d, CAT1, AUTO, "RSI 14d", "14日RSI", "SMA(max(ΔC,0),14,1)/SMA(|ΔC|,14,1)×100(有成交日<15或分母0→NaN)", R"(\frac{\mathrm{SMA}(\max(\Delta C, 0), 14, 1)}{\mathrm{SMA}(|\Delta C|, 14, 1)} \times 100)", TS(Oscillator, rsi_14d, None)) \
  X(cci_14d, CAT1, AUTO, "CCI 14d", "14日CCI", "(TP-MA14(TP))/(0.015·MD14), TP=(H+L+C)/3(有成交日<14或MD=0→NaN)", R"(\frac{TP - \mathrm{MA}_{14}(TP)}{0.015 \cdot \mathrm{MD}_{14}})", TS(Oscillator, cci_14d, None))                           \
  X(atr_14d, CAT1, AUTO, "ATR 14d", "14日ATR", "SMA(TR,14,1)/C, TR=max(H-L,|H-C'|,|L-C'|)(有成交日<15→NaN)", R"(\frac{\mathrm{SMA}(TR, 14, 1)}{C})", TS(Oscillator, atr_14d, None))                                                             \
  X(boll_pos, CAT1, AUTO, "Bollinger %B", "布林线位置", "(C-(MA20-2σ20))/(4σ20)(有成交日<20或σ=0→NaN)", R"(\frac{C - (\mathrm{MA}_{20} - 2\sigma_{20})}{4\sigma_{20}})", TS(Oscillator, boll_pos, None))                                        \
  X(boll_width, CAT1, AUTO, "Bollinger Width", "布林线宽度", "4σ20/MA20(有成交日<20→NaN)", R"(\frac{4\sigma_{20}}{\mathrm{MA}_{20}})", TS(Oscillator, boll_width, None))                                                                        \
  X(trix_12d, CAT1, AUTO, "TRIX 12d", "12日TRIX", "三重EMA(C,12)的日变化率×100(有成交日<37→NaN)", R"((\frac{T_t}{T_{t-1}} - 1) \times 100)", TS(Oscillator, trix_12d, None))                                                                    \
  X(bbic, CAT1, AUTO, "BBIC", "多空指标比", "(MA3+MA6+MA12+MA24)/4/C(有成交日<24→NaN)", R"(\frac{\mathrm{BBI}}{C})", TS(Oscillator, bbic, None))                                                                                                \
  X(psy_12d, CAT1, AUTO, "PSY 12d", "12日心理线", "近12日上涨天数/12×100(有成交日<13→NaN)", R"(\frac{\#\{C_t > C_{t-1}\}_{12}}{12} \times 100)", TS(Oscillator, psy_12d, None))                                                                 \
  X(ar_26d, CAT1, AUTO, "AR 26d", "26日人气指标", "Σ26(H-O)/Σ26(O-L)×100(有成交日<26或分母0→NaN)", R"(\frac{\sum_{26}(H - O)}{\sum_{26}(O - L)} \times 100)", TS(Oscillator, ar_26d, None))                                                     \
  X(br_26d, CAT1, AUTO, "BR 26d", "26日意愿指标", "Σ26 max(0,H-C')/Σ26 max(0,C'-L)×100(有成交日<27或分母0→NaN)", R"(\frac{\sum_{26}(H - C_{t-1})^+}{\sum_{26}(C_{t-1} - L)^+} \times 100)", TS(Oscillator, br_26d, None))                       \
  X(cr_20d, CAT1, AUTO, "CR 20d", "20日CR", "Σ20 max(0,H-M')/Σ20 max(0,M'-L)×100, M=(H+L)/2(有成交日<21或分母0→NaN)", R"(\frac{\sum_{20}(H - M_{t-1})^+}{\sum_{20}(M_{t-1} - L)^+} \times 100)", TS(Oscillator, cr_20d, None))                  \
  X(vr_26d, CAT1, AUTO, "VR 26d", "26日成交额比率", "(2A↑+A=)/(2A↓+A=)×100, 近26日涨/跌/平日成交额(有成交日<27或分母0→NaN)", R"(\frac{2A^{\uparrow} + A^{=}}{2A^{\downarrow} + A^{=}} \times 100)", TS(Oscillator, vr_26d, None))               \
  X(mfi_14d, CAT1, AUTO, "MFI 14d", "14日资金流量", "100·A+/(A++A-), 近14日TP涨/跌日成交额(有成交日<15或和0→NaN)", R"(100 \cdot \frac{A^{+}}{A^{+} + A^{-}})", TS(Oscillator, mfi_14d, None))                                                   \
  X(bull_power, CAT1, AUTO, "Bull Power", "多头力道", "(H-EMA(C,13))/C(有成交日<13→NaN)", R"(\frac{H - \mathrm{EMA}_{13}(C)}{C})", TS(Oscillator, bull_power, None))                                                                            \
  X(bear_power, CAT1, AUTO, "Bear Power", "空头力道", "(L-EMA(C,13))/C(有成交日<13→NaN)", R"(\frac{L - \mathrm{EMA}_{13}(C)}{C})", TS(Oscillator, bear_power, None))

} // namespace features::node
