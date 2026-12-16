#pragma once

// =============================================================================
// LongWin - 长窗位置 / 回撤 / 乖离 (compute=onClose; Bar 档日 K 后复权, 日频节点, 回看窗自持, 跨天进 snap)
// =============================================================================
//   P_D = 后复权收盘 (AdjDay.close; 停牌日携带), 近 N 个交易日 (含当日) 有成交日的后复权最高 H / 最低 L / 收盘均值 M, N ∈ {5, 20, 60, 120, 250}:
//     pos_{N}d      = (P_D − L) / (H − L)   (H − L ≤ ε → NaN)
//     rebound_{N}d  = P_D / L − 1           (离 N 日低点涨幅, ≥ 0)
//     pullback_{N}d = P_D / H − 1           (离 N 日高点跌幅 = 回撤, ≤ 0)
//     hi_age_{N}d   = 当日距 N 日最高点所在日的交易日数 (0 = 当日; 同值取最早)
//     lo_age_{N}d   = 当日距 N 日最低点所在日的交易日数
//     bias_{N}d     = P_D / M − 1           (乖离率: 收盘相对 N 日均线)
//   与 Intraday 的 pos_intra / rebound_intra / pullback_intra 同式, 区间由当日换成近 N 日.
//   窗口集 kDayWins (Node/Common/Basic/DayWin.hpp; LiqDay / Turnover / DayRet 同一套); 停牌 / 无成交日占窗不计; 窗内有成交日 < N / 2 → 该窗六列 NaN.
//   本 TU (worker/compute/FeedBar.cpp) precise-math: 有限性用 isfinite 判.
// =============================================================================

#include "define/CBuffer.hpp"
#include "features/DataDefine.hpp"
#include "features/Node/Common/Basic/DayWin.hpp"

#include <cmath>
#include <cstddef>
#include <limits>

class LongWin {
  static constexpr size_t kWin = kDayWinCount;
  static constexpr size_t kMaxDays = kDayWins[kWin - 1];
  static constexpr float kInf = std::numeric_limits<float>::infinity();

public:
  enum Out : size_t { pos_5d,
                      pos_20d,
                      pos_60d,
                      pos_120d,
                      pos_250d,
                      rebound_5d,
                      rebound_20d,
                      rebound_60d,
                      rebound_120d,
                      rebound_250d,
                      pullback_5d,
                      pullback_20d,
                      pullback_60d,
                      pullback_120d,
                      pullback_250d,
                      hi_age_5d,
                      hi_age_20d,
                      hi_age_60d,
                      hi_age_120d,
                      hi_age_250d,
                      lo_age_5d,
                      lo_age_20d,
                      lo_age_60d,
                      lo_age_120d,
                      lo_age_250d,
                      bias_5d,
                      bias_20d,
                      bias_60d,
                      bias_120d,
                      bias_250d,
                      kCount };
  static_assert(kCount == 6 * kWin, "LongWin: 六量 × 窗口集");
  float y[kCount] = {};

  LongWin(const BinData &day, const Port &high, const Port &low, const Port &close) : day_(day), high_(high), low_(low), close_(close) {}

  inline void compute() {
    const bool t = day_.traded();
    const float p = close_;
    hi_.push_back(t ? high_ : kNaN);
    lo_.push_back(t ? low_ : kNaN);
    cl_.push_back(t ? p : kNaN);
    // 由新到旧扫, 各窗在跨过窗长时结算 (同值取最早: 新到旧用 ≥ / ≤ 覆盖)
    size_t n = 0, w = 0, ah = 0, al = 0;
    float h = -kInf, l = kInf;
    double s = 0.0;
    for (size_t j = 0; j < hi_.size() && w < kWin; ++j) {
      const size_t i = hi_.size() - 1 - j;
      const float x = hi_[i], z = lo_[i];
      if (std::isfinite(x)) {
        ++n;
        s += cl_[i];
        if (x >= h)
          h = x, ah = j;
        if (z <= l)
          l = z, al = j;
      }
      for (; w < kWin && j + 1 == kDayWins[w]; ++w)
        put(w, n, p, h, l, ah, al, s);
    }
    for (; w < kWin; ++w)
      put(w, n, p, h, l, ah, al, s);
  }

  template <class Ar>
  void snap(Ar &ar) {
    ar(hi_);
    ar(lo_);
    ar(cl_);
  }

private:
  // 窗 w 结算: n = 窗内有成交日数, s = 窗内有成交日后复权收盘之和
  inline void put(size_t w, size_t n, float p, float h, float l, size_t ah, size_t al, double s) {
    const bool ok = 2 * n >= kDayWins[w];
    y[pos_5d + w] = ok && h - l > kPxEps ? (p - l) / (h - l) : kNaN;
    y[rebound_5d + w] = ok ? p / l - 1.0f : kNaN;
    y[pullback_5d + w] = ok ? p / h - 1.0f : kNaN;
    y[hi_age_5d + w] = ok ? static_cast<float>(ah) : kNaN;
    y[lo_age_5d + w] = ok ? static_cast<float>(al) : kNaN;
    y[bias_5d + w] = ok ? static_cast<float>(p / (s / static_cast<double>(n)) - 1.0) : kNaN;
  }

  const BinData &day_;
  const Port &high_, &low_, &close_;      // AdjDay 后复权 高 / 低 / 收 (同域 onClose, 拓扑序在前, 即本日值)
  CBuffer<float, kMaxDays> hi_, lo_, cl_; // 近 250 日后复权高 / 低 / 收 (无成交 = NaN)
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 FeaturesDefine.hpp) ----
#define NODE_LongWin(N) N(LongWin, (LongWin), (day_data, AdjDay.out(AdjDay.high), AdjDay.out(AdjDay.low), AdjDay.out(AdjDay.close)), onClose)

#define LONGWIN_ROWS(X, CAT1, D)                                                                                                                                                                                                                                 \
  X(pos_##D##d, CAT1, AUTO, "Position " #D "d", #D "日分位", "后复权收盘在近" #D "日后复权高低区间的位置(区间≤ε或有成交日<" #D "/2→NaN)", R"(\frac{P_D - \min_{()" #D R"(d)} L}{\max_{()" #D R"(d)} H - \min_{()" #D R"(d)} L})", TS(LongWin, pos_##D##d, None)) \
  X(rebound_##D##d, CAT1, AUTO, "Rebound " #D "d", #D "日反弹", "后复权收盘相对近" #D "日后复权最低价涨幅(有成交日<" #D "/2→NaN)", R"(\frac{P_D}{\min_{()" #D R"(d)} L} - 1)", TS(LongWin, rebound_##D##d, None))                                                \
  X(pullback_##D##d, CAT1, AUTO, "Pullback " #D "d", #D "日回落", "后复权收盘相对近" #D "日后复权最高价跌幅(回撤; 有成交日<" #D "/2→NaN)", R"(\frac{P_D}{\max_{()" #D R"(d)} H} - 1)", TS(LongWin, pullback_##D##d, None))                                       \
  X(hi_age_##D##d, CAT1, AUTO, "High Age " #D "d", #D "日高点距今", "距近" #D "日最高价所在日的交易日数(0=当日; 有成交日<" #D "/2→NaN)", R"(D - \arg\max_{()" #D R"(d)} H)", TS(LongWin, hi_age_##D##d, None))                                                   \
  X(lo_age_##D##d, CAT1, AUTO, "Low Age " #D "d", #D "日低点距今", "距近" #D "日最低价所在日的交易日数(0=当日; 有成交日<" #D "/2→NaN)", R"(D - \arg\min_{()" #D R"(d)} L)", TS(LongWin, lo_age_##D##d, None))                                                    \
  X(bias_##D##d, CAT1, AUTO, "Bias " #D "d", #D "日乖离率", "后复权收盘相对近" #D "日有成交日后复权收盘均值的偏离(有成交日<" #D "/2→NaN)", R"(\frac{P_D}{\overline{P}_{()" #D R"(d)}} - 1)", TS(LongWin, bias_##D##d, None))

#define FIELDS_L_1day_LongWin(X, CAT1) \
  LONGWIN_ROWS(X, CAT1, 5)             \
  LONGWIN_ROWS(X, CAT1, 20)            \
  LONGWIN_ROWS(X, CAT1, 60)            \
  LONGWIN_ROWS(X, CAT1, 120)           \
  LONGWIN_ROWS(X, CAT1, 250)
