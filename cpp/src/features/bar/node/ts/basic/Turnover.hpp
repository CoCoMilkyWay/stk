#pragma once

// =============================================================================
// Turnover - 换手率 (compute=onClose; Bar 档日 K 成交量 ÷ Fund 股本口, 日频节点, 回看窗自持, 跨天进 snap)
// =============================================================================
//   V_D = 日成交量 (股), 两口径股本 S = A 股流通 / 自由流通 (亿股, Fund 当日适用口):
//     turn_day / turn_free_day     = V_D / S_D
//     turn_{N}d / turn_free_{N}d   = 窗口集 kDayWins (DayWin.hpp) 各窗近 N 个交易日 (含当日) 有成交日的日换手均值 (同 LiqDay; Fund turn = 20 日 / 250 日换手比)
//   自由流通 = A 股流通扣大股东 / 战略等锁定持股: 小盘控股集中的票两口径差得多, 自由口径更贴可交易筹码.
//   无成交日日值 = 0, 占窗不计 (同 LiqDay); 窗内有成交日 < N / 2 → NaN; 股本 PIT 缺失 → NaN.
//   本 TU (features/compute/FeedBar.cpp) precise-math: 有限性用 isfinite 判.
// =============================================================================

#include "features/node/stat/DayWin.hpp"
#include "features/schema/Input.hpp"

#include <cstddef>

namespace features::node {

class Turnover {
  static constexpr size_t kBases = 2; // 股本口径: A 股流通 / 自由流通

public:
  enum Out : size_t { turn_day,
                      turn_5d,
                      turn_20d,
                      turn_60d,
                      turn_120d,
                      turn_250d,
                      turn_free_day,
                      turn_free_5d,
                      turn_free_20d,
                      turn_free_60d,
                      turn_free_120d,
                      turn_free_250d,
                      kCount };
  static constexpr size_t kStride = 1 + kDayWinCount; // 一个口径: 日值 + 各窗
  static_assert(kCount == kBases * kStride && turn_free_day == kStride, "Turnover: 两口径 × (日值 + 窗口集)");
  float y[kCount] = {};

  Turnover(const BinData &day, const Port &float_shares, const Port &free_shares) : day_(day), shares_{&float_shares, &free_shares} {}

  inline void compute() {
    const bool t = day_.traded();
    const double v = static_cast<double>(day_.bid_volume + day_.ask_volume);
    float x[kBases];
    for (size_t k = 0; k < kBases; ++k) {
      const float d = static_cast<float>(v / (static_cast<double>(*shares_[k]) * 1e8));
      y[k * kStride] = d;
      x[k] = t ? d : kNaN;
    }
    win_.push(x);
    for (size_t k = 0; k < kBases; ++k)
      for (size_t w = 0; w < kDayWinCount; ++w)
        y[k * kStride + 1 + w] = win_.mean(k, w);
  }

  template <class Ar>
  void snap(Ar &ar) { win_.snap(ar); }

private:
  const BinData &day_;
  const Port *shares_[kBases]; // Fund 日频口 A 股流通 / 自由流通 (当日适用; Fund 的 onSettle 晚于 onClose, 收盘时仍是当日值)
  DayWin<kBases> win_;         // 各口径日换手 (无成交 / 股本缺 = NaN)
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 features/schema/Schema.hpp) ----
#define NODE_Turnover(N) N(Turnover, (Turnover), (day_data, Fund.out(Fund.float_shares), Fund.out(Fund.free_shares)), onClose)

// 一个股本口径一窗一列: base = 列名中缀 (A 股流通为空), S = 公式里的股本
#define TURNOVER_WIN_ROW(X, CAT1, base, EN, CN, S, D) \
  X(turn##base##_##D##d, CAT1, AUTO, EN " " #D "d", #D "日均" CN "换手率", "近" #D "个交易日(含当日)有成交日的日" CN "换手率均值(有成交日<" #D "/2→NaN)", R"(\overline{V / )" S R"(}_{()" #D R"(d)})", TS(Turnover, turn##base##_##D##d, None))
#define TURNOVER_ROWS(X, CAT1, base, EN, CN, SN, S)                                                                                                                            \
  X(turn##base##_day, CAT1, AUTO, EN " (day)", "日" CN "换手率", "日成交量/" SN "(无成交=0; 股本缺→NaN)", R"(\frac{V_D}{)" S R"(_{D}})", TS(Turnover, turn##base##_day, None)) \
  TURNOVER_WIN_ROW(X, CAT1, base, EN, CN, S, 5)                                                                                                                                \
  TURNOVER_WIN_ROW(X, CAT1, base, EN, CN, S, 20)                                                                                                                               \
  TURNOVER_WIN_ROW(X, CAT1, base, EN, CN, S, 60)                                                                                                                               \
  TURNOVER_WIN_ROW(X, CAT1, base, EN, CN, S, 120)                                                                                                                              \
  TURNOVER_WIN_ROW(X, CAT1, base, EN, CN, S, 250)

#define FIELDS_L_1day_Turnover(X, CAT1)                                   \
  TURNOVER_ROWS(X, CAT1, , "Turnover", "", "A股流通股本", R"(S^{float})") \
  TURNOVER_ROWS(X, CAT1, _free, "Free Turnover", "自由", "自由流通股本", R"(S^{free})")

} // namespace features::node
