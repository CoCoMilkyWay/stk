#pragma once

// =============================================================================
// Turnover - 换手率 (compute=onClose; Bar 档日 K 成交量 ÷ Fund 股本口, 日频节点, 回看窗自持, 跨天进 snap)
// =============================================================================
//   V_D = 日成交量 (股), 两口径股本 S = A 股流通 / 自由流通 (亿股, Fund 当日适用口):
//     turn_day / turn_free_day = V_D / S_D
//     turn_20d / turn_free_20d = 近 20 个交易日 (含当日) 有成交日的日换手均值 (同 LiqDay 的 amt_20d; Fund turn = 20 日 / 250 日换手比)
//   自由流通 = A 股流通扣大股东 / 战略等锁定持股: 小盘控股集中的票两口径差得多, 自由口径更贴可交易筹码.
//   无成交日日值 = 0, 占窗不计 (同 LiqDay); 窗内有成交日 < 10 → NaN; 股本 PIT 缺失 → NaN.
//   本 TU (worker/compute/FeedBar.cpp) precise-math: 有限性用 isfinite 判.
// =============================================================================

#include "define/CBuffer.hpp"
#include "features/DataDefine.hpp"

#include <cmath>
#include <cstddef>

class Turnover {
  static constexpr size_t kWin = 20, kMin = 10;
  static constexpr size_t kBases = 2; // 股本口径: A 股流通 / 自由流通

public:
  enum Out : size_t { turn_day,
                      turn_free_day,
                      turn_20d,
                      turn_free_20d,
                      kCount };
  float y[kCount] = {};

  Turnover(const BinData &day, const Port &float_shares, const Port &free_shares) : day_(day), shares_{&float_shares, &free_shares} {}

  inline void compute() {
    const bool t = day_.traded();
    const double v = static_cast<double>(day_.bid_volume + day_.ask_volume);
    for (size_t k = 0; k < kBases; ++k) {
      const float x = static_cast<float>(v / (static_cast<double>(*shares_[k]) * 1e8));
      y[turn_day + k] = x;
      if (win_[k].size() == kWin && std::isfinite(win_[k][0]))
        sum_[k] -= win_[k][0], --n_[k];
      win_[k].push_back(t ? x : kNaN);
      if (std::isfinite(win_[k].back()))
        sum_[k] += win_[k].back(), ++n_[k];
      y[turn_20d + k] = n_[k] >= static_cast<int>(kMin) ? static_cast<float>(sum_[k] / n_[k]) : kNaN;
    }
  }

  template <class Ar>
  void snap(Ar &ar) {
    for (size_t k = 0; k < kBases; ++k) {
      ar(win_[k]);
      ar(sum_[k]);
      ar(n_[k]);
    }
  }

private:
  const BinData &day_;
  const Port *shares_[kBases];       // Fund 日频口 A 股流通 / 自由流通 (当日适用; Fund 的 onSettle 晚于 onClose, 收盘时仍是当日值)
  CBuffer<float, kWin> win_[kBases]; // 近 20 日各口径日换手 (无成交 / 股本缺 = NaN)
  double sum_[kBases] = {};
  int n_[kBases] = {};
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 FeaturesDefine.hpp) ----
#define NODE_Turnover(N) N(Turnover, (Turnover), (day_data, Fund.out(Fund.float_shares), Fund.out(Fund.free_shares)), onClose)

// 一个股本口径的两列: base = 列名中缀 (A 股流通为空), S = 公式里的股本
#define TURNOVER_ROWS(X, CAT1, base, EN, CN, SN, S)                                                                                                                            \
  X(turn##base##_day, CAT1, AUTO, EN " (day)", "日" CN "换手率", "日成交量/" SN "(无成交=0; 股本缺→NaN)", R"(\frac{V_D}{)" S R"(_{D}})", TS(Turnover, turn##base##_day, None)) \
  X(turn##base##_20d, CAT1, AUTO, EN " 20d", "20日均" CN "换手率", "近20个交易日(含当日)有成交日的日" CN "换手率均值(有成交日<10→NaN)", R"(\overline{V / )" S R"(}_{20d})", TS(Turnover, turn##base##_20d, None))

#define FIELDS_L_1day_Turnover(X, CAT1)                                   \
  TURNOVER_ROWS(X, CAT1, , "Turnover", "", "A股流通股本", R"(S^{float})") \
  TURNOVER_ROWS(X, CAT1, _free, "Free Turnover", "自由", "自由流通股本", R"(S^{free})")
