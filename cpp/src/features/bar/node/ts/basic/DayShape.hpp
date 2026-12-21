#pragma once

// =============================================================================
// DayShape - 日内形态 + 分钟涨跌法净流入 (compute=onMinute; Bar 档 bar1m, 日内节点; 日层列 = 收盘节拍的输出口)
// =============================================================================
//   P_t = Kline close (携带约定: 日内尚无成交 = 前收); O = 当日首个有成交分钟的开盘价; A_t = 分钟成交额; 分段按 L_1min 行 (TimeIndex.hpp):
//     P^{head} / P^{am} / P^{tail} = 09:59 / 11:29 / 14:29 分钟 (收于 10:00 / 11:30 / 14:30) 的 P
//     ret_head = P^{head} / O − 1        首半小时收益 (开盘至 10:00)      amt_head = Σ A [09:15, 10:00) / Σ A   首半小时成交占比 (含开盘集合竞价)
//     ret_tail = P_t / P^{tail} − 1      尾半小时收益 (14:30 至今)        amt_tail = Σ A [14:30, 15:00] / Σ A   尾半小时成交占比 (含收盘集合竞价)
//     ret_am   = P^{am} / O − 1          上午收益 (开盘至 11:30)
//     ret_pm   = P_t / P^{am} − 1        下午收益 (11:30 至今; 收盘节拍 = 至收盘)
//     flow_net = Σ A_t · d_t / Σ A_t           分钟涨跌法净流入占比 (同 Market FLOW 页 / market/quote/Bars.hpp tick_dir):
//                d_t = +1 (P_t > 上一价) / −1 (<) / 平 → 随上一方向 (之前无方向 = 0); 上一价 = 上一分钟 P, 首分钟 = 前收; 只计有成交分钟
//   各量至本分钟为止 (所需段未到 / 当日尚无成交 → NaN); 日层 *_day = 收盘节拍的值 (整日口径), 分钟层只落 flow_net (当日至今).
//   gap_open (Intraday) × (1 + ret_am) × (1 + ret_pm) = 收盘 / 前收.
// =============================================================================

#include "features/schema/Input.hpp"
#include "features/schema/TimeIndex.hpp"

#include <cstddef>
#include <cstdint>

namespace features::node {

class DayShape {
  static constexpr uint32_t kHeadRow = kOpenBinMinutes + 30 - 1;     // 09:59 分钟 (收于 10:00): 首半小时末
  static constexpr uint32_t kAmRow = kMorningMinutes - 1;            // 11:29 分钟 (收于 11:30): 上午末
  static constexpr uint32_t kTailRow = kTradeMinutesPerDay - 30 - 1; // 14:29 分钟 (收于 14:30): 尾半小时前

public:
  enum Out : size_t { flow_net,
                      ret_head,
                      ret_tail,
                      ret_am,
                      ret_pm,
                      amt_head,
                      amt_tail,
                      kCount };
  float y[kCount] = {};

  DayShape(const MinuteData &md, const Port &close, const Port &pre_close) : md_(md), close_(close), pre_close_(pre_close) {}

  inline void compute() {
    const uint32_t row = md_.index;
    const float p = close_;
    if (md_.traded()) {
      if (!opened_) {
        o_ = md_.open;
        opened_ = true;
      }
      const double a = md_.bid_amount + md_.ask_amount;
      const float ref = row_ > 0 ? last_ : static_cast<float>(pre_close_);
      dir_ = p > ref ? 1 : p < ref ? -1
                                   : dir_;
      amount_ += a;
      net_ += a * dir_;
      if (row <= kHeadRow)
        head_ += a;
      if (row > kTailRow)
        tail_ += a;
    }
    last_ = p;
    row_ = row + 1;
    // 分段价: 届时当日尚无成交 → NaN (所在段收益随之 NaN)
    if (row == kHeadRow)
      ph_ = opened_ ? p : kNaN;
    if (row == kAmRow)
      am_ = opened_ ? p : kNaN;
    if (row == kTailRow)
      pt_ = opened_ ? p : kNaN;

    const bool has = amount_ > 0.0;
    y[flow_net] = has ? static_cast<float>(net_ / amount_) : kNaN;
    y[amt_head] = has ? static_cast<float>(head_ / amount_) : kNaN;
    y[amt_tail] = has ? static_cast<float>(tail_ / amount_) : kNaN;
    y[ret_head] = row >= kHeadRow ? ph_ / o_ - 1.0f : kNaN;
    y[ret_am] = row >= kAmRow ? am_ / o_ - 1.0f : kNaN;
    y[ret_pm] = row > kAmRow ? p / am_ - 1.0f : kNaN;
    y[ret_tail] = row > kTailRow ? p / pt_ - 1.0f : kNaN;
  }

  inline void reset() {
    opened_ = false;
    dir_ = 0;
    row_ = 0;
    amount_ = net_ = head_ = tail_ = 0.0;
    o_ = last_ = 0.0f;
    ph_ = am_ = pt_ = kNaN;
  }

private:
  const MinuteData &md_;
  const Port &close_;     // Kline close (同域, 拓扑序在前, 即本分钟值)
  const Port &pre_close_; // Fund 日频口 (盘中 = 当日前收)
  bool opened_ = false;   // 当日已有成交
  int dir_ = 0;           // 分钟涨跌法的当前方向
  uint32_t row_ = 0;      // 已过分钟数 (0 = 当日首分钟前)
  double amount_ = 0.0, net_ = 0.0, head_ = 0.0, tail_ = 0.0;
  float o_ = 0.0f, last_ = 0.0f;
  float ph_ = kNaN, am_ = kNaN, pt_ = kNaN; // 10:00 / 11:30 / 14:30 价 (届时当日尚无成交 → NaN)
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 features/schema/Schema.hpp) ----
#define NODE_DayShape(N) N(DayShape, (DayShape), (minute_data, Kline.out(Kline.close), Fund.out(Fund.pre_close)), onMinute)

#define DAYSHAPE_FLOW_ROW(X, CAT1, sfx, en, cn, at) \
  X(flow_net##sfx, CAT1, AUTO, "Net Inflow Ratio" en, "净流入占比" cn, at "分钟涨跌法净流入额/成交额(涨记+,跌记-,平随上一方向; 首分钟对前收; 无成交→NaN)", R"(\frac{\sum_t A_t d_t}{\sum_t A_t})", TS(DayShape, flow_net, None))

#define FIELDS_L_1min_DayShape(X, CAT1) DAYSHAPE_FLOW_ROW(X, CAT1, , "", "", "当日至今")

#define FIELDS_L_1day_DayShape(X, CAT1)                                                                                                                                                                                      \
  DAYSHAPE_FLOW_ROW(X, CAT1, _day, " (day)", "(日)", "全日")                                                                                                                                                                 \
  X(ret_head_day, CAT1, AUTO, "Head Return (day)", "首半小时收益", "10:00价/开盘价-1(开盘=首个有成交分钟开盘价; 10:00前无成交→NaN)", R"(\frac{P^{head}_D}{P^{\mathrm{open}}_D} - 1)", TS(DayShape, ret_head, None))          \
  X(ret_tail_day, CAT1, AUTO, "Tail Return (day)", "尾半小时收益", "收盘价/14:30价-1(14:30前无成交→NaN)", R"(\frac{P^{\mathrm{close}}_D}{P^{tail}_D} - 1)", TS(DayShape, ret_tail, None))                                    \
  X(ret_am_day, CAT1, AUTO, "Morning Return (day)", "上午收益", "11:30价/开盘价-1(开盘=首个有成交分钟开盘价; 上午无成交→NaN)", R"(\frac{P^{am}_D}{P^{\mathrm{open}}_D} - 1)", TS(DayShape, ret_am, None))                    \
  X(ret_pm_day, CAT1, AUTO, "Afternoon Return (day)", "下午收益", "收盘价/11:30价-1(上午无成交→NaN)", R"(\frac{P^{\mathrm{close}}_D}{P^{am}_D} - 1)", TS(DayShape, ret_pm, None))                                            \
  X(amt_head_day, CAT1, AUTO, "Head Amount Share (day)", "首半小时成交占比", "09:15-10:00成交额/全日成交额(含开盘集合竞价; 无成交→NaN)", R"(\frac{\sum_{[9{:}15, 10{:}00)} A_t}{\sum_t A_t})", TS(DayShape, amt_head, None)) \
  X(amt_tail_day, CAT1, AUTO, "Tail Amount Share (day)", "尾半小时成交占比", "14:30-15:00成交额/全日成交额(含收盘集合竞价; 无成交→NaN)", R"(\frac{\sum_{[14{:}30, 15{:}00]} A_t}{\sum_t A_t})", TS(DayShape, amt_tail, None))

} // namespace features::node
