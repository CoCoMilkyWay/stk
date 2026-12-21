#pragma once

// =============================================================================
// Flow - 分钟增量流量 + 分钟均价 (compute=onTick, flush=onMinute; feature_list.md 1.2)
// =============================================================================
//   流量 (每分钟增量, 时段量 = 因子层按行求和; 主动方向 = 成交单 order_dir, 委托方向 = 挂单 / 撤单 order_dir):
//     {amt,vol,n,dlogp}_taker_{bid,ask}  主动买 / 主动卖 成交 额 / 量 / 笔 / Σ 1e4·Δln(成交价) (基点, 复用 TakerRet;
//                                        TradeSize 的 *_ge_{B|q} 是本口的 "≥ 阈值" 子集, 嵌套集的全体在这里)
//     {amt,vol,n}_maker_{bid,ask}        新增委托 额 / 量 / 笔 (price=0 的市价单只计笔数与量)
//     {amt,vol,n}_cancel_{bid,ask}       撤单 额 / 量 / 笔 (额 = 被撤委托所在挂单价 ord_price × 量: 深市撤单事件 price=0, 不能用事件价)
//     vol_maker_lim_{bid,ask}            以跌停价挂买 / 涨停价挂卖 的委托量 (彩票委托; 边界 = Fund 当日涨跌停, NaN → 0)
//     vol_first30s                       分钟前 30 秒成交量 (后 30 秒 = vol_taker_bid + ask − 本口, 不单列)
//   均价 (元, 不产 NaN):
//     vwap  Σamt_taker / Σvol_taker (无成交沿用上一有效值, 首日无历史取当日涨跌停中值); OrderFlow 图1 VWAP 线的来源
//     twap  成交价时间加权 (末笔持有到分钟末; 无成交 → 退 vwap)
//   不单列 (因子层做): 总额 / 量 / 笔 = 买 + 卖 按行求和; 开盘 / 收盘集合竞价成交 = 09:25 行 (t_min=10) / 末行 (t_min=254) 的 taker 口;
//   K 线见 Basic/Kline.hpp.
//   fp16 落盘: 额 / 量 / 笔 用 Log Tf; 价 / 基点 原值.
//   只接 Fund.out(Fund.lim_up) / Fund.out(Fund.lim_dn) 两口: Fund 日频口盘前承接后 back() 即当日适用值, 委托 9:15 起可读 (与 Depth 同法).
// =============================================================================

#include "data/orders/Order.hpp"
#include "features/schema/Input.hpp"
#include "features/schema/TimeIndex.hpp"

namespace features::node {

class Flow {
  static constexpr size_t kNg = 10; // 累加组: taker {amt, vol, n, dlogp} + maker {amt, vol, n} + cancel {amt, vol, n}

public:
  // 布局: 前 kNg 组 × 2 侧 与 acc_ 一致 —— y[amt_taker_bid + g·2 + s]
  enum Out : size_t {
    amt_taker_bid,
    amt_taker_ask,
    vol_taker_bid,
    vol_taker_ask,
    n_taker_bid,
    n_taker_ask,
    dlogp_taker_bid,
    dlogp_taker_ask,
    amt_maker_bid,
    amt_maker_ask,
    vol_maker_bid,
    vol_maker_ask,
    n_maker_bid,
    n_maker_ask,
    amt_cancel_bid,
    amt_cancel_ask,
    vol_cancel_bid,
    vol_cancel_ask,
    n_cancel_bid,
    n_cancel_ask,
    vol_maker_lim_bid,
    vol_maker_lim_ask,
    vol_first30s,
    vwap,
    twap,
    kCount
  };
  static_assert(vol_maker_lim_bid == kNg * 2);
  float y[kCount] = {};

  Flow(const TickData &td, const MinuteData &md, const Port &taker_dlogp, const Port &lim_up, const Port &lim_dn)
      : td_(td), md_(md), taker_dlogp_(taker_dlogp), lim_up_(lim_up), lim_dn_(lim_dn) {}

  inline void compute() {
    const auto &lob = td_.lob;
    const float v = static_cast<float>(lob.volume);
    const size_t s = lob.order_dir == data::orders::kBid ? 0 : 1;

    switch (lob.order_type) {
    case data::orders::kTaker: {
      const float p = lob.price;
      acc_[0][s] += p * v, acc_[1][s] += v, acc_[2][s] += 1.0f;
      acc_[3][s] += taker_dlogp_; // TakerRet 同 tick 的 onTaker 域已 flush; 无效笔 = 0, 加零无影响
      if (td_.sec_index % 60 < 30)
        volume_30a_ += v;
      if (p > 0.0f) { // 时间加权: 上一有效成交价持有到本笔 (哨兵秒内 ms 回绕 → 钳零, 同 Book)
        const uint32_t t = tick_ms(td_);
        if (price_last_ > 0.0f)
          twap_acc_ += price_last_ * static_cast<float>(t > t_last_ ? t - t_last_ : 0u);
        else
          t_start_ = t; // 当日首笔: 时间加权从这里起算
        price_last_ = p, t_last_ = t;
      }
      break;
    }
    case data::orders::kMaker: {
      acc_[4][s] += lob.price * v, acc_[5][s] += v, acc_[6][s] += 1.0f; // price=0 (市价单) → 额 0
      // 彩票委托: 买单挂跌停价 / 卖单挂涨停价 (边界 NaN → 比较恒 false → 不计)
      if (s == 0) {
        if (lob.price <= lim_dn_ + kPriceEps && lob.price > 0.0f)
          volume_lim_[0] += v;
      } else if (lob.price >= lim_up_ - kPriceEps) {
        volume_lim_[1] += v;
      }
      break;
    }
    case data::orders::kCancel:
      acc_[7][s] += lob.ord_price[s] * v, acc_[8][s] += v, acc_[9][s] += 1.0f; // 额用被撤委托的挂单价 (占位单无价 → 0)
      break;
    default:
      break;
    }
  }

  inline void flush() {
    for (size_t g = 0; g < kNg; ++g)
      for (size_t s = 0; s < 2; ++s)
        y[amt_taker_bid + g * 2 + s] = acc_[g][s];
    y[vol_maker_lim_bid] = volume_lim_[0];
    y[vol_maker_lim_ask] = volume_lim_[1];
    y[vol_first30s] = volume_30a_;

    // 价列不留 NaN: 无成交则沿用上一有效 VWAP (跨日保留 ≈ 上日收盘价), 首日无历史退当日涨跌停中值
    const float amount_total = acc_[0][0] + acc_[0][1];
    const float volume_total = acc_[1][0] + acc_[1][1];
    if (volume_total > 0.0f)
      vwap_last_ = amount_total / volume_total;
    else if (vwap_last_ <= 0.0f && lim_up_ > 0.0f)
      vwap_last_ = (lim_up_ + lim_dn_) * 0.5f;
    y[vwap] = vwap_last_;

    // twap: 末笔持有到分钟末; 当日尚无成交 (span 0) → 退 vwap (同源同刻, 不产 NaN)
    const uint32_t t_end = (static_cast<uint32_t>(L_1min_to_L_sec(md_.index)) + 60u) * 1000u;
    twap_acc_ += price_last_ * static_cast<float>(t_end > t_last_ ? t_end - t_last_ : 0u);
    const float span = static_cast<float>(t_end > t_start_ ? t_end - t_start_ : 0u);
    y[twap] = span > 0.0f && price_last_ > 0.0f ? twap_acc_ / span : vwap_last_;
    twap_acc_ = 0.0f;
    t_start_ = t_last_ = t_end;

    clear();
  }

  void reset() { // vwap_last_ 不清: 跨日保留, 供开盘首个无成交分钟兜底
    clear();
    price_last_ = twap_acc_ = 0.0f;
    t_start_ = t_last_ = 0;
  }

  template <class Ar>
  void snap(Ar &ar) { ar(vwap_last_); }

private:
  void clear() {
    for (auto &g : acc_)
      g[0] = g[1] = 0.0f;
    volume_30a_ = 0.0f;
    volume_lim_[0] = volume_lim_[1] = 0.0f;
  }

  const TickData &td_;
  const MinuteData &md_;
  const Port &taker_dlogp_;      // TakerRet 输出口 (onTaker 先于 onTick, 即本笔值)
  const Port &lim_up_, &lim_dn_; // Fund 日频口: 当日涨 / 跌停价 (元)

  float acc_[kNg][2] = {}; // [组][侧]: 组序 = enum 前 kNg 组; 侧 = {bid, ask}
  float volume_30a_ = 0.0f;
  float volume_lim_[2] = {};
  float vwap_last_ = 0.0f; // 上一有效 VWAP, 跨日保留 (无成交分钟兜底用)
  float price_last_ = 0.0f, twap_acc_ = 0.0f;
  uint32_t t_start_ = 0, t_last_ = 0;
};

// ---- 节点实例 + 落盘列 (CMake 扫描汇总到 NodesGenerated.hpp, 格式见 features/schema/Schema.hpp) ----
#define NODE_Flow(N) N(Flow, (Flow), (tick_data, minute_data, TakerRet.out(), Fund.out(Fund.lim_up), Fund.out(Fund.lim_dn)), onTick, onMinute)

// 一个事件类型 e (taker/maker/cancel) 的 额/量/笔 × 买/卖 6 行; E = 公式事件上标, EN / CN = 英 / 中文事件名 (字面串)
#define FLOW_EVENT_ROWS(X, CAT1, e, E, EN, CN)                                                                                                                                       \
  X(amt_##e##_bid, CAT1, AUTO, EN " Bid Amount", "买方" CN "额", "分钟内买方" CN "额(元)", R"(\sum_{\tau \in \Delta t} P_\tau |O_\tau^{)" E R"(,B}|)", TS(Flow, amt_##e##_bid, Log)) \
  X(amt_##e##_ask, CAT1, AUTO, EN " Ask Amount", "卖方" CN "额", "分钟内卖方" CN "额(元)", R"(\sum_{\tau \in \Delta t} P_\tau |O_\tau^{)" E R"(,A}|)", TS(Flow, amt_##e##_ask, Log)) \
  X(vol_##e##_bid, CAT1, AUTO, EN " Bid Volume", "买方" CN "量", "分钟内买方" CN "量(股)", R"(\sum_{\tau \in \Delta t} |O_\tau^{)" E R"(,B}|)", TS(Flow, vol_##e##_bid, Log))        \
  X(vol_##e##_ask, CAT1, AUTO, EN " Ask Volume", "卖方" CN "量", "分钟内卖方" CN "量(股)", R"(\sum_{\tau \in \Delta t} |O_\tau^{)" E R"(,A}|)", TS(Flow, vol_##e##_ask, Log))        \
  X(n_##e##_bid, CAT1, AUTO, EN " Bid Count", "买方" CN "笔数", "分钟内买方" CN "笔数", R"(\#O_{\Delta t}^{)" E R"(,B})", TS(Flow, n_##e##_bid, Log))                                \
  X(n_##e##_ask, CAT1, AUTO, EN " Ask Count", "卖方" CN "笔数", "分钟内卖方" CN "笔数", R"(\#O_{\Delta t}^{)" E R"(,A})", TS(Flow, n_##e##_ask, Log))

// taker 独有的第 4 项: 主动买 / 主动卖 成交的 Σ 对数价变 (基点; 相对上一笔任意有效成交)
#define FLOW_TAKER_DLOGP_ROWS(X, CAT1)                                                                                                                                                                                                                                \
  X(dlogp_taker_bid, CAT1, AUTO, "Taker Bid Log-Price Change", "主动买成交价变动和", "分钟内主动买成交对上一笔成交价的对数变动之和(基点)", R"(\sum_{\tau \in \Delta t} 10^4 \ln\frac{P_\tau}{P_{\tau-1}} \mathbf{1}[O_\tau^{T,B}])", TS(Flow, dlogp_taker_bid, None)) \
  X(dlogp_taker_ask, CAT1, AUTO, "Taker Ask Log-Price Change", "主动卖成交价变动和", "分钟内主动卖成交对上一笔成交价的对数变动之和(基点)", R"(\sum_{\tau \in \Delta t} 10^4 \ln\frac{P_\tau}{P_{\tau-1}} \mathbf{1}[O_\tau^{T,A}])", TS(Flow, dlogp_taker_ask, None))

#define FIELDS_L_1min_Flow(X, CAT1)                                                                                                                                                                                                                                \
  FLOW_EVENT_ROWS(X, CAT1, taker, "T", "Taker", "主动成交")                                                                                                                                                                                                        \
  FLOW_TAKER_DLOGP_ROWS(X, CAT1)                                                                                                                                                                                                                                   \
  FLOW_EVENT_ROWS(X, CAT1, maker, "M", "Maker", "新增委托")                                                                                                                                                                                                        \
  FLOW_EVENT_ROWS(X, CAT1, cancel, "C", "Cancel", "撤单")                                                                                                                                                                                                          \
  X(vol_maker_lim_bid, CAT1, AUTO, "Limit-Down Bid Order Volume", "跌停价挂买量", "分钟内以当日跌停价挂出的买委托量(股, 彩票委托)", R"(\sum_{\tau \in \Delta t} |O_\tau^{M,B}| \mathbf{1}[P_\tau \leq P^{dn}_D + \varepsilon])", TS(Flow, vol_maker_lim_bid, Log)) \
  X(vol_maker_lim_ask, CAT1, AUTO, "Limit-Up Ask Order Volume", "涨停价挂卖量", "分钟内以当日涨停价挂出的卖委托量(股)", R"(\sum_{\tau \in \Delta t} |O_\tau^{M,A}| \mathbf{1}[P_\tau \geq P^{up}_D - \varepsilon])", TS(Flow, vol_maker_lim_ask, Log))             \
  X(vol_first30s, CAT1, AUTO, "Volume First 30s", "前30秒成交量", "分钟前半段(0-29s)成交量(股); 后半段=vol_taker_bid+ask−本列", R"(\sum_{\tau \in [0,30s)} |O_\tau^T|)", TS(Flow, vol_first30s, Log))                                                              \
  X(vwap, CAT1, AUTO, "VWAP", "成交量加权均价", "分钟成交额/成交量(元; 无成交沿用上一有效值)", R"(\frac{\sum_{\tau \in \Delta t} P_\tau |O_\tau^T|}{\sum_{\tau \in \Delta t} |O_\tau^T|})", TS(Flow, vwap, None))                                                  \
  X(twap, CAT1, AUTO, "TWAP", "时间加权均价", "分钟内成交价时间加权均值(元, 末笔持有到分钟末; 当日尚无成交→vwap)", R"(\frac{\sum_\tau P_\tau (t_{\tau+1}-t_\tau)}{\sum_\tau (t_{\tau+1}-t_\tau)})", TS(Flow, twap, None))

} // namespace features::node
