#pragma once

// =============================================================================
// 逐笔重放工作区 lob::book::Replay: 一线程一份, 资产串行复用 = 解码器 + 订单簿 + 无特征侧的盘口写出口
// =============================================================================
//   取帧 frame(日文件读端, 帧引用): 解出的逐笔在解码器缓冲里, 下一次 frame 前有效; 读端归调用方 (换天才重开 / 一请求一开)
//   回测 (特征侧, features/compute/FeedLob.cpp): lob.bind(core) → lob.run_frame → core 收盘 → lob.unbind (收盘结算还读簿, 解绑归调用方)
//   重放 (无特征侧) replay(帧, 资产, 所, upto, took): 每笔进簿前 upto(该笔时刻) 结算早于它的时刻 (此刻簿 = 前面各笔之后), 进簿后 took(该笔);
//     走完再 upto(kEnd) 收尾 (簿 = 收盘态), 末了解绑. upto 返回 false = 中止 (不收尾); replay 返回是否走完
//     订单流 (OrderFlowService Sec) / Agent 看盘口 (view_book) / 成本模型目标样本 (alpha/cost/Sample.cpp) 同一条
//   读簿: 节流盘口 book() (LobFeature: 近端 N 档 quote_price / quote_amount + 竞价预撮合, 与特征同相位, depth_updated 即刷新)
//     ⇄ 全簿 lob.walk_levels (净量剖面) / lob.walk_sides (两侧挂单)
// =============================================================================
#include "data/orders/Day.hpp"
#include "features/lob/book/LimitOrderBook.hpp"
#include "features/schema/Input.hpp"

#include <cassert>
#include <climits>
#include <cstddef>

namespace features::lob::book {

class Replay {
public:
  static constexpr int kEnd = INT_MAX; // 收尾时刻 (晚于任何当日秒)

  Replay() : lob(data::orders::kLobOrderCap) {}
  Replay(const Replay &) = delete;
  Replay &operator=(const Replay &) = delete;

  data::orders::FrameView frame(data::orders::DayReader &rd, const data::orders::FrameRef &ref) {
    assert(!ref.empty() && "Replay::frame: 空格子没有帧");
    return rd.get(ref, dec_);
  }

  template <class Upto, class Took>
  bool replay(const data::orders::FrameView &v, size_t asset, rule::Exch exch, Upto &&upto, Took &&took) {
    lob.bind(&sink_, asset, exch);
    lob.begin_frame(v);
    bool done = true;
    for (size_t i = 0; i < v.head.count; ++i) {
      const data::orders::Order &o = v.orders[i];
      if (!(done = upto(data::orders::tick_clock(o.tick))))
        break;
      lob.process(o);
      took(o);
    }
    if (done)
      upto(kEnd);
    lob.unbind();
    return done;
  }

  const LobFeature &book() const { return sink_.lob; }

  LimitOrderBook lob;

private:
  data::orders::FrameDecoder dec_;
  TickData sink_;
};

} // namespace features::lob::book
