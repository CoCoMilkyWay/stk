#pragma once

#include <cassert>
#include <cstddef>
#include <cstdint>

namespace L2 {

inline constexpr size_t DEFAULT_ENCODER_ORDER_SIZE = 200000; // 逐笔合并(增删改成交), OrderEncoder 中间缓冲初始预留

// LimitOrderBook 委托表 (OrderTable) 初始预留: 槽数 = next_pow2(2 × 本值), 32 B/槽.
//
// 订单簿是每 worker 一个的复用工作区 (非每资产常驻, 见 worker/compute/FeedLob.cpp), 所以
// 按"最忙资产的单日逐笔数"奢侈预留 (每 worker 64MB, ×W 而非 ×A). 每日再按当日
// 事件数 reserve_orders 收窄在用表长; 事件数超过预留时表会在空表状态下扩容 (不截断).
inline constexpr size_t LOB_ORDER_CAPACITY = 1000000;

// LimitOrderBook
inline constexpr size_t LOB_DEPTH = 30;                   // Number of depth levels to maintain (one-side)
inline constexpr uint32_t L2_MIN_TIME_INTERVAL_MS = 1000; // Minimum time interval in milliseconds for effective TOB update

// | Compressor name     | Ratio | Compression | Decompress |
// |---------------------|-------|-------------|------------|
// | zstd 1.5.7 -1       | 2.896 | 510 MB/s    | 1550 MB/s  |
// | brotli 1.1.0 -1     | 2.883 | 290 MB/s    | 425 MB/s   |
// | zlib 1.3.1 -1       | 2.743 | 105 MB/s    | 390 MB/s   |
// | zstd 1.5.7 --fast=1 | 2.439 | 545 MB/s    | 1850 MB/s  |
// | quicklz 1.5.0 -1    | 2.238 | 520 MB/s    | 750 MB/s   |
// | zstd 1.5.7 --fast=4 | 2.146 | 665 MB/s    | 2050 MB/s  |
// | lzo1x 2.10 -1       | 2.106 | 650 MB/s    | 780 MB/s   |
// | lz4 1.10.0          | 2.101 | 675 MB/s    | 3850 MB/s  |
// | snappy 1.2.1        | 2.089 | 520 MB/s    | 1500 MB/s  |
// | lzf 3.6 -1          | 2.077 | 410 MB/s    | 820 MB/s   |

enum OrderType : uint8_t {
  MAKER = 0,
  CANCEL = 1,
  TAKER = 3,
};

enum OrderDirection : uint8_t {
  BID = 0,
  ASK = 1,
};

enum MarketState : uint8_t {
  CLOSED = 0,
  OPENING_CALL_AUCTION = 1,
  OPENING_MATCHING_PERIOD = 2,
  CONTINUOUS_TRADING_MORNING = 3,
  CONTINUOUS_TRADING_AFTERNOON = 4,
  CLOSING_CALL_AUCTION = 5,
  CLOSING_MATCHING_PERIOD = 6,
};

enum ValidType : uint8_t {
  ALL = 0,
  DATA = 1,
  DEPTH = 2, // depth valid ⊆ data valid
};

// 时刻 tick: hour << 24 | minute << 16 | second << 8 | millisecond (10ms 单位).
//
// 逐笔全程只有这一种时间表示: 编码期 CSV 直接解析成 tick, 帧序键直接拿它当
// 时刻段, 订单簿直接拿它当节流/时段的游标. 每段一个字节且各段都远小于 256, 所以
// 整数序 = 时间序; (tick >> 16) = hour * 256 + minute, (tick >> 8) = 秒级游标.
constexpr uint32_t make_tick(uint32_t hour, uint32_t minute, uint32_t second, uint32_t millisecond) {
  return hour << 24 | minute << 16 | second << 8 | millisecond;
}
constexpr uint8_t tick_hour(uint32_t tick) { return static_cast<uint8_t>(tick >> 24); }
constexpr uint8_t tick_minute(uint32_t tick) { return static_cast<uint8_t>(tick >> 16); }
constexpr uint8_t tick_second(uint32_t tick) { return static_cast<uint8_t>(tick >> 8); }
constexpr uint8_t tick_millisecond(uint32_t tick) { return static_cast<uint8_t>(tick); }                                // 10ms 单位
constexpr int tick_clock(uint32_t tick) { return tick_hour(tick) * 3600 + tick_minute(tick) * 60 + tick_second(tick); } // 当日秒 (define/AClock.hpp)

// 逐笔合并(增删改成交)
//
// 定长 20 字节. 字段按"热路径直接寻址"排: volume、两个 id、tick 都是平凡成员,
// 取值零开销; 只有价格与类型/方向共用最后 4 字节的位域 —— 29+2+1 正好填满一个
// uint32, 既不浪费也不让结构变大, 读价格只多一次 AND.
//
// price 29bit 覆盖到 536 万元. A 股最高价在千元量级, 位宽窄于 18bit 就会把高价
// 股的价格钳平; volume 给满 32bit, 交易所单笔申报上限是 100 万股. 这两个字段的
// 富余都是位域凑数凑出来的, 不占额外空间.
//
// price 是绝对价 (分), 但已折进订单簿的价位窗口: 窗口外的报价在落盘时就停靠到
// 边缘, 见 OrderEncoder::park_price 与 kPriceIndexRange.
struct Order {
  uint32_t volume;       // 股
  uint32_t bid_order_id; // 32bit
  uint32_t ask_order_id; // 32bit
  uint32_t tick;         // 时刻, 见 make_tick

  uint32_t price : 29;          // 绝对价, 0.01 RMB 单位 (分), 上限 536 万元
  OrderType order_type : 2;     // 0:maker(order) 1:cancel 3:taker(trade)
  OrderDirection order_dir : 1; // 0:bid 1:ask
  // (order_type, order_dir)== |(0,0)        |(0,1)         |(1,0)         |(1,1)          |(2,0) |(2,1) |(3,0)         |(3,1)
  // bid_order_id:             |buy_maker_id |0             |buy_cancel_id |0              |0     |0     |buy_taker_id  |buy_maker_id
  // ask_order_id:             |0            |sell_maker_id |0             |sell_cancel_id |0     |0     |sell_maker_id |sell_taker_id
};
// 位域必须与前面四个 uint32 严丝合缝地凑满 20 字节 —— 一旦编译器
// 给位域另起了存储单元, 落盘格式就悄悄变了.
static_assert(sizeof(Order) == 20, "Order 必须定宽 20 字节");

// 订单簿价位数组的窗口宽度 (分), 即 655.35 元.
//
// LimitOrderBook 拿价格当价位数组的下标直接索引, 数组不能开成绝对价的全域: 每
// 个资产一个订单簿且全部常驻, 五千多个实例按 65536 价位算已是 3 GB 量级, 按千元级
// 价格的全域开就是十几 GB. 所以窗口只覆盖单只资产一天的价格跨度, 按
// (price - price_base) 索引.
//
// 655.35 元的宽度对单日成交带绰绰有余 —— 涨跌停把它限制在前收盘的 ±20% 以内.
// 下标 0 保留给市价单/无价格单 (订单簿的 Level[0]), 所以窗口的有效范围是
// [base+1, base+kPriceIndexRange-1]; base 为 0 时下标就等于绝对价.
inline constexpr uint32_t kPriceIndexRange = 65536;

// price_base 的对齐粒度 (分). 只为让基准取整可读, 不参与任何判据.
inline constexpr uint32_t kPriceIndexGuard = 4096;

// 一个 (资产, 当天) 一个 zstd 帧, 解开就是 Order × count (见 orders/OrderFrame.hpp).
// 帧装在当天全市场的日文件里, 位置 / 条数 / price_base 记在日文件目录 (见
// orders/OrdersDay.hpp). price_base 是该资产当天全部非零价格的下界 (分), 向下
// 对齐; 订单簿用它把绝对价折进 65536 价位的直接索引数组: index = price - price_base.
// 低价股恒为 0, 只有高价股才非零. 见 LimitOrderBookDefine.hpp.

} // namespace L2
