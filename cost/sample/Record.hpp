#pragma once

// 样本记录 = 一只个股在一个连续竞价时刻 T 的盘口 (成本模型的目标); 字段表与 py/data.py 的 dtype 逐项同序
//   事前暴露不在这里: 只取实盘可得的日线 + 分钟 K (py/data.py), 逐笔只用来还原目标盘口
//   时刻 T 的簿 = 当日逐笔中时刻 ≤ T 秒的全部处理完、下一笔之前的簿 (= T 秒末的簿)
//   两侧下标 s 同 L2::OrderDirection: 0 = 买盘 (卖出吃它), 1 = 卖盘 (买入吃它)
//   吃单: 自该侧最优起逐价位吃 kWan 万元 (define/Sweep.hpp, 余额不补); 成本口径 (相对中间价 / 余额按涨跌停补) 归 Python
// 日文件 cost/data/samples/YYYYMMDD.bin = [magic][记录字节][档数][金额段数][kWan × 金额段数][条数][Record × 条数] (头全 uint32)

#include <cstdint>
#include <iterator>

inline constexpr uint32_t kSampleMagic = 0x504D5343; // 'C','S','M','P' 小端
inline constexpr int kLevels = 10;                    // 每侧落几档
inline constexpr int kWan[] = {1, 2, 3, 5, 10, 20, 30, 50, 100, 200, 500};
inline constexpr int kAmts = static_cast<int>(std::size(kWan));

// 记录标志位
enum RecordFlag : uint32_t {
  kHasBid = 1u << 0, // 买盘有挂单 (可卖)
  kHasAsk = 1u << 1, // 卖盘有挂单 (可买)
};

struct Record {
  int32_t date;   // YYYYMMDD
  uint32_t asset; // A 轴下标 (asset_axis.json 的 assets 序)
  int32_t clock;  // T: 自零点的秒
  uint32_t flags; // RecordFlag; 0 = TOB 失效 (无盘口)
  float mid;      // 中间价 (元): 两侧一档均值; 一侧空 = 另一侧一档

  float px[2][kLevels];  // 各侧由近及远的价位 (元); 缺档 = 0
  float qty[2][kLevels]; // 股
  float side_amt[2];     // 该侧全簿挂单额 (元)
  float vwap[2][kAmts];  // 吃该侧 kWan[k] 万元的成交均价 (元; 一股吃不到 = 0)
  float left[2][kAmts];  // 该侧全簿吃完仍剩的额 (元; 0 = 吃得下)
};
static_assert(sizeof(Record) % 4 == 0 && alignof(Record) == 4, "记录全 4 字节字段, 无填充");
static_assert(sizeof(Record) == 4 * (5 + 4 * kLevels + 2 + 4 * kAmts), "记录字段表与字节数不符");
