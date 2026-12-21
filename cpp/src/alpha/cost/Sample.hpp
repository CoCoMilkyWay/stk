#pragma once

// ============================================================================
// 成本模型的目标样本: 逐笔重放订单簿 (features/lob/book/Replay.hpp), 在连续竞价时刻网格上取两侧挂单 (walk_sides), 逐金额吃单 (rule/Sweep.hpp, 余额不补)
// ============================================================================
//   日 = 本地 orders 日按种子洗牌取前 kSampleDays 个; 个股 = 当日有帧的资产按 (种子, 日) 洗牌取前 kSampleStocks 只;
//   时刻 = [09:30, 11:30) ∪ [13:00, 14:57) 每 kSampleStep 秒一点, 起点相位按 (种子, 日, 资产) 随机
//   时刻 T 的簿 = 当日逐笔中时刻 ≤ T 秒的全部处理完、下一笔之前的簿 (= T 秒末的簿)
//   缓存 output/run/alpha/cost/YYYYMMDD.bin (disk::RunCostSample) = disk/Snap.hpp 快照件: 头 (源 orders 日文件指纹 / magic / 记录字节 / 金额网格) + Rec 序列;
//   头不符 (源重编过 / 记录或网格改过) / 不完整 = 重采; 不在所选日的件删掉
// ============================================================================

#include "alpha/cost/Model.hpp"
#include "base/Date.hpp"

#include <cstdint>
#include <memory>
#include <span>
#include <vector>

namespace base::exec {
class ForkJoin;
}

namespace alpha::cost {

inline constexpr int kSampleDays = 60;
inline constexpr int kSampleStocks = 300;
inline constexpr int kSampleStep = 60; // 秒
inline constexpr uint64_t kSeed = 1;

enum RecFlag : uint32_t {
  kHasBid = 1u << 0, // 买盘有挂单 (可卖)
  kHasAsk = 1u << 1, // 卖盘有挂单 (可买)
};

// 一只个股在一个连续竞价时刻 T 的盘口; 两侧下标同 Fee.hpp Side (kBuy = 吃卖盘, kSell = 吃买盘)
struct Rec {
  base::Ymd date;
  uint32_t asset; // 全局 id (asset_axis 下标)
  int32_t clock;  // T: 自零点的秒
  uint32_t flags; // RecFlag; 0 = TOB 失效 (无盘口)
  float mid;      // 两侧一档均值; 一侧空 = 另一侧一档
  float bid1, ask1;
  float vwap[rule::kSideCount][kAmounts]; // 吃该侧 kWan[k] 万元的成交均价 (元; 一股吃不到 = 0)
  float left[rule::kSideCount][kAmounts]; // 该侧全簿吃完仍剩的额 (元; 0 = 吃得下)
};
static_assert(sizeof(Rec) == 4 * (7 + 4 * kAmounts), "记录全 4 字节字段, 无填充");

std::vector<base::Ymd> sample_days(); // 升序

// 删掉缓存里不在 keep 的日
void drop_stale(std::span<const base::Ymd> keep);

// 一次训练的采样器: 工作区 (每线程一个订单簿) 首次真要还原时才建, 随对象释放
class Sampler {
public:
  Sampler();
  ~Sampler();
  // d 日的样本: 缓存件合式 → 读回; 否则逐笔还原 (切资产并行) 后落盘
  std::vector<Rec> day(base::Ymd d);
  struct Lane; // 每线程工作区 (定义在 .cpp)

private:
  std::unique_ptr<base::exec::ForkJoin> ex_;
  std::vector<std::unique_ptr<Lane>> lanes_;
};

} // namespace alpha::cost
