#pragma once

#include "base/Date.hpp"
#include "features/store/FeatureLevels.hpp" // PerTier / ALL_TIERS
#include "features/store/FeatureLib.hpp"
#include "features/store/FeatureSnap.hpp"

#include <atomic>
#include <cassert>
#include <functional>
#include <vector>

namespace data::asset {
struct Asset;
struct AssetInfo;
} // namespace data::asset
class ComputeBoard;
namespace fund {
class Panel;
}
namespace pool {
class Panel;
}

// ============================================================================
// 特征管线入口 (两档同一骨架 pipeline<T>, 定义见 Pipeline.hpp, 经档入口表 TierOps 调): ComputeService 备好共享前置
// (日期轴 / 写读库 / 基本面面板 / 池面板 / 清库 / 日志) 后调用, 返回 = 未取消. on_io(n) = 已落盘天数 (协调线程每 100ms 调, 进度面镜像);
// board = 本轮进度面: 管线走源 → 日环 → 尾窗 → 快照读 → 计算 → 快照写各步, 计算步内的实况由采样线程发布 (见 Dashboard.hpp)
// 跑完 (未取消) 即落本库续算点 (末日 = dates.back(), 见 FeatureSnap.hpp); tail > 0 = 续算, 从 dates[tail − 1] 的续算点接着算
// ============================================================================
// 源的上下文 (数据层产物, ComputeService 从进程态取): 资产表 (Lob 逐笔帧目录 / 回测日历) · 资产元数据 (Bar 交易日历 / 源末日) · 回测日历起点
struct SourceCtx {
  const data::asset::Asset &asset;
  const data::asset::AssetInfo &asset_info;
  base::Ymd start_date;
};

struct PipelineArgs {
  const SourceCtx &src;
  const PerTier<FeatureLib> &libs; // 本库 + 同池 CS 旁读档的库 (余档空), 见 StageCtx
  const fund::Panel &fund;         // 日频 PIT 基本面 (全市场, 库日期轴), TS worker 只读共享
  const pool::Panel &members;      // 本库逐日成员 (轴 = 本库 A 轴, 日期轴同 dates), CS worker 只读共享 → CoreCs 的 cs_valid
  const std::vector<base::Ymd> &dates;
  size_t tail;  // 尾窗日数, 见 StageCtx
  int pf_cores; // 预取核数 (按日轮转, 见 StageLayout)
  int cs_cores; // 截面核数
  int io_cores; // 落盘核数
  const std::atomic<bool> &cancel;
  std::function<void(size_t)> on_io;
  ComputeBoard &board;
};

// ============================================================================
// 档入口表: 档 TU 各定义一份 <ns>_ops (= tier_ops_of<ns::Tier>(), 见 Pipeline.hpp), 按运行时档号取 (tier_ops);
// 调用方 (ComputeService / 库表) 不碰档类型与字段表
// ============================================================================
struct TierOps {
  const char *unit;                                          // 时序工作量单位 (TierFeed::kUnit)
  size_t pend_days;                                          // 悬挂日数 = 续算尾窗上限 (CoreTs::kHeldDays: Bar = kPendDays, Lob = 1)
  std::vector<base::Ymd> (*source_dates)(const SourceCtx &); // 源日历: 本档原始数据现在能服务的交易日 (TierFeed::source_dates)
  SnapHeader (*snap_header)(const FeatureLib &, base::Ymd);  // 续算点头: 库截到某日可续算的全部前提 (见 FeatureSnap.hpp)
  bool (*pipeline)(const PipelineArgs &);                    // 管线, 返回 = 未取消
};
#define TIER_OPS_DECL(T, ns) extern const TierOps ns##_ops;
ALL_TIERS(TIER_OPS_DECL)
#undef TIER_OPS_DECL
inline const TierOps &tier_ops(TierId t) {
#define TIER_OPS_ONE(T, ns) \
  if (t == TierId::T)       \
    return ns##_ops;
  ALL_TIERS(TIER_OPS_ONE)
#undef TIER_OPS_ONE
  assert(false && "tier_ops: 未知档");
  __builtin_unreachable();
}

// 可续算: 库清单末日的续算点在, 且对得上清单轴 + 当前状态指纹 (见 FeatureSnap.hpp); 随轴库另须清单轴 ⊆ 同池定轴库清单轴; 否则只能全量.
// 续算 ≡ 同清单全量 (逐位一致): 轴随清单冻结 (轴外见 FeatureLib::outside), 日频面板按库首日起建, 尾窗日标签此轮结清后重落盘.
// 回测续算 (ComputeService lib_run) 与实盘接回 (features/live/LiveBar.hpp) 同一判据
inline bool resumable(const FeatureLib &lib) {
  if (!lib.ready())
    return false;
  if (axis_lib(lib.id) != lib.id && !axis_within(lib.axis, load_lib(axis_lib(lib.id)).axis))
    return false;
  return FeatureSnap::head(lib_snap_file(lib.id)) == tier_ops(lib.tier()).snap_header(lib, lib.dates.back());
}
