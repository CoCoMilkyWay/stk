#pragma once

#include "features/schema/TimeIndex.hpp"
#include "features/store/read/Request.hpp" // ReadScope / Request / plan_segs (段序) / seg_days
#include "lib/math/distribution/PdfSnap.hpp"

#include <cstdint>

namespace state {
struct SharedData;
}

// ============================================================================
// analysis — Features 页流式分析 (Distribution / Transform / Preview / Correlation<矩阵 / Lag / Pair>) 的公共骨架
// ============================================================================
// 各目标同一个形状 (服务 = features/app/service/StreamService.hpp 的 StreamService<X>, 不派生):
//   struct X : Published {
//     static constexpr const char *kName;   worker 线程名
//     struct Spec;  Spec spec;   本次构建的输入 = 快照身份 (run 起手持锁写; UI 持锁读)
//     struct Snap;  Snap snap;   发布成品 (批末持锁 swap; UI 渲染帧内持锁只画)
//     using Req = store::Request<Spec>;
//     static std::optional<Req> request(const SharedData &, ...);   GUI 线程: 参数快照 → 读取范围 + Spec (空 = 不提交)
//     bool run(Req, const PerLib<const store::Reader *> &, cancel);  worker: 起手换 spec 并 publish(), 再分批构建
//     void clear();                                                 回收: 快照 / spec / Runtime 全释放, idle()
//   };
//   ReadScope 随请求交 worker，不进发布面; UI 要的身份 (主库 / 网格层 / 列) 都在 Spec
// 同一条流水线, 只是配置不同:  段序 (SegPlan) + 读计划 (ReadPlan) → IO + 门控 + as-of 投影 (平面, features/store/read/Plane.hpp)
//   → 相 (phase: 一次 dispatch, 返回即栅栏; 资产相 run_assets = 资产独占写) → 可合并累加器
//   (Integrity (features/schema/Integrity.hpp) / Sketches / MeanAcc / shard, 同一组动词 add / merge_from / clear; 按写者分区: 资产独占 / 行独占 / shard + reduce_tree)
//   → 导出 staging Snap → publish_swap 短锁换新
//   - A 轴 = ReadScope::axis (主库轴; 槽位 = 主库轴下标, 查 items 经 global_ids)
//   - 网格 = 分析的行轴层 (Spec 里的 level, 盘中): 列是任意 (库, 层) 的 ColRef, 一律按 level_asof 投影到网格
//     (盘后列 L_1day 对任何网格都读前一交易日行 = 当日适用值); 段长 R = seg_rows(level) 运行时定
//   - 状态面 Published (lib/base/thread/Progress.hpp): 进度原子 (UI 免锁读) + 发布快照锁;
//     run 起手 publish() (数据变了), 每批 publish(批天数), clear 末尾 idle()
// ============================================================================
namespace features::app::analysis {

inline constexpr size_t kMinAssetSamples = 100;                           // 资产 PDF 成线的最少样本
inline constexpr size_t kAssetKllResolution = 128;                        // 资产 PDF 网格 (细线 128 点足够)

using AssetPdf = math::distribution::PdfSnap<kAssetKllResolution>;

// 每资产一条线 (槽位 == 池轴下标): asset = 全局轴下标 (UI 查 items), draw = PDF 折线绘制子集
struct AssetLine : AssetPdf {
  uint32_t asset = 0;
  uint8_t draw = 0;
};

} // namespace features::app::analysis
