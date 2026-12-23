#pragma once

#include "features/app/analysis/Analysis.hpp"
#include "features/engine/schema/Integrity.hpp"
#include "features/engine/schema/TimeIndex.hpp"
#include "features/engine/store/read/Request.hpp"
#include "lib/base/thread/Progress.hpp"

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace features::store {
class Reader;
}

namespace features::app {

// ============================================================================
// Distribution Analysis (KLL-based, 分批流式; 公共骨架见 features/app/analysis/Analysis.hpp)
// ============================================================================
// 天是流式维度: 每批 kDaysPerBatch 个抽样天, 批内扫全部资产, 全部视图逐批收敛.
// 首帧 = 第一批的 IO + 扫描 (几十 ms), 与总区间长度无关 —— 列存按天分文件,
// 任何"某资产的完整历史"都要等全量 IO, 所以终态式发布与快速首帧不可兼得,
// 这里选收敛式: 视图从第一批起就是全市场全时段的完整图景, 只是精度逐批收紧.
//
// 发布协议 (单调收敛, UI 画已发布快照; 与 Transform 同一 flow):
//
//   worker (StreamService 单线程编排; run 用 Runtime 常驻 ForkJoin, 每相一次 dispatch, 返回即栅栏):
//     段序 = 洗牌 (plan_segs Shuffle, 总样本预算截断): 首批即覆盖全区间
//     for 每批 batch_segs 个抽样段:
//       IO (后台预读, 与上一批扫描并发): 单段一任务 → 资产主序批平面 [A][批段][行] (TsPlane, 与 Transform 共用:
//                   f16; 门控不过 / 真 NaN 折成两种哨兵, 扫描按位分账)
//       Phase 扫描: 资产相 (analysis::run_assets), 全在锁外:
//                   每个资产: integrity 账目 + stride 抽样喂聚合槽私有副本 (shard)
//                   + 全量样本 → 该资产私有 sketch → 顺手导出整条 AssetLine (PDF/矩) 到 staging.
//                   活跃资产一视同仁 —— 每批覆盖 池轴 × 批内天, 收敛维度只有天,
//                   跑完即 池轴 × 全区间的终态 (UI 只画其中固定随机子集的折线)
//       ── 栅栏 ──
//       Phase 归约: shard 两两并行归约 (log2 步, analysis::reduce_tree) → shard 0 = 全程累加器 (全程锁外)
//       ── 栅栏 ──
//       Phase W2:   参考 = 累加器全局分位 (本批末); 资产相每资产 sketch 对参考出 W2
//       ── 栅栏 ── 批末 (单线程): 累加器导出 PdfSnap 成品 (锁外) → 短锁 swap 发布 + 进度 + epoch
//
//   A 轴 = 池轴 (与特征库文件列序一致, 见 PoolAxis) ——
//     平面 / lines / sketch 都只有池轴大小, 每个槽都是活跃资产, 不存在空列.
//     槽位 = 池轴下标; AssetLine.asset 存全局轴下标 (UI 查 items/行业用).
//
//   UI (每帧): 持 mutex 渲染; 全部视图消费 PdfSnap 快照, 零计算零重建只画
//     (增量收敛每批都作废 sketch 缓存, 拉模式会让 UI 每帧重建几百条 — 故推模式).
//   四个维度对仗: 月度漂移 / 周内偏移 / 日内偏移 (agg[kMonth / kWeekday / kTod]) / 资产截面 (lines),
//     UI 一条通用焦点滑条按选中维度切换 (焦点槽 = 高亮 + 详情).
//   重算: run 起手不清展示字段 (旧图留住), 首批 publish 整体覆盖 —— 与 Transform 同一约定.
//   生命周期: 进 Features 任务且输入就绪 → 起 worker; 选中特征/层变了 → 新请求取消在跑重算;
//             切走 Tab → 只中断, 内存与 worker 保留; 切回 Tab → 自动重算; 切出 Features 任务 → clear() 整体释放.
// ============================================================================

inline constexpr size_t kMinSamples = 1000; // 全局 sketch 达到此样本数才作 W2 参考
inline constexpr int kW2Deciles = 19;       // W2 用的分位点: 5%, 10%, ..., 95%

// 总样本预算: 超出则洗牌后截断天数 (洗牌不锁星期). 分批后平面只存一批,
// 内存不约束天数 —— 这个预算只是总扫描/IO 时长的旋钮, 5 年 × 5000 资产在预算内全量.
inline constexpr size_t kMaxTotalSamples = size_t(2) << 30;

// 日内桶: 按时钟 10 分钟对齐 (09:15-09:19 单独一桶 = 集合竞价; 午休不跨桶), 共 kTodBins 个.
// 桶键 = 时钟分钟 / 10, 上下午各自连续编号 → 槽位紧凑无空洞.
inline constexpr size_t kTodBinMinutes = 10;
constexpr size_t tod_bin_of(size_t t_min) {
  const size_t key = static_cast<size_t>(L_1min_to_clock(t_min) / 60) / kTodBinMinutes;
  constexpr size_t key_am0 = rule::aclock::kOpenCall / 60 / kTodBinMinutes;
  constexpr size_t n_am = (rule::aclock::kAmClose / 60 - 1) / kTodBinMinutes - key_am0 + 1;
  constexpr size_t key_pm0 = rule::aclock::kPmOpen / 60 / kTodBinMinutes;
  return t_min < kMorningMinutes ? key - key_am0 : n_am + key - key_pm0;
}
inline constexpr size_t kTodBins = tod_bin_of(kTradeMinutesPerDay - 1) + 1;
static_assert(tod_bin_of(0) == 0 && tod_bin_of(kMorningMinutes) == tod_bin_of(kMorningMinutes - 1) + 1);
// 桶首分钟 (L_1min 下标) → UI 标签 "HH:MM"
constexpr std::array<uint16_t, kTodBins> make_tod_bin_start() {
  std::array<uint16_t, kTodBins> s{};
  for (size_t t_min = kTradeMinutesPerDay; t_min-- > 0;)
    s[tod_bin_of(t_min)] = static_cast<uint16_t>(t_min);
  return s;
}
inline constexpr auto kTodBinStart = make_tod_bin_start();
// 任意层行 → 日内桶 (行末秒所在分钟的桶; L_1day 收盘一行 → 末桶)
constexpr size_t tod_bin_of_row(size_t level, size_t t) { return tod_bin_of(L_sec_to_L_1min(level_end_sec(level, t) - 1)); }

// 聚合槽 (月/星期/日内/全局) 的目标样本量. KLL 的分位误差 ε≈1/k 只由容量决定, 与样本数
// 无关 —— 5 年全市场灌进去的几亿样本, 最终也只存下 k·log2(n/k) ≈ 1 万个点, 早已饱和.
// 所以按总量自适应 stride 抽到这个量级即可, 图上看不出差别. 每资产的资产槽仍吃全量.
inline constexpr size_t kAggTargetSamples = size_t(32) << 20; // 32M

struct Distribution : base::Published {
  static constexpr const char *kName = "DistributionWorker";

  // 聚合维 (与资产截面并列的三维; 槽表 agg[维][槽])
  enum AggDim : size_t { kMonth = 0,
                         kWeekday,
                         kTod,
                         kAggDims };
  // 各维槽数: 月 = scope 月份表 / 星期 7 / 日内 kTodBins 桶
  static size_t agg_slots(size_t dim, size_t n_months) {
    constexpr size_t kFixed[kAggDims] = {0, 7, kTodBins};
    return dim == kMonth ? n_months : kFixed[dim];
  }

  // 每资产一条线 (槽位 == 池轴下标) + 相对全局分位的 W2 偏移
  struct AssetLine : analysis::AssetLine {
    float w2 = -1.0f; // 均值校准 W2, 相对本批末的全局分位 (逐批收敛); < 0 = 参考未就绪 / 资产无线
  };

  struct Spec {
    store::ReadPlan plan; // 单列, 网格 = 该列自己的层 (日内桶按行末秒归桶, L_1day 段 = 连续日)
  };
  // 发布快照 (worker 批末短锁 swap; UI 持锁只画)
  struct Snap {
    std::vector<base::Ym> month_keys;                                  // [n_months] 月键 (= scope 月份表, run 起手定)
    std::array<std::vector<math::distribution::AggPdf>, kAggDims> agg; // [维][agg_slots] 月度漂移 / 周内偏移 / 日内 10 分钟桶
    math::distribution::AggPdf global;                                 // 全区间
    std::vector<AssetLine> lines;                                      // [A_sub] 槽位 == 池轴下标, .asset = 全局轴下标
    Integrity integrity;                                               // 全区间
    // 聚合槽抽样 stride (1 = 全量). 聚合维 / 全局的 n 是抽样后的数, 资产线恒为全量
    size_t agg_stride = 1;
  };
  using Req = store::Request<Spec>;
  Spec spec;
  Snap snap;

  Distribution();
  ~Distribution();

  // GUI 线程: 选中特征列 (+ ts_valid 门控列, 按特征 valid_type); 无选中 / 库集未建 → 空
  static std::optional<Req> request(const ColRef *feature);
  // 起手换 spec 并发布 (展示字段不清, 池轴 / 月份表变了才重建槽表), 再全区间分批流式 (每批 IO → 扫描 → 归约 → W2 → 发布);
  // 被取消返回 false
  bool run(Req req, const PerLib<const store::Reader *> &fr, const std::atomic<bool> &cancel);
  void clear();

private:
  struct Runtime; // worker 私有 (资产扫描 / staging / shard), 定义在 Distribution.cpp
  std::unique_ptr<Runtime> rt_;
};

} // namespace features::app
