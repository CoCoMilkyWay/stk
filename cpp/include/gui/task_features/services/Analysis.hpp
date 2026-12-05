#pragma once

#include "features/MetaFlag.hpp" // fmeta::kNaNBits
#include "features/TimeIndex.hpp"
#include "math/distribution/PdfSnap.hpp"
#include "misc/exec.hpp"
#include "misc/profiler.hpp"
#include "shared/Progress.hpp"
#include "shared/ReadRequest.hpp" // ReadScope / Request / plan_segs (段序) / seg_days

#include <algorithm>
#include <atomic>
#include <bit>
#include <cassert>
#include <cstdint>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

struct SharedData;

// ============================================================================
// analysis — Features 页流式分析 (Distribution / Transform / Preview / Correlation<矩阵 / Lag / Pair>) 的公共骨架
// ============================================================================
// 各目标同一个形状 (服务 = gui/task_features/services/StreamService.hpp 的 StreamService<X>, 不派生):
//   struct X : Published {
//     static constexpr const char *kName;   worker 线程名
//     struct Spec;  Spec spec;   本次构建的输入 = 快照身份 (run 起手持锁写; UI 持锁读)
//     struct Snap;  Snap snap;   发布成品 (批末持锁 swap; UI 渲染帧内持锁只画)
//     using Req = reader::Request<Spec>;
//     static std::optional<Req> request(const SharedData &, ...);   GUI 线程: 参数快照 → 读取范围 + Spec (空 = 不提交)
//     bool run(Req, const PerLib<const FeatureRead *> &, cancel);  worker: 起手换 spec 并 publish(), 再分批构建
//     void clear();                                                 回收: 快照 / spec / Runtime 全释放, idle()
//   };
//   ReadScope 是 worker 的事 (Runtime 自持), 不进发布面; UI 要的身份 (主库 / 网格层 / 列) 都在 Spec
// 同一条流水线, 只是配置不同:  段序 (SegPlan) + 读计划 (ReadPlan) → IO + 门控 + as-of 投影 (平面, features/Storage/FeaturePlane.hpp)
//   → 相 (phase: 一次 dispatch, 返回即栅栏; 资产相 run_assets = 资产独占写) → 可合并累加器
//   (Integrity / Sketches / MeanAcc / shard, 同一组动词 add / merge_from / clear; 按写者分区: 资产独占 / 行独占 / shard + reduce_tree)
//   → 导出 staging Snap → publish_swap 短锁换新
//   - A 轴 = ReadScope::axis (主库轴; 槽位 = 主库轴下标, 查 items 经 global_ids)
//   - 网格 = 分析的行轴层 (Spec 里的 level, 盘中): 列是任意 (库, 层) 的 ColRef, 一律按 level_asof 投影到网格
//     (盘后列 L_1day 对任何网格都读前一交易日行 = 当日适用值); 段长 R = seg_rows(level) 运行时定
//   - 状态面 Published (shared/Progress.hpp): 进度原子 (UI 免锁读) + 发布快照锁;
//     run 起手 publish() (数据变了), 每批 publish(批天数), clear 末尾 idle()
// ============================================================================
namespace analysis {

// ---- 共用常量 ----
inline constexpr size_t kDaysPerBatch = 8;                                  // 段是流式维度: 首帧 = 一批的 IO + 计算
inline constexpr size_t kBatchRows = kDaysPerBatch * TRADE_MINUTES_PER_DAY; // 一批每 (资产, 列) 行预算
inline constexpr size_t kAssetBlock = 64;                                   // 资产抢块粒度
inline constexpr size_t kDrawAssets = 512;                                  // PDF 折线绘制子集 (纯 UI 顶点预算, 计算恒为全资产)
inline constexpr size_t kMinAssetSamples = 100;                             // 资产 PDF 成线的最少样本
inline constexpr size_t kAssetKllCapacity = 256;                            // 每资产 sketch (精度换内存)
inline constexpr size_t kAssetKllResolution = 128;                          // 资产 PDF 网格 (细线 128 点足够)

// 一批段数: 每 (资产, 列) ≤ kBatchRows 行 (L_sec 1 段, 其余 kDaysPerBatch 段)
inline constexpr size_t batch_segs(size_t lvl) { return std::clamp<size_t>(kBatchRows / seg_rows(lvl), 1, kDaysPerBatch); }

// ---- 值账目 (Distribution 完整性条 / Transform 链路账目 / Table 页账目列 共用) ----
struct Integrity {
  size_t n_total = 0;
  size_t n_valid = 0;
  size_t n_zero = 0;
  size_t n_nan = 0;
  size_t n_pos_inf = 0;
  size_t n_neg_inf = 0;
  // 无有效样本时恒为 ±inf: 空账目可与任意账目无条件合并 (UI 层 n_valid == 0 时显示 "--").
  // bit 模式构造 / 判定: 本头会被 fast-math TU 包含, 不能碰 numeric_limits::infinity() / isinf;
  // ±inf 的比较只发生在 precise-math TU
  float val_min = std::bit_cast<float>(0x7F800000u);
  float val_max = std::bit_cast<float>(0xFF800000u);

  // 两种格入账 (n_total 由调用方按格数记; 返回 true = 有限值, 调用方收样本):
  //   f16 平面格: 哨兵口径见 features/Storage/FeaturePlane.hpp, 门控不过 / NaN / ±inf 按位分账
  //   float 链末值: NaN (缺 / 预热 / 常数槽) 不分账, ±inf 分账
  bool add(_Float16 x) {
    const uint16_t u = std::bit_cast<uint16_t>(x);
    if ((u & 0x7C00u) != 0x7C00u)
      return add_finite(static_cast<float>(x));
    if ((u & 0x03FFu) == 0)
      ++((u >> 15) ? n_neg_inf : n_pos_inf);
    else
      n_nan += (u == fmeta::kNaNBits);
    return false;
  }
  bool add(float v) {
    const uint32_t u = std::bit_cast<uint32_t>(v);
    if ((u & 0x7F800000u) != 0x7F800000u)
      return add_finite(v);
    if ((u & 0x007FFFFFu) == 0)
      ++((u >> 31) ? n_neg_inf : n_pos_inf);
    return false;
  }
  void merge_from(const Integrity &o) {
    n_total += o.n_total;
    n_valid += o.n_valid;
    n_zero += o.n_zero;
    n_nan += o.n_nan;
    n_pos_inf += o.n_pos_inf;
    n_neg_inf += o.n_neg_inf;
    val_min = std::min(val_min, o.val_min);
    val_max = std::max(val_max, o.val_max);
  }
  void clear() { *this = Integrity{}; }

  // 门控不过的格子 (ts_valid 按 valid_type 判否): 两个账目源 (Preview / Distribution) 都只把门控过的格子分到
  // valid / nan / ±inf, 其余即门控不过, 推导得出不另设计数器. 特征应稠密: 这一项比 nan 更要紧
  size_t n_invalid() const {
    assert(n_total >= n_valid + n_nan + n_pos_inf + n_neg_inf);
    return n_total - n_valid - n_nan - n_pos_inf - n_neg_inf;
  }
  float valid_pct() const { return n_total > 0 ? 100.0f * n_valid / n_total : 0.0f; }
  float invalid_pct() const { return n_total > 0 ? 100.0f * n_invalid() / n_total : 0.0f; }
  float zero_pct() const { return n_valid > 0 ? 100.0f * n_zero / n_valid : 0.0f; }
  float nan_pct() const { return n_total > 0 ? 100.0f * n_nan / n_total : 0.0f; }
  float inf_pct() const { return n_total > 0 ? 100.0f * (n_pos_inf + n_neg_inf) / n_total : 0.0f; }

private:
  bool add_finite(float v) {
    ++n_valid;
    n_zero += (v == 0.0f);
    val_min = std::min(val_min, v);
    val_max = std::max(val_max, v);
    return true;
  }
};

using AssetPdf = PdfSnap<kAssetKllResolution>;

// 每资产一条线 (槽位 == 池轴下标): asset = 全局轴下标 (UI 查 items), draw = PDF 折线绘制子集
struct AssetLine : AssetPdf {
  uint32_t asset = 0;
  uint8_t draw = 0;
};
// 池轴变了 (槽位含义已变) 才重建, 返回是否重建 (与 lines 同轴的槽表随之重建); 贴 asset (全局轴下标) + 固定种子洗牌
// 取前 kDrawAssets 个为绘制子集 (无偏随机, 画面统计形态与全量等价). 展示字段不清: 旧图留住, 首批发布整体覆盖
template <class Line>
bool init_lines(std::vector<Line> &lines, const std::vector<uint32_t> &global_ids) {
  const bool rebuilt = !std::ranges::equal(lines, global_ids, {}, &Line::asset);
  if (rebuilt)
    lines.assign(global_ids.size(), Line{});
  for (size_t a = 0; a < lines.size(); ++a) {
    lines[a].asset = global_ids[a];
    lines[a].draw = 0;
  }
  const std::vector<uint32_t> order = reader::shuffled_order(lines.size());
  for (size_t i = 0; i < std::min(kDrawAssets, order.size()); ++i)
    lines[order[i]].draw = 1;
  return rebuilt;
}

// ---- 批内并行 (misc/exec.hpp): 构建 = 一串相, 每相一次 dispatch (返回即栅栏), 相间代码单线程 ----
// 执行器常驻 Runtime (misc::exec::ensure, 跨构建存活, worker 线程自当 tid 0)
// 池线程数: 硬件并发, 按一相最多任务数封顶 (多出的线程每相都空转)
inline size_t threads_for(size_t max_tasks) { return static_cast<size_t>(misc::exec::fit(max_tasks)); }
// 一相: n 个任务 fn(i, tid); 取消后剩余任务空转
template <class Fn>
void run_phase(misc::exec::ForkJoin &ex, size_t n, const std::atomic<bool> &cancel, Fn &&fn) {
  ex.tasks(static_cast<int>(n), [&](int i, int tid) {
    if (!cancel.load(std::memory_order_relaxed))
      fn(static_cast<size_t>(i), static_cast<size_t>(tid));
  });
}
// 资产相: kAssetBlock 个资产一任务, 块内逐资产 fn(a, tid) (a = 池轴下标; 每资产单线程 → 资产槽免锁免归约)
inline size_t n_asset_blocks(size_t A) { return (A + kAssetBlock - 1) / kAssetBlock; }
inline size_t asset_threads(size_t A) { return threads_for(n_asset_blocks(A)); }
template <class Fn>
void run_assets(misc::exec::ForkJoin &ex, size_t A, const std::atomic<bool> &cancel, Fn &&fn) {
  run_phase(ex, n_asset_blocks(A), cancel, [&](size_t blk, size_t tid) {
    TraceN("AssetBlock");
    for (size_t a = blk * kAssetBlock, a1 = std::min(a + kAssetBlock, A); a < a1; ++a)
      fn(a, tid);
  });
}
// shard (每 tid 一份累加器, 与累加器同动词 merge_from / clear) 两两并行归约到 shards[0] (log2 步, 每步一次 dispatch):
// shards[0] = 全程累加器 (不清), 其余清零
template <class Shard>
void reduce_tree(misc::exec::ForkJoin &ex, std::vector<Shard> &shards) {
  const size_t n = shards.size();
  for (size_t step = 1; step < n; step <<= 1) {
    const size_t pairs = (n - step + 2 * step - 1) / (2 * step); // dst = 0, 2·step, 4·step, … 且 dst + step < n
    ex.tasks(static_cast<int>(pairs), [&](int k, int) {
      TraceN("Reduce");
      Shard &dst = shards[2 * step * static_cast<size_t>(k)];
      Shard &src = shards[2 * step * static_cast<size_t>(k) + step];
      dst.merge_from(src);
      src.clear();
    });
  }
}

// ---- 批 IO / 批末发布 (Stream::run 的 load / publish 两端) ----
// 批 [b0, b0 + bd) 的段装载 (预读线程或本线程跑; 只写传入的平面)
template <class Plane>
auto seg_loader(const Readers &rd, const ReadPlan &rp, const SegPlan &sp, const std::atomic<bool> &cancel) {
  return [&rd, &rp, &sp, &cancel](size_t b0, size_t bd) {
    return [&rd, &rp, &sp, &cancel, b0, bd](Plane &pl, misc::exec::ForkJoin &io, std::vector<IoSlot> &slots) {
      pl.load_batch(io, slots, rd, rp, sp, b0, bd, cancel);
    };
  };
}
// staging 与快照短锁整体互换 (中间没有空态; 换回来的上一份下批整体覆写), in_lock() 在同一锁内补写; 再推进度 n
template <class Snap, class Fn>
void publish_swap(Published &p, Snap &snap, Snap &staging, size_t n, Fn &&in_lock) {
  TraceN("Publish");
  {
    std::lock_guard<std::mutex> lock(p.mutex);
    std::swap(snap, staging);
    in_lock();
  }
  p.publish(n);
}
template <class Snap>
void publish_swap(Published &p, Snap &snap, Snap &staging, size_t n) {
  publish_swap(p, snap, staging, n, [] {});
}

// ---- 共用累加器 (add / merge_from / clear; 导出 fill) ----

// [n] 个同档 sketch: 资产槽 (Distribution / Transform 每资产一个, 资产独占) / 聚合槽 (月 / 星期 / 日内, shard 归约) 同一件
struct Sketches {
  std::vector<KLLcache> kll;

  // 幂等: 槽数对得上就只 clear (保留 buffer 容量), 对不上才重建
  void prepare(size_t n, size_t capacity, size_t resolution) {
    if (kll.size() == n)
      return clear();
    kll.clear();
    kll.reserve(n);
    for (size_t i = 0; i < n; ++i)
      kll.emplace_back(capacity, resolution);
  }
  const KLLcache &operator[](size_t i) const { return kll[i]; }
  const KLLcache &add(size_t i, const float *x, size_t n) {
    if (n > 0)
      kll[i].addBatch(x, n);
    return kll[i];
  }
  void merge_from(const Sketches &o) {
    assert(kll.size() == o.kll.size());
    for (size_t i = 0; i < kll.size(); ++i)
      kll[i].mergeWith(o.kll[i]);
  }
  void clear() {
    for (KLLcache &k : kll)
      k.clear();
  }
  template <size_t Res>
  void fill(std::vector<PdfSnap<Res>> &out, size_t min_samples) const {
    out.resize(kll.size());
    for (size_t i = 0; i < kll.size(); ++i)
      out[i].fill(kll[i], min_samples);
  }
};

// N 维逐票算术平均 (一票 = 一条 N 维向量: Transform 单段谱 / ACF / PACF, 每 (资产, 段) 一票); N 由 prepare 定
struct MeanAcc {
  std::vector<double> sum;
  uint64_t n = 0;

  void prepare(size_t N) {
    sum.assign(N, 0.0);
    n = 0;
  }
  size_t size() const { return sum.size(); }
  template <class T>
  void add(const T *x) {
    for (size_t k = 0; k < sum.size(); ++k)
      sum[k] += x[k];
    ++n;
  }
  void merge_from(const MeanAcc &o) {
    assert(sum.size() == o.sum.size());
    for (size_t k = 0; k < sum.size(); ++k)
      sum[k] += o.sum[k];
    n += o.n;
  }
  void clear() {
    std::fill(sum.begin(), sum.end(), 0.0);
    n = 0;
  }
  // 无票 → 全 0
  void fill(float *out) const {
    for (size_t k = 0; k < sum.size(); ++k)
      out[k] = n > 0 ? static_cast<float>(sum[k] / static_cast<double>(n)) : 0.0f;
  }
};

} // namespace analysis
