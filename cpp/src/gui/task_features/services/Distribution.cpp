#include "gui/task_features/services/Distribution.hpp"
#include "features/Storage/FeaturePlane.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "misc/profiler.hpp"

#include <cmath>

namespace GUI::Features {

using namespace analysis;
using namespace reader;

namespace {

// ============================================================================
// W2 偏移: 均值校准的 Wasserstein-L2 偏移距离, 相对本批末的全局分位参考 —— 随批次推进逐批收敛, UI 只消费成品.
// ============================================================================

struct W2Ref {
  std::array<float, kW2Deciles> q{};
  float mean = 0.0f;
  bool valid = false;
};

// 分位查询: exportICDF 的 u 网格等距 → 直接定址 + 线性插值 (免二分)
float quantile_at(const KLLcache::LinePtr &icdf, double q) {
  assert(icdf.n >= 2);
  const double u0 = icdf.x[0], u1 = icdf.x[icdf.n - 1];
  if (q <= u0)
    return icdf.y[0];
  if (q >= u1)
    return icdf.y[icdf.n - 1];
  const double f = (q - u0) / (u1 - u0) * static_cast<double>(icdf.n - 1);
  const size_t lo = static_cast<size_t>(f);
  const double t = f - static_cast<double>(lo);
  return static_cast<float>(icdf.y[lo] + t * (icdf.y[lo + 1] - icdf.y[lo]));
}

// 全局样本够 kMinSamples 才作参考
W2Ref w2_ref_of(const KLLcache &global) {
  W2Ref ref;
  if (global.totalCount() < kMinSamples)
    return ref;
  const auto icdf = global.exportICDF();
  for (int d = 0; d < kW2Deciles; ++d)
    ref.q[d] = quantile_at(icdf, 0.05 * (d + 1));
  ref.mean = static_cast<float>(global.mean());
  ref.valid = true;
  return ref;
}

float compute_w2(const KLLcache::LinePtr &icdf, float mean, const W2Ref &ref) {
  const float shift = mean - ref.mean;
  float sum_sq = 0.0f;
  for (int d = 0; d < kW2Deciles; ++d) {
    const float qi = quantile_at(icdf, 0.05 * (d + 1));
    const float diff = (qi - shift) - ref.q[d];
    sum_sq += diff * diff;
  }
  return std::sqrt(sum_sq / kW2Deciles);
}

// 聚合槽成线的最少样本 (小面板, 有形即画)
constexpr size_t kMinAggSamples = 10;

} // namespace

// ============================================================================
// Runtime: worker 私有状态 (UI 不看)
// ============================================================================

struct Distribution::Runtime {
  struct DayGroup {
    uint32_t begin, end;
    uint16_t month;
    uint8_t weekday;
  }; // shard.agg_samples 按天切片 → agg[kMonth / kWeekday]
  struct TodRun {
    uint32_t begin, end;
    uint8_t bin;
  }; // 同日内桶连续段 → agg[kTod]

  // 每线程私有: 扫描缓冲 + 聚合槽副本. 重活全在锁外做完; 批末两两归约到 shard 0.
  // shard 0 的聚合槽即全程累加器 (归约后不清), 其余 shard 每批归约后清零.
  struct Shard {
    std::vector<float> samples;     // 扫描相: 单资产本批全量样本 → 该资产 sketch
    std::vector<float> agg_samples; // 扫描相: stride 抽样样本 → 聚合槽 (下面两表索引它)
    std::vector<DayGroup> day_groups;
    std::vector<TodRun> tod_runs;
    std::array<Sketches, kAggDims> agg; // [维][agg_slots]
    KLLcache global{kAggKllCapacity, kAggKllResolution};
    Integrity integrity;

    void merge_from(const Shard &o) {
      for (size_t d = 0; d < kAggDims; ++d)
        agg[d].merge_from(o.agg[d]);
      global.mergeWith(o.global);
      integrity.merge_from(o.integrity);
    }
    void clear() {
      for (Sketches &s : agg)
        s.clear();
      global.clear();
      integrity.clear();
    }
  };

  ReadScope scope;           // 本次读取范围 (run 起手换入)
  Stream<TsPlane> stream;    // [A][批段][行] 资产主序批平面 ×2 (f16) + io 池
  Sketches assets;           // [A] 每资产累积 sketch
  Snap pub;                  // 发布 staging (资产相各写各资产线, 批末导出聚合槽; 短锁与 snap swap)
  std::vector<Shard> shards; // [n_threads] 按 tid
  std::unique_ptr<misc::exec::ForkJoin> ex;

  // 容量准备 (幂等, 尺寸对得上零分配), 返回计算执行器
  misc::exec::ForkJoin &prepare(const ReadPlan &plan, size_t agg_stride) {
    TraceN("DistributionPrepare"); // 首帧账目: 批平面 + 全资产 sketch + n_threads × 聚合 sketch
    const size_t A = scope.axis.size(), n_threads = asset_threads(A);
    const size_t bs = batch_segs(plan.level), days = bs * seg_days(plan.level);
    const size_t asset_stride = bs * seg_rows(plan.level);
    stream.prepare(threads_for(bs), plan, scope.sizes(), SIZE_MAX);
    for (TsPlane &p : stream.buf)
      p.prepare(A, plan.level, bs, 1);
    assets.prepare(A, kAssetKllCapacity, kAssetKllResolution);
    shards.resize(n_threads);
    for (Shard &sh : shards) {
      sh.samples.reserve(asset_stride);
      sh.agg_samples.reserve(asset_stride / agg_stride + 1);
      sh.day_groups.reserve(days);
      sh.tod_runs.reserve(days * kTodBins); // 每天最多 kTodBins 段
      for (size_t d = 0; d < kAggDims; ++d)
        sh.agg[d].prepare(agg_slots(d, scope.months.size()), kAggKllCapacity, kAggKllResolution);
      sh.global.clear();
      sh.integrity.clear();
    }
    return misc::exec::ensure(ex, static_cast<int>(n_threads));
  }
};

Distribution::Distribution() = default;
Distribution::~Distribution() = default;

// ============================================================================
// Run (起手换 spec 并发布; 分批流式: 每批 IO → 扫描 → 归约 → W2 → 发布, 首帧与总区间长度无关)
// ============================================================================

bool Distribution::run(Req req, const PerLib<const FeatureRead *> &fr, const std::atomic<bool> &cancel) {
  TraceN("Distribution");
  assert(req.spec.plan.n() == 1 && req.spec.plan.level == req.spec.plan.cols[0].level && "Distribution 只接受单列, 网格 = 列自己的层");
  check_axis(req.scope.axis.ids);
  if (!rt_)
    rt_ = std::make_unique<Runtime>();
  Runtime &rt = *rt_;
  rt.scope = std::move(req.scope);
  const ReadScope &scope = rt.scope;
  const size_t A = scope.axis.size(); // A 轴 = 池轴 (扫描 / 抽样预算 / 分母全按它)
  {
    // 展示字段一律不清: 旧图留住, 首批 publish 整体覆盖. 池 / 区间变了 (槽位含义已变) 才重建
    std::lock_guard<std::mutex> lock(mutex);
    spec = std::move(req.spec);
    init_lines(snap.lines, scope.axis.ids);
    if (snap.month_keys != scope.months) {
      snap.month_keys = scope.months;
      snap.agg[kMonth].assign(scope.months.size(), AggPdf{});
    }
    for (size_t d = kWeekday; d < kAggDims; ++d)
      snap.agg[d].resize(agg_slots(d, 0));
  }
  publish();

  const ReadPlan &rp = spec.plan;
  const size_t level = rp.level, rpd = level_valid_rows(level), R = seg_rows(level), BS = batch_segs(level);
  const Readers rd = scope.readers(fr);

  // 预计算: 行 → 日内桶
  std::vector<uint8_t> tod_lut(rpd);
  for (size_t t = 0; t < rpd; ++t)
    tod_lut[t] = static_cast<uint8_t>(tod_bin_of_row(level, t));

  // 段序: 洗牌后按总样本预算截断 (分批后平面只存一批, 内存不约束段数; 预算只是总时长旋钮)
  const SegPlan plan = plan_segs(scope, level, DayOrder::Shuffle, std::max<size_t>(1, kMaxTotalSamples / (A * R)));
  const size_t n_sel = plan.size();
  if (n_sel == 0)
    return true;
  total.store(n_sel, std::memory_order_release);

  // 聚合槽抽样 stride: 按总格子数 (有效样本的上界) 折到 kAggTargetSamples 量级.
  // 区间小 → stride=1, 全量进聚合槽, 小数据集下不会被抽到低于 kMinSamples.
  size_t agg_stride = std::max<size_t>(1, (n_sel * A * R) / kAggTargetSamples);
  while (agg_stride > 1 && rpd % agg_stride == 0)
    ++agg_stride; // 与日内行数互质: 整除会让每天固定落在同一批行上, 扭曲日内分布

  misc::exec::ForkJoin &ex = rt.prepare(rp, agg_stride);
  rt.pub = snap; // 资产线的 asset / draw 标记 + 各槽尺寸随之带过去 (之后每批整体覆写)

  // ==========================================================================
  // 批循环 (Stream::run): 下一批 IO 后台预读, 本批三相 (扫描 → 归约 → W2), 每相一次 dispatch (返回即栅栏);
  // 批末发布在本线程 (单线程, 天然串行)
  // ==========================================================================
  Runtime::Shard &acc = rt.shards[0]; // 归约终点 = 全程累加器

  const auto compute = [&](const TsPlane &pl, size_t b0, size_t bd) {
    // ------------------------------------------------------------------
    // 扫描: 资产相 (a = 池轴下标), 全在锁外, 聚合进本 tid 的 shard
    // ------------------------------------------------------------------
    run_assets(ex, A, cancel, [&](size_t a, size_t tid) {
      Runtime::Shard &sh = rt.shards[tid];
      sh.samples.clear();
      sh.agg_samples.clear();
      sh.day_groups.clear();
      sh.tod_runs.clear();

      int cur_bin = -1;       // 日内桶 run 跨天延续 (同桶连续样本即一段)
      uint32_t run_begin = 0; // 索引 agg_samples
      size_t agg_tick = 0;

      for (size_t i = 0; i < bd; ++i) {
        for (size_t d = 0; d < plan.days; ++d) {
          const size_t di = (b0 + i) * plan.days + d;
          if (plan.dates[di] == 0) // 尾段空位: 不入账
            continue;
          const feature_storage_t *p = pl.series(0, a, i) + d * rpd;
          const uint32_t day_begin = static_cast<uint32_t>(sh.agg_samples.size());

          for (size_t t = 0; t < rpd; ++t) {
            if (!sh.integrity.add(p[t])) // 哨兵 / ±inf: 按位分账后跳过
              continue;
            const float v = static_cast<float>(p[t]);
            sh.samples.push_back(v); // 全量 → 该资产私有 sketch

            if (++agg_tick < agg_stride) // 聚合槽只吃 stride 抽样
              continue;
            agg_tick = 0;
            const int b = tod_lut[t];
            if (b != cur_bin) {
              if (cur_bin >= 0)
                sh.tod_runs.push_back({run_begin, static_cast<uint32_t>(sh.agg_samples.size()), static_cast<uint8_t>(cur_bin)});
              cur_bin = b;
              run_begin = static_cast<uint32_t>(sh.agg_samples.size());
            }
            sh.agg_samples.push_back(v);
          }
          sh.integrity.n_total += rpd;

          if (sh.agg_samples.size() > day_begin)
            sh.day_groups.push_back({day_begin, static_cast<uint32_t>(sh.agg_samples.size()), plan.month[di], plan.weekday[di]});
        }
      }
      if (cur_bin >= 0)
        sh.tod_runs.push_back({run_begin, static_cast<uint32_t>(sh.agg_samples.size()), static_cast<uint8_t>(cur_bin)});

      // 聚合槽: 私有副本吃切片 (零拷贝)
      if (!sh.agg_samples.empty()) {
        const float *s = sh.agg_samples.data();
        sh.global.addBatch(s, sh.agg_samples.size());
        for (const auto &g : sh.day_groups) {
          sh.agg[kMonth].add(g.month, s + g.begin, g.end - g.begin);
          sh.agg[kWeekday].add(g.weekday, s + g.begin, g.end - g.begin);
        }
        for (const auto &r : sh.tod_runs)
          sh.agg[kTod].add(r.bin, s + r.begin, r.end - r.begin);
      }

      // 每资产: 累积 sketch + 导出整条线到 staging (槽位 == 资产下标; 每资产单线程 → 全程无锁)
      rt.pub.lines[a].fill(rt.assets.add(a, sh.samples.data(), sh.samples.size()), kMinAssetSamples);
    });

    // ------------------------------------------------------------------
    // 归约: shard 两两并行归约到 shard 0, 全程锁外 (shard 0 = 全程累加器, 其余清零供下批)
    // ------------------------------------------------------------------
    reduce_tree(ex, rt.shards);

    // ------------------------------------------------------------------
    // W2: 参考 = 本批末全局分位 (单线程定), 资产相每资产一次 exportICDF
    // ------------------------------------------------------------------
    const W2Ref ref = w2_ref_of(acc.global);
    run_assets(ex, A, cancel, [&](size_t a, size_t) {
      AssetLine &ln = rt.pub.lines[a];
      ln.w2 = ln.n_pts > 0 && ref.valid ? compute_w2(rt.assets[a].exportICDF(), ln.mean, ref) : -1.0f;
    });
  };

  // 批末: 聚合槽成品锁外导出 → 短锁换新
  const auto publish_batch = [&](size_t, size_t bd) {
    for (size_t d = 0; d < kAggDims; ++d)
      acc.agg[d].fill(rt.pub.agg[d], kMinAggSamples);
    rt.pub.global.fill(acc.global, kMinAggSamples);
    rt.pub.integrity = acc.integrity;
    rt.pub.agg_stride = agg_stride;
    publish_swap(*this, snap, rt.pub, bd);
  };
  return rt.stream.run(n_sel, BS, cancel, seg_loader<TsPlane>(rd, rp, plan, cancel), compute, publish_batch);
}

// ============================================================================
// Clear
// ============================================================================

void Distribution::clear() {
  std::lock_guard<std::mutex> lock(mutex);
  snap = Snap{};
  spec = Spec{};
  rt_.reset(); // worker 已 join, 整体释放
  idle();
}

} // namespace GUI::Features
