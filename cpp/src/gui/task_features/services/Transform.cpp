#include "gui/task_features/services/Transform.hpp"
#include "features/Storage/FeaturePlane.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "math/spectral/DayPSD.hpp"
#include "math/stationary/ADF.hpp"
#include "math/stationary/KPSS.hpp"
#include "math/timeseries/AutoCorrelation.hpp"
#include "misc/profiler.hpp"

#include <algorithm>
#include <cmath>

namespace GUI::Features {

using namespace analysis;
using namespace reader;

namespace {

// 相对 Nyquist 的归一化频率: 周期 (样本数) → f = 2 / period
float period_to_freq(float period) { return 2.0f / period; }

} // namespace

// ============================================================================
// Runtime: worker 私有状态 (UI 不看)
// ============================================================================

struct Transform::Runtime {
  static constexpr size_t kColBlock = 16; // CS 抢块粒度 (截面列数 = 批段 × R)

  ReadScope scope;                               // 本次读取范围 (run 起手换入)
  size_t R = 0;                                  // 段行数 (网格层定)
  Stream<TsPlane> stream;                        // 输入 f16 [列][A][批段][R] ×2 + io 池 (列 0 = 特征, 1/2 = mcap/ind 旁读)
  std::vector<float> out;                        // 输出 [A][批段][R] float (NaN = 缺/预热)
  std::vector<math::stationary::TodProfile> tod; // [A] 跨天 TOD 轮廓 (season 开时)
  math::spectral::IIRCoeffs iir;                 // 带通系数 (一次设计)
  math::stationary::FFDWeights ffd;              // 分数差分权重 (一次算)
  cs::ColumnFn cs_fn = nullptr;

  Sketches assets;                           // [A] 每资产累积 sketch
  std::vector<StatLine> stats;               // [A] 全程累积 (每批拷进 pub.stat_lines)
  Snap pub;                                  // 发布 staging (短锁与 snap swap)
  std::vector<float> series_raw, series_out; // 焦点资产全程序列 (首批发布时 swap 进 series, 之后经稳定指针续写)
  std::vector<float> tod_mean, tod_sd;       // [R] 焦点资产 TOD 轮廓 staging (每批短锁拷进 series)

  // 每线程私有: 链中间量 + 批内累加器. 批末各 shard 并入 shard 0 (全程累加器, 不清), 其余清零
  struct Shard {
    std::vector<float> x, y, z;  // R: 一段的稠密行 / 压实后的链中间量
    std::vector<uint16_t> idx;   // R: 压实 → 行内下标
    std::vector<float> col;      // A: 截面列 dense 有效子集
    std::vector<uint32_t> col_a; // A: dense → 资产下标
    std::vector<float> logmc;    // A: NeutralRank 上下文
    std::vector<float> industry; // A
    std::vector<float> samples;  // 批段 × R: 单资产本批全量有限输出 → sketch
    math::stationary::ADFWorkspace adf_ws;
    math::stationary::KPSSWorkspace kpss_ws;
    math::timeseries::ACFWorkspace acf_ws;
    std::optional<math::spectral::DayPSD> seg_psd; // 段长 R 的谱工作区

    MeanAcc psd, acf, pacf; // [n_freqs] / [kTfMaxLag + 1] ×2
    KLLcache global{kAggKllCapacity, kAggKllResolution};
    Integrity in, out;

    void merge_from(const Shard &o) {
      psd.merge_from(o.psd);
      acf.merge_from(o.acf);
      pacf.merge_from(o.pacf);
      global.mergeWith(o.global);
      in.merge_from(o.in);
      out.merge_from(o.out);
    }
    void clear() {
      psd.clear();
      acf.clear();
      pacf.clear();
      global.clear();
      in.clear();
      out.clear();
    }
  };
  std::vector<Shard> shards; // [n_threads] 按 tid
  std::unique_ptr<misc::exec::ForkJoin> ex;

  // 容量准备 (幂等, 尺寸对得上零分配): 平面 / out / sketch / 统计按池轴, 线程数按扫描块数封顶; 返回计算执行器
  misc::exec::ForkJoin &prepare(const Spec &sp) {
    TraceN("TransformPrepare");
    const Params &p = sp.params;
    const size_t A = scope.axis.size(), level = sp.plan.level, BS = batch_segs(level), n_threads = asset_threads(A);
    R = seg_rows(level);

    stream.prepare(threads_for(BS), sp.plan, scope.sizes(), SIZE_MAX);
    for (TsPlane &pl : stream.buf)
      pl.prepare(A, level, BS, sp.plan.n());
    out.resize(A * BS * R);

    if (p.season != Season::None) {
      assert(seg_days(level) == 1 && "TOD 轮廓只对日内层有意义");
      tod.resize(A);
      for (auto &t : tod)
        t.reset(R);
    } else {
      tod = std::vector<math::stationary::TodProfile>{};
    }
    if (p.bandpass) {
      assert(p.bp_lo_period < p.bp_hi_period);
      iir.compute(period_to_freq(p.bp_hi_period), period_to_freq(p.bp_lo_period), p.iir_order, p.iir_type);
    }
    if (p.stationary == Stationary::FracDiff)
      ffd.compute(p.st[0], static_cast<int>(p.st[1]));
    cs_fn = p.cs_enabled() ? cs::column_fn(p.cs_tf, p.cs_method) : nullptr;

    assets.prepare(A, kAssetKllCapacity, kAssetKllResolution);
    stats.assign(A, StatLine{});

    shards.resize(n_threads);
    for (Shard &sh : shards) {
      sh.x.resize(R);
      sh.y.resize(R);
      sh.z.resize(R);
      sh.idx.resize(R);
      sh.col.resize(A);
      sh.col_a.resize(A);
      sh.logmc.resize(A);
      sh.industry.resize(A);
      sh.samples.reserve(BS * R);
      sh.acf_ws.ensure(kTfMaxLag);
      if (!sh.seg_psd || sh.seg_psd->VR != R)
        sh.seg_psd.emplace(R);
      sh.psd.prepare(sh.seg_psd->n_freqs());
      sh.acf.prepare(kTfMaxLag + 1);
      sh.pacf.prepare(kTfMaxLag + 1);
      sh.global.clear();
      sh.in.clear();
      sh.out.clear();
    }
    return misc::exec::ensure(ex, static_cast<int>(n_threads));
  }
};

Transform::Transform() = default;
Transform::~Transform() = default;

// ============================================================================
// Run (起手换 spec 并发布; 分批流式: 每批 IO → TS → CS → 统计 → 归约 → 发布)
// ============================================================================

bool Transform::run(Req req, const PerLib<const FeatureRead *> &fr, const std::atomic<bool> &cancel) {
  TraceN("Transform");
  assert(req.spec.plan.n() == (req.spec.params.cs_neutral() ? 3u : 1u));
  assert(req.spec.plan.level == req.spec.plan.cols[0].level && "网格 = 特征自己的层");
  check_axis(req.scope.axis.ids);
  if (!rt_)
    rt_ = std::make_unique<Runtime>();
  Runtime &rt = *rt_;
  rt.scope = std::move(req.scope);
  const ReadScope &scope = rt.scope;
  const size_t A = scope.axis.size(); // A 轴 = 池轴
  assert(req.spec.focus < A && "序列焦点越界 (池轴下标)");
  {
    // 展示字段一律不清: 旧图留住, 首批 publish 整体覆盖. 池轴变了 (槽位含义已变) 才重建
    std::lock_guard<std::mutex> lock(mutex);
    spec = std::move(req.spec);
    if (init_lines(snap.lines, scope.axis.ids))
      snap.stat_lines.assign(A, StatLine{});
  }
  publish();

  const Params &p = spec.params;
  const ReadPlan &rp = spec.plan;
  const size_t level = rp.level;

  // 段序: 升序 (TOD 轮廓跨天因果); max_days = 快速迭代预设, 只算区间头 N 段
  const SegPlan plan = plan_segs(scope, level, DayOrder::Sequential, p.max_days);
  const size_t n_segs = plan.size();
  if (n_segs == 0)
    return true;
  total.store(n_segs, std::memory_order_release);

  misc::exec::ForkJoin &ex = rt.prepare(spec);
  const size_t R = rt.R, BS = batch_segs(level), stride = BS * R; // stride = out 每资产步长 (按满批)
  const Readers rd = scope.readers(fr);
  rt.pub = snap; // 资产线 asset / draw 标记随之带过去 (之后每批整体覆写)

  // 焦点资产全程序列: 总段数此刻才知道, 就地分配 (NaN = 未到批, UI SkipNaN).
  // 写指针跨 swap 稳定: 首批发布把缓冲整体 swap 进 series, 之后经同一指针续写未发布段
  const float nan = std::nanf("");
  const size_t focus = spec.focus;
  rt.series_raw.assign(n_segs * R, nan);
  rt.series_out.assign(n_segs * R, nan);
  rt.tod_mean.assign(R, nan);
  rt.tod_sd.assign(R, nan);
  float *const series_raw = rt.series_raw.data();
  float *const series_out = rt.series_out.data();

  // 链末输出 → 每资产步长
  auto out_row = [&](size_t a, size_t j) -> float * { return rt.out.data() + a * stride + j * R; };

  Runtime::Shard &acc = rt.shards[0]; // 归约终点 = 全程累加器
  const bool do_cs = rt.cs_fn != nullptr;
  const bool neutral = p.cs_neutral();

  // ==========================================================================
  // 批循环 (Stream::run): 下一批 IO 后台预读, 本批 TS → CS → 统计 → 归约, 每相一次 dispatch (返回即栅栏);
  // 无 CS 时统计并进 TS 相 (同一资产链末输出趁热统计, 省一遍 out 与一次 dispatch). 批末发布在本线程 (单线程, 天然串行)
  // ==========================================================================
  const auto compute = [&](const TsPlane &pl, size_t b0, size_t bd) {
    // ------------------------------------------------------------------
    // TS: 资产 a (池轴下标) 每段输入入账 + 一条因果链 → out
    // ------------------------------------------------------------------
    const auto chain = [&](size_t a, Runtime::Shard &sh) {
      for (size_t j = 0; j < bd; ++j) {
        const feature_storage_t *src = pl.series(0, a, j);
        float *x = sh.x.data();
        for (size_t t = 0; t < R; ++t) {
          sh.in.add(src[t]);
          x[t] = static_cast<float>(src[t]);
        }
        // 1. season (跨天状态, 因果)
        if (p.season != Season::None)
          rt.tod[a].apply_day(x, x, p.season);
        // 压实: 缺样本剔除, 链在稠密序列上跑 (日内偶发缺分钟视为不存在, 不进滤波器)
        size_t n = 0;
        float *y = sh.y.data();
        uint16_t *idx = sh.idx.data();
        for (size_t t = 0; t < R; ++t)
          if (x[t] == x[t]) {
            y[n] = x[t];
            idx[n] = static_cast<uint16_t>(t);
            ++n;
          }
        float *row = out_row(a, j);
        std::fill_n(row, R, nan);
        if (n == 0)
          continue;
        // 2. stationary (天首从零起; 预热段 → NaN)
        float *z = sh.z.data();
        size_t warm = 0;
        switch (p.stationary) {
        case Stationary::None:
          std::copy_n(y, n, z);
          break;
        case Stationary::MADetrend:
          math::stationary::ma_detrend({y, n}, {z, n}, static_cast<int>(p.st[0]));
          break;
        case Stationary::IntDiff:
          math::stationary::int_diff(y, z, n, static_cast<int>(p.st[0]));
          warm = static_cast<size_t>(p.st[0]);
          break;
        case Stationary::FracDiff:
          math::stationary::frac_diff(y, z, n, rt.ffd);
          warm = rt.ffd.size() - 1;
          break;
        }
        if (warm >= n)
          continue;
        const size_t m = n - warm;
        float *zz = z + warm;
        const uint16_t *ii = idx + warm;
        // 3. bandpass (因果 IIR, 天首复位)
        if (p.bandpass)
          math::spectral::iir_filter_forward(zz, zz, m, rt.iir);
        // 4. ts_norm (expanding, 天内)
        float *w = y; // y 已用完, 复用作输出
        math::normalize::apply_ts({zz, m}, {w, m}, p.ts_norm, p.ts);
        for (size_t i = 0; i < m; ++i)
          row[ii[i]] = w[i];
      }
      sh.in.n_total += bd * R;
    };

    // ------------------------------------------------------------------
    // 统计: 资产 a 的链末输出入账 + sketch + ADF/KPSS/ACF/PSD + 序列快照 (全资产, 槽位 == 池轴下标)
    // ------------------------------------------------------------------
    const auto stat = [&](size_t a, Runtime::Shard &sh) {
      sh.samples.clear();
      for (size_t j = 0; j < bd; ++j) {
        const float *row = out_row(a, j);
        for (size_t t = 0; t < R; ++t)
          if (sh.out.add(row[t])) // NaN (缺 / 预热 / 常数槽) 不分账, ±inf 分账
            sh.samples.push_back(row[t]);

        // 焦点资产: 序列快照写进全程缓冲 (段偏移 = 批首 + 批内段; 未发布段, 锁外写)
        if (a == focus) {
          const feature_storage_t *src = pl.series(0, a, j);
          float *snap_raw = series_raw + (b0 + j) * R;
          for (size_t t = 0; t < R; ++t)
            snap_raw[t] = static_cast<float>(src[t]);
          std::copy_n(row, R, series_out + (b0 + j) * R);
        }

        // 逐天 ADF / KPSS (压实有效输出)
        size_t n = 0;
        for (size_t t = 0; t < R; ++t)
          if (row[t] == row[t])
            sh.y[n++] = row[t];
        if (n >= kTfMinStatSamples) {
          const auto adf = math::stationary::adf_test({sh.y.data(), n}, 4, sh.adf_ws);
          const auto kpss = math::stationary::kpss_test({sh.y.data(), n}, -1, sh.kpss_ws);
          if (adf.valid && kpss.valid) {
            StatLine &st = rt.stats[a];
            ++st.n_days;
            st.adf_pass += adf.pvalue < 0.05f;
            st.kpss_pass += kpss.pvalue > 0.05f;
            st.adf_sum += adf.statistic;
            st.kpss_sum += kpss.statistic;
          }
        }
        // 逐天 ACF / PACF (同一份压实输出; 样本够 4×lag 才算, 保证滞后数满)
        if (n >= 4 * kTfMaxLag) {
          const auto ac = math::timeseries::compute_acf_pacf({sh.y.data(), n}, static_cast<int>(kTfMaxLag), sh.acf_ws);
          if (ac.valid) {
            assert(ac.acf.size() == kTfMaxLag + 1 && ac.pacf.size() == kTfMaxLag + 1);
            sh.acf.add(ac.acf.data());
            sh.pacf.add(ac.pacf.data());
          }
        }
        // 逐段 PSD
        if (sh.seg_psd->compute(row))
          sh.psd.add(sh.seg_psd->power.data());
      }
      sh.out.n_total += bd * R;
      if (a == focus && p.season != Season::None) {
        const auto &slots = rt.tod[a].slots;
        for (size_t t = 0; t < R; ++t) {
          const bool formed = slots[t].n >= math::stationary::TodProfile::kMinDays;
          rt.tod_mean[t] = formed ? slots[t].mean : nan;
          rt.tod_sd[t] = formed ? slots[t].sd() : nan;
        }
      }

      // 每资产: 累积 sketch + 导出整条线到 staging (每资产单线程 → 无锁)
      rt.pub.lines[a].fill(rt.assets.add(a, sh.samples.data(), sh.samples.size()), kMinAssetSamples);
      if (!sh.samples.empty())
        sh.global.addBatch(sh.samples.data(), sh.samples.size());
    };

    if (!do_cs) {
      run_assets(ex, A, cancel, [&](size_t a, size_t tid) {
        chain(a, rt.shards[tid]);
        stat(a, rt.shards[tid]);
      });
    } else {
      run_assets(ex, A, cancel, [&](size_t a, size_t tid) { chain(a, rt.shards[tid]); });

      // ------------------------------------------------------------------
      // CS: 每 (段, 行) 一列 gather → column_fn → scatter; kColBlock 列一任务
      // ------------------------------------------------------------------
      const size_t n_col = bd * R, pstride = pl.asset_stride();
      run_phase(ex, (n_col + Runtime::kColBlock - 1) / Runtime::kColBlock, cancel, [&](size_t blk, size_t tid) {
        Runtime::Shard &sh = rt.shards[tid];
        const size_t c0 = blk * Runtime::kColBlock;
        const size_t c1 = std::min(c0 + Runtime::kColBlock, n_col);
        TraceN("CSBlock");
        for (size_t c = c0; c < c1; ++c) {
          const size_t j = c / R, t = c % R;
          float *base = rt.out.data() + j * R + t; // + a * stride
          const feature_storage_t *mc = neutral ? pl.column(1, j, t) : nullptr;
          const feature_storage_t *ind = neutral ? pl.column(2, j, t) : nullptr;
          size_t n = 0;
          for (size_t a = 0; a < A; ++a) {
            const float v = base[a * stride];
            if (v != v)
              continue;
            sh.col[n] = v;
            sh.col_a[n] = static_cast<uint32_t>(a);
            if (neutral) {
              sh.logmc[n] = static_cast<float>(mc[a * pstride]);
              sh.industry[n] = static_cast<float>(ind[a * pstride]);
            }
            ++n;
          }
          if (n == 0)
            continue;
          cs::NeutralRank::Ctx ctx{sh.logmc.data(), sh.industry.data()};
          if (neutral)
            cs::NeutralRank::prepare_logmc(sh.logmc.data(), n);
          rt.cs_fn(sh.col.data(), n, neutral ? &ctx : nullptr);
          for (size_t i = 0; i < n; ++i)
            base[sh.col_a[i] * stride] = sh.col[i];
        }
      });

      run_assets(ex, A, cancel, [&](size_t a, size_t tid) { stat(a, rt.shards[tid]); });
    }

    // ------------------------------------------------------------------
    // 归约: shard 两两并行归约到 shard 0, 全程锁外 (shard 0 = 全程累加器, 其余清零供下批)
    // ------------------------------------------------------------------
    reduce_tree(ex, rt.shards);
  };

  // 批末: 成品锁外导出 (全局 PDF + 均值谱 / 相关 + 平稳性) → 短锁换新, 同锁推进焦点序列前缀
  const auto publish_batch = [&](size_t b0, size_t bd) {
    Snap &pub = rt.pub;
    pub.global.fill(acc.global, kMinAssetSamples);
    pub.psd_N = acc.seg_psd->N;
    pub.psd_mean.resize(acc.psd.size());
    acc.psd.fill(pub.psd_mean.data());
    pub.psd_n = acc.psd.n;
    acc.acf.fill(pub.acf_mean.data());
    acc.pacf.fill(pub.pacf_mean.data());
    pub.acf_n = acc.acf.n;
    pub.stat_lines = rt.stats;
    pub.in = acc.in;
    pub.out = acc.out;
    publish_swap(*this, snap, pub, bd, [&] {
      if (b0 == 0) { // 首批: 全程缓冲换进来 (之前一直是旧图)
        series.asset = scope.axis.ids[focus];
        series.level = level;
        series.R = R;
        series.raw.swap(rt.series_raw);
        series.out.swap(rt.series_out);
      }
      series.n_segs = b0 + bd;
      series.date_begin = plan.dates.front();
      size_t e = (b0 + bd) * plan.days;
      while (plan.dates[e - 1] == 0) // 末段尾部空位
        --e;
      series.date_end = plan.dates[e - 1];
      series.tod_mean = rt.tod_mean; // [R] 小件, 拷贝 (staging 下批续写)
      series.tod_sd = rt.tod_sd;
    });
  };
  return rt.stream.run(n_segs, BS, cancel, seg_loader<TsPlane>(rd, rp, plan, cancel), compute, publish_batch);
}

// ============================================================================
// Clear
// ============================================================================

void Transform::clear() {
  std::lock_guard<std::mutex> lock(mutex);
  snap = Snap{};
  spec = Spec{};
  series = SeriesSnap{};
  rt_.reset(); // worker 已 join, 整体释放
  idle();
}

} // namespace GUI::Features
