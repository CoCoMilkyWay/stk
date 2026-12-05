#include "gui/task_features/services/Preview.hpp"
#include "features/DataDefine.hpp" // kPxEps (涨跌停比较容差, 全库统一) / kNaN
#include "features/Storage/FeaturePlane.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "misc/profiler.hpp"

#include <algorithm>
#include <cmath>
#include <deque>
#include <mutex>
#include <numeric>

namespace GUI::Features {

using namespace analysis;
using namespace reader;

// ============================================================================
// 谱桶轴
// ============================================================================

static Preview::PsdAxis make_psd_axis(size_t level) {
  const size_t N = math::spectral::next_pow2(seg_rows(level)), K = N / 2;
  Preview::PsdAxis ax;
  ax.n = static_cast<uint32_t>(std::min(Preview::kPsdBins, K));
  const size_t n = ax.n;
  // k 升序边界: 桶 b = [e[b], e[b+1]); 几何 (K+1)^(b/n), 低 k 端不足一个 bin 的桶顺延 (每桶 ≥ 1 个 k)
  std::array<size_t, Preview::kPsdBins + 1> e{};
  e[0] = 1;
  for (size_t b = 1; b < n; ++b)
    e[b] = std::max(e[b - 1] + 1, static_cast<size_t>(std::pow(static_cast<double>(K + 1), static_cast<double>(b) / n)));
  e[n] = K + 1;
  assert(n > 0 && e[n - 1] < e[n]);
  for (size_t b = 0; b < n; ++b) {
    const size_t j = n - 1 - b; // 周期升序
    ax.k0[j] = static_cast<uint16_t>(e[b]);
    ax.k1[j] = static_cast<uint16_t>(e[b + 1] - 1);
    ax.period[j] = static_cast<float>(static_cast<double>(N) / std::sqrt(static_cast<double>(ax.k0[j]) * ax.k1[j]));
    ax.log_period[j] = std::log10(ax.period[j]);
    for (size_t k = ax.k0[j]; k <= ax.k1[j]; ++k)
      ax.lnw[j] += 1.0 / static_cast<double>(k);
  }
  return ax;
}

const Preview::PsdAxis &Preview::psd_axis(size_t level) {
  static const auto s = []<size_t... L>(std::index_sequence<L...>) {
    return std::array<PsdAxis, LEVEL_COUNT>{make_psd_axis(L)...};
  }(std::make_index_sequence<LEVEL_COUNT>{});
  return s[level];
}

// ============================================================================
// Acc: 一列的跨轮累积 (块锁内写) → emit 导出一格成品
// ============================================================================

struct Preview::Acc {
  KLLcache kll{kKllCapacity, kKllResolution};
  Integrity integrity;
  std::array<double, kPsdBins> psd{}; // 桶内每 bin 能量占比之和, 逐 (资产, 段) 累加
  uint32_t psd_n = 0;
  uint32_t cage_n = 0, cage_miss = 0; // price 笼: 受检 (值有效且当日笼有值) / 笼外
  bool frac = false;                  // 见过非整数有效值

  // 一段谱入账 (Parseval 归一): 除以 [1, N/2] 总功率 (跳 DC) → 每 bin = 方差占比, 特征量纲约掉, 跨特征绝对可比;
  // 每 (资产, 段) 一票, 不按方差加权 (否则高波动段主导谱形). 恒值段 total = 0 谱无定义, 投 "占比全 0" 一票
  template <class PSD>
  void add_psd(const PSD &p, const PsdAxis &ax) {
    double total = 0.0;
    for (size_t k = 1; k <= PSD::N / 2; ++k)
      total += p.power[k];
    ++psd_n;
    if (total <= 0.0)
      return;
    for (size_t j = 0; j < ax.n; ++j) {
      double s = 0.0;
      for (size_t k = ax.k0[j]; k <= ax.k1[j]; ++k)
        s += p.power[k];
      psd[j] += s / total;
    }
  }

  void emit(Cell &c, const PsdAxis &ax) const {
    c = Cell{};
    c.integrity = integrity;
    c.int_only = !frac;
    c.caged = cage_n > 0 && cage_miss == 0;
    emit_pdf(c);
    emit_psd(c, ax);
  }

private:
  // PDF: 分位截尾 [P0.5, P99.5] (等距网格密度就地积分, 分位点即网格点, 下标截取无需插值), 再强行含住 0 (全表同口径).
  // 补点高度: 0 在数据范围外 → 真空区贴底; 0 在范围内 (格中点, min == 0 时首点在 0 右侧半格) → 平伸保持峰高
  void emit_pdf(Cell &c) const {
    PdfSnap<kKllResolution> p;
    p.fill(kll, kMinSamples);
    c.n = p.n;
    c.mean = p.mean;
    c.sd = p.sd();
    if (p.n_pts < 2)
      return;
    constexpr double kTailQ = 0.005;
    const float *x = p.x.data(), *y = p.y.data();
    const size_t m = p.n_pts;
    const double total = std::accumulate(y, y + m, 0.0);
    size_t lo = 0, hi = m - 1;
    for (double cum = 0.0; lo < m - 1 && (cum += y[lo]) < kTailQ * total;)
      ++lo;
    for (double cum = 0.0; hi > lo && (cum += y[hi]) < kTailQ * total;)
      --hi;
    const auto push = [&](float px, float py) {
      assert(c.pdf_n < c.pdf_x.size());
      c.pdf_x[c.pdf_n] = px;
      c.pdf_y[c.pdf_n++] = py;
    };
    if (x[lo] > 0.0f)
      push(0.0f, integrity.val_min <= 0.0f ? y[lo] : 0.0f);
    for (size_t i = lo; i <= hi; ++i)
      push(x[i], y[i]);
    if (x[hi] < 0.0f)
      push(0.0f, integrity.val_max >= 0.0f ? y[hi] : 0.0f);
    if (c.pdf_x[0] == c.pdf_x[c.pdf_n - 1]) { // 恒 0: 域退化成单点, 铺条对称底线
      c.pdf_n = 0;
      push(-1.0f, 0.0f);
      push(1.0f, 0.0f);
    }
  }

  // PSD: 线性域取桶内均值再 log10 (log 域均值系统性偏低: E log < log E).
  // 谱重心 = log 周期轴下的面积中位 (权 = 桶密度 × Σ1/k, 即 ∫ P d ln f; 能量中位 ∫ P df 会让白噪声一半落在 Nyquist
  // 一个倍频程内, log 轴上不可读): 白噪声 → 轴中央, 谱越红越右, 越蓝越左
  void emit_psd(Cell &c, const PsdAxis &ax) const {
    c.psd_n = psd_n;
    if (psd_n == 0)
      return;
    const double K = ax.k1[0]; // 周期最短的桶止于 N/2
    std::array<double, kPsdBins> w{};
    double total = 0.0;
    for (size_t j = 0; j < ax.n; ++j) {
      const double p = psd[j] / psd_n * K / static_cast<double>(ax.k1[j] - ax.k0[j] + 1);
      c.psd[j] = p > 1e-20 ? static_cast<float>(std::log10(p)) : kPsdFloor;
      w[j] = p > 1e-20 ? p * ax.lnw[j] : 0.0;
      total += w[j];
    }
    if (total <= 0.0)
      return;
    double cum = 0.0;
    for (size_t j = 0; j < ax.n; cum += w[j++]) {
      if (cum + w[j] < 0.5 * total)
        continue;
      const float frac = static_cast<float>((0.5 * total - cum) / w[j]);
      c.psd_mid = j + 1 < ax.n ? ax.log_period[j] + frac * (ax.log_period[j + 1] - ax.log_period[j]) : ax.log_period[j];
      return;
    }
  }
};

// ============================================================================
// Level / Runtime: worker 私有状态 (UI 不看)
// ============================================================================

struct Preview::Level {
  // 一块: 一源的 ≤ kBlk 列 (+ 该层 ts_valid); mu = 同块跨轮任务的扫描 + 发布互斥
  struct Block {
    ReadPlan plan;             // 单源读计划
    size_t src = 0;            // 所属预览源 (L_1day 盘中 / 盘后两源, 其余层一源)
    std::vector<uint32_t> col; // [块列] 预览列下标
    std::mutex mu;
  };
  size_t rpd = 0, days = 1;
  SegPlan plan;
  std::deque<Block> blocks;
  std::vector<Acc> acc;      // [预览列]
  std::vector<float> dn, up; // [轮][days][kDraw] 抽样资产逐日笼 (已外扩容差; NaN = 当日无值 / 空位)

  virtual ~Level() = default;
  // 笼相一个任务: 第 r 轮各日的抽样资产笼
  void cage(Runtime &rt, const Readers &rd, size_t r, size_t tid);
  // 块相一个任务: 第 r 轮第 b 块
  virtual void block(Preview &pv, Runtime &rt, const Readers &rd, size_t r, size_t b, size_t tid) = 0;
};

struct Preview::Runtime {
  std::array<std::unique_ptr<Level>, LEVEL_COUNT> lv; // 空 = 该层不跑
  size_t n_draw = 0;
  std::vector<uint32_t> pick, pick_bar; // [轮][n_draw] 抽样资产: 主库轴 / all Bar 库轴下标 (洗牌序第 r 片)
  Source cage;                          // all Bar 库 L_1day {lim_dn, lim_up}
  struct Shard {
    std::vector<float> samples;         // 单 (列, 轮) 有效样本
    std::array<Cell, kBlockCols> cells; // 块成品 staging (块锁内导出, 短锁拷贝)
    IoSlot::Buf cage;                   // 笼源暂存
  };
  std::vector<Shard> shards; // [tid]
  std::unique_ptr<misc::exec::ForkJoin> ex;
};

template <class G>
struct Preview::LevelOf final : Preview::Level {
  using PSD = typename G::PSD;
  static constexpr size_t R = G::R;
  // 块宽: 长段层按行数折减 (平面 + 暂存 ∝ 块宽 × R × A)
  static constexpr size_t kBlk = std::clamp<size_t>(kBlockCols * TRADE_MINUTES_PER_DAY / R, 1, kBlockCols);

  struct Local {
    TsPlane plane;                                      // [块列][n_draw][1][R]
    std::vector<IoSlot> io;                             // [预览源]
    std::unique_ptr<PSD> psd = std::make_unique<PSD>(); // FFT 工作区 (大对象, 堆上)
    std::vector<float> seg = std::vector<float>(R);     // 单 (资产, 段) 序列
  };
  std::vector<Local> loc; // [tid]

  // 预览列 = 主库该层 (Preview::reset 核对), 按盘后分源; 各源按列切块
  LevelOf(const ReadScope &scope, const ReadPlan &pv, const PerLib<size_t> &As, size_t n_draw, size_t n_threads)
      : loc(n_threads) {
    rpd = G::kRowsPerDay;
    days = G::kDays;
    plan = plan_segs(scope, G::kLevel, DayOrder::Shuffle, kRounds);
    acc = std::vector<Acc>(pv.n());
    dn.resize(plan.size() * days * n_draw);
    up.resize(plan.size() * days * n_draw);
    for (size_t si = 0; si < pv.srcs.size(); ++si) {
      const Source &src = pv.srcs[si];
      for (size_t c0 = 0; c0 < src.cs.n(); c0 += kBlk) {
        const size_t c1 = std::min(c0 + kBlk, src.cs.n());
        Block &bk = blocks.emplace_back();
        bk.src = si;
        bk.col.assign(src.slot.begin() + c0, src.slot.begin() + c1);
        Source s = src;
        s.cs.io.assign(src.cs.io.begin() + c0, src.cs.io.begin() + c1);
        s.cs.vts.assign(src.cs.vts.begin() + c0, src.cs.vts.begin() + c1);
        if (src.cs.gated())
          s.cs.io.push_back(src.cs.gate());
        s.slot.resize(c1 - c0);
        std::iota(s.slot.begin(), s.slot.end(), 0u);
        bk.plan.level = pv.level;
        for (const uint32_t c : bk.col)
          bk.plan.cols.push_back(pv.cols[c]);
        bk.plan.srcs.push_back(std::move(s));
      }
    }
    for (Local &l : loc) {
      l.io.resize(pv.srcs.size());
      for (const Block &bk : blocks) // 每源按其首块备容量
        if (l.io[bk.src].src.empty())
          l.io[bk.src].prepare(bk.plan, As, kBlk);
    }
  }

  void block(Preview &pv, Runtime &rt, const Readers &rd, size_t r, size_t b, size_t tid) override;
};

Preview::Preview() = default;
Preview::~Preview() = default;

const Preview::Cell &Preview::cell(TierId t, size_t level, size_t col) const {
  static const Cell kEmpty{};
  return t == spec.tier && level < LEVEL_COUNT && col < snap.cells[level].size() ? snap.cells[level][col] : kEmpty;
}

// 段序列缺口前向填充. 填 0 的问题: 水平量 (价格 ~10 元) 固定分钟槽缺 → 一根 −值 尖刺, 能量比特征自身
// 波动大几个数量级, 平铺全谱盖掉谱形 (全表水平类特征长一个样). ffill 让缺口成平台 (零变动, 对谱中性),
// 真实跳变仍在; 段首缺口用首个有效值回填. 调用方保证至少一个有效值
static void ffill_seg(float *s, size_t n) {
  size_t t = 0;
  while (s[t] != s[t]) {
    ++t;
    assert(t < n);
  }
  std::fill_n(s, t, s[t]);
  for (++t; t < n; ++t)
    if (s[t] != s[t])
      s[t] = s[t - 1];
}

// ============================================================================
// Reset / Build / Clear
// ============================================================================

void Preview::reset(ReadScope scope, Spec sp) {
  TraceN("PreviewReset");
  for (size_t l = 0; l < LEVEL_COUNT; ++l) {
    const ReadPlan &p = sp.plans[l];
    if (p.n() == 0)
      continue;
    assert(p.level == l && std::is_sorted(p.cols.begin(), p.cols.end()));
    assert(p.cols.back().level == l && p.cols.back().col < sp.n_features[l]);
    assert(lib_tier(scope.main) == sp.tier && std::ranges::all_of(p.srcs, [&](const Source &s) { return s.lib == scope.main; }));
  }
  assert(scope.has(kAllBar) && "price 笼读 all Bar 库");
  assert(scope.axis.size() > 0 && !scope.months.empty());
  std::lock_guard<std::mutex> lock(mutex);
  scope_ = std::move(scope);
  spec = std::move(sp);
  const auto kept = kept_.find(scope_.main);
  from_kept_ = kept != kept_.end();
  if (from_kept_)
    snap = kept->second;
  else
    for (size_t l = 0; l < LEVEL_COUNT; ++l)
      snap.cells[l].assign(spec.n_features[l], Cell{});
  if (!rt_)
    rt_ = std::make_unique<Runtime>();
  publish();
}

bool Preview::build(const PerLib<const FeatureRead *> &fr, const std::atomic<bool> &cancel) {
  TraceN("PreviewBuild");
  if (from_kept_)
    return true;
  Runtime &rt = *rt_;
  const size_t A = scope_.axis.size();
  const PerLib<size_t> As = scope_.sizes();
  const Readers rd = scope_.readers(fr);

  // 线程数 = min(硬件并发, 块任务数上界 Σ 列数 × 轮数)
  size_t max_tasks = 1;
  for (const ReadPlan &p : spec.plans)
    max_tasks += p.n() * kRounds;
  const size_t n_threads = threads_for(max_tasks);
  misc::exec::ensure(rt.ex, static_cast<int>(n_threads));

  // 笼源: 当日适用值 = 盘中 as-of (与读端同一投影)
  const FieldInfo *bar_day = level_info(TierId::Bar, L_1day).fields;
  Source &cg = rt.cage;
  cg = Source{.lib = kAllBar, .level = L_1day, .settle = bar_day[spec.cage[0]].settle};
  assert(bar_day[spec.cage[1]].settle == cg.settle && "笼两列同盘后性 (同一源)");
  cg.cs.io.assign(spec.cage.begin(), spec.cage.end());
  cg.cs.vts.assign(2, L2::ValidType::ALL);
  cg.slot = {0, 1};
  project_rows(cg, L_1day, level_valid_rows(L_1day));

  // 抽样: 固定种子洗牌序, 第 r 轮取第 r 片 (轮间旋转覆盖, 各层同一份)
  rt.n_draw = std::min(kDraw, A);
  const std::vector<uint32_t> order = shuffled_order(A);
  const uint32_t *main_ids = rd.ids[scope_.main], *bar_ids = rd.ids[kAllBar]; // nullptr = 同轴; all = 全轴, 不会 kAbsent
  rt.pick.resize(kRounds * rt.n_draw);
  rt.pick_bar.resize(kRounds * rt.n_draw);
  for (size_t i = 0; i < rt.pick.size(); ++i) {
    const uint32_t a = order[i % A];
    rt.pick[i] = main_ids ? main_ids[a] : a;
    rt.pick_bar[i] = bar_ids ? bar_ids[a] : a;
  }
  rt.shards.resize(n_threads);
  for (Runtime::Shard &sh : rt.shards) {
    sh.samples.reserve(rt.n_draw * TRADE_MINUTES_PER_DAY);
    if (cg.cur)
      sh.cage.cur.preallocate(As[kAllBar], L_1day, 2);
    if (cg.carry)
      sh.cage.prev.preallocate(As[kAllBar], L_1day, 2);
  }

  size_t n_rounds = 0;
  for (size_t l = 0; l < LEVEL_COUNT; ++l) {
    rt.lv[l].reset();
    if (spec.plans[l].n() == 0)
      continue;
    rt.lv[l] = with_grid(l, [&](auto g) -> std::unique_ptr<Level> {
      return std::make_unique<LevelOf<decltype(g)>>(scope_, spec.plans[l], As, rt.n_draw, n_threads);
    });
    n_rounds = std::max(n_rounds, rt.lv[l]->plan.size());
  }

  // 任务表: 轮优先 (抢单按下标序 → 收敛序逐轮), 轮内各层交错 (L_1min 先: 特征最多, 再粗层, L_sec 最重最后)
  constexpr std::array<size_t, LEVEL_COUNT> kOrder{L_1min, L_5min, L_15min, L_30min, L_60min, L_1day, L_sec};
  struct Job {
    size_t l, r, b; // 层, 轮, 块 (笼相不分块)
  };
  std::vector<Job> cages, blocks;
  for (size_t r = 0; r < n_rounds; ++r)
    for (const size_t l : kOrder) {
      const Level *lv = rt.lv[l].get();
      if (!lv || r >= lv->plan.size())
        continue;
      cages.push_back({l, r, 0});
      for (size_t b = 0; b < lv->blocks.size(); ++b)
        blocks.push_back({l, r, b});
    }
  total.store(blocks.size(), std::memory_order_release);

  run_phase(*rt.ex, cages.size(), cancel, [&](size_t i, size_t tid) { rt.lv[cages[i].l]->cage(rt, rd, cages[i].r, tid); });
  if (cancel.load(std::memory_order_relaxed))
    return false;
  run_phase(*rt.ex, blocks.size(), cancel, [&](size_t i, size_t tid) {
    const Job &j = blocks[i];
    rt.lv[j.l]->block(*this, rt, rd, j.r, j.b, tid);
  });
  if (cancel.load(std::memory_order_relaxed))
    return false;
  std::lock_guard<std::mutex> lock(mutex);
  kept_[scope_.main] = snap;
  return true;
}

void Preview::clear() {
  std::lock_guard<std::mutex> lock(mutex);
  // 必须 move 赋空容器: `= {}` 走 initializer_list 重载, 只清元素不还内存
  snap = Snap{};
  spec = Spec{};
  rt_.reset(); // worker 已 join, 整体释放
  scope_ = ReadScope{};
  idle();
}

// ============================================================================
// 笼相 (层, 轮): Bar 档 L_1day lim_dn / lim_up → 本轮抽样资产逐日笼 (price 判定融合进块扫描)
// ============================================================================

void Preview::Level::cage(Runtime &rt, const Readers &rd, size_t r, size_t tid) {
  // 笼外扩容差 (存笼时做, 热循环保持严格比较): 贴板成交价与 lim 两列来源不同 (整数分换算 vs 解析/计算),
  // 原始 float 差 ≤ kPxEps, 落 f16 后可差 1 ulp (≈ 值/1024); 严格比较会把涨跌停分钟误判笼外 (一字板整天 close == lim_up).
  // NaN 经算术照传
  TraceN("PreviewCage");
  constexpr float kF16Rel = 1.0f / 1024.0f; // f16 尾数 10 bit → 1 ulp ≤ |值|/1024
  const size_t n_draw = rt.n_draw;
  const uint32_t *ids = rt.pick_bar.data() + r * n_draw;
  IoSlot::Buf &cb = rt.shards[tid].cage;
  for (size_t d = 0; d < days; ++d) {
    load_source(rd, rt.cage, plan.day(r * days + d), rt.cage.cs.io, cb);
    size_t row = 0;
    const FeatureRead::DayColumns *cd = source_row(rt.cage, cb, 0, row); // 日常量 (L_1day 网格行 0); 无源 = 笼缺 (NaN)
    const feature_storage_t *lo = col_row(cd, 0, row), *hi = col_row(cd, 1, row);
    float *c_dn = dn.data() + (r * days + d) * n_draw, *c_up = up.data() + (r * days + d) * n_draw;
    for (size_t k = 0; k < n_draw; ++k) {
      const float a = cd ? static_cast<float>(lo[ids[k]]) : kNaN, b = cd ? static_cast<float>(hi[ids[k]]) : kNaN;
      c_dn[k] = a - (std::fabs(a) * kF16Rel + kPxEps);
      c_up[k] = b + (std::fabs(b) * kF16Rel + kPxEps);
    }
  }
}

// ============================================================================
// 块相 (层, 轮, 块): 锁外 IO → 块锁内扫描直写 Acc + 导出 → 短锁拷进 cells
// ============================================================================

template <class G>
void Preview::LevelOf<G>::block(Preview &pv, Runtime &rt, const Readers &rd, size_t r, size_t b, size_t tid) {
  Block &bk = blocks[b];
  Local &lc = loc[tid];
  Runtime::Shard &sh = rt.shards[tid];
  const size_t nb = bk.col.size(), n_draw = rt.n_draw;

  // 块 IO: nb 值列 + 该层 ts_valid (各列按自己的 vt 折哨兵); 平面 A = n_draw, 主库映射换成 抽样下标 k → 主库轴下标
  {
    TraceN("PreviewIO");
    Readers sub = rd;
    sub.ids[bk.plan.srcs[0].lib] = rt.pick.data() + r * n_draw;
    lc.plane.prepare(n_draw, G::kLevel, 1, nb);
    lc.plane.load_seg(sub, bk.plan, plan, r, 0, lc.io[bk.src]);
  }

  size_t n_real = 0; // 本段真实日数 (尾段空位不入账)
  for (size_t d = 0; d < days; ++d)
    n_real += plan.dates[r * days + d] != 0;
  const size_t n_rows = n_real * rpd;
  const float *c_dn = dn.data() + r * days * n_draw, *c_up = up.data() + r * days * n_draw;
  const PsdAxis &ax = psd_axis(G::kLevel);
  float *seg = lc.seg.data();

  std::lock_guard<std::mutex> fold(bk.mu);
  {
    TraceN("PreviewScan");
    for (size_t i = 0; i < nb; ++i) {
      Acc &acc_i = acc[bk.col[i]];
      sh.samples.clear();
      for (size_t k = 0; k < n_draw; ++k) {
        const feature_storage_t *v = lc.plane.series(i, k, 0);
        acc_i.integrity.n_total += n_rows;
        bool any = false;
        for (size_t t = 0; t < R; ++t) {
          // 账目与 Distribution 同口径 (按位分账: 门控不过 / NaN / ±inf / 有限); 只有有限值进 sketch / PSD / 整数位 / 笼
          const bool ok = acc_i.integrity.add_cell(v[t]);
          const float x = static_cast<float>(v[t]);
          seg[t] = ok ? x : kNaN; // 缺/门控/±inf 记 NaN, 谱前 ffill
          if (!ok)
            continue;
          any = true;
          sh.samples.push_back(x);
          acc_i.frac |= x != static_cast<float>(static_cast<int32_t>(x)); // f16 值域 ±65504, int32 截断安全; -0.0 == 0
          const size_t c = t / rpd * n_draw + k;                          // 该资产当日笼 (NaN = 当日无值, 不受检)
          if (c_dn[c] == c_dn[c] && c_up[c] == c_up[c]) {
            ++acc_i.cage_n;
            acc_i.cage_miss += !(x >= c_dn[c] && x <= c_up[c]);
          }
        }
        // 有一个有效值就算谱 (ffill 后稠密; 稀疏段 = 阶梯序列, 谱偏红是其真实形态, 不设最少样本门槛 —— 门控只留少数行的特征
        // 否则整列无谱). 绝对方差在 Range 列 sd
        if (any) {
          ffill_seg(seg, R);
          [[maybe_unused]] const bool done = lc.psd->compute(seg);
          assert(done && "ffill 后稠密, 有效数 = R");
          acc_i.add_psd(*lc.psd, ax);
        }
      }
      if (!sh.samples.empty())
        acc_i.kll.addBatch(sh.samples.data(), sh.samples.size());
      acc_i.emit(sh.cells[i], ax);
    }
  }
  {
    TraceN("PreviewPublish");
    const ReadPlan &pv_plan = pv.spec.plans[G::kLevel];
    std::lock_guard<std::mutex> lock(pv.mutex);
    for (size_t i = 0; i < nb; ++i)
      pv.snap.cells[G::kLevel][pv_plan.cols[bk.col[i]].col] = sh.cells[i];
  }
  pv.publish(1);
}

} // namespace GUI::Features
