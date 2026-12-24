// Stream — view / view_stock 的观察作业: 定域 → 按日窗装块并原地归约。
//   view 截评估域 (保留预热); view_stock 在定域后选票和统计日窗。只看行情不种森林。
#pragma once

#include "agent/engine/rig/Price.hpp"
#include "alpha/engine/factors/evaluate/Engine.hpp"
#include "lib/base/log/Profiler.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace agent::stream {

// ---- 分块流式观察核: 装载前核日期 → 跳过无关块 → 块内全核 DAG + Stat → 原地归约 ----
using st::HeldCell;

// 行核和消费方都按资产升序，游标只前进。
inline const HeldCell *seek(std::span<const HeldCell> &row, int a) {
  while (!row.empty() && row.front().a < a)
    row = row.subspan(1);
  return !row.empty() && row.front().a == a ? &row.front() : nullptr;
}

struct ChunkView {
  const alpha::factors::Job &job;
  const alpha::factors::Block &blk;
  const alpha::factors::BCols &bm;
  std::span<const base::Ymd> dates; // 评估期交易日
  int u0 = 0, t_lo = 0, t_hi = 0;   // 本块落在日段内的统计行 [t_lo, t_hi) 对应全局统计行 u0 + (t - t_lo)
  const uint16_t *rx = nullptr;     // [blk.T][A] 已定向 (高 = 做多端)
  std::span<const st::Row> rows;    // [t_hi - t_lo] 已定向 (含尾部 Row::tail)
  std::span<const float> ric;       // 个股观察只判 rIC 有效性
  const HeldCell *held = nullptr;
  std::span<const factor::HostPlane *const> feature_pl; // 与 features 对齐 (坏式或解析失败为 nullptr)
  int size() const { return t_hi - t_lo; }
  std::span<const HeldCell> cells(size_t r) const {
    assert(held && r < rows.size());
    const auto &n = rows[r].n;
    return {held + r * blk.s.A, std::accumulate(n, n + st::kGroups, size_t{0})};
  }
  double value(size_t i, size_t k) const {
    const auto *p = feature_pl[i];
    return p && p->m[k] ? static_cast<double>(p->v[k]) : kNaN;
  }
};

// 一行的超额基准 = 池基准 (契约 Label::mk: 标签有效格的做多收益均值, 与因子无关); 有因子时行不 ok (rIC 不可算) = NaN
inline float market_of(const ChunkView &cv, int t) {
  const float mk = cv.blk.y.labels[0]->mk[static_cast<size_t>(t)];
  if (!cv.rx)
    return mk;
  const int r = t - cv.t_lo;
  assert(r >= 0 && r < cv.size() && "行须在本块的日段内");
  const bool ok = cv.rows.empty() ? !std::isnan(cv.ric[r]) : cv.rows[r].ok;
  return ok ? mk : NAN;
}

// 个股只收秩和 rIC; 因子观察随整行直收真持有格。
struct LookP : alpha::factors::ProbeBase {
  static constexpr uint8_t need(bool) { return alpha::factors::kNeedRx; }
  static constexpr bool kCells = true;
  bool want = false; // 要真持有的格
  std::vector<st::Row> rows;
  std::span<const float> ric;
  std::unique_ptr<HeldCell[]> storage; // 每行独占 A 格, 只写持有前缀
  size_t capacity = 0;
  const uint16_t *rx = nullptr; // [blk.T][A] 已定向 (高 = 做多端)
  void open(const alpha::factors::Ctx &c, st::StatOut &out) {
    assert(c.L.hd.n == 1 && !out.rows);
    const st::Span &s = c.b.s;
    if (!want) {
      out.ric = c.work.lines(1, s);
      return;
    }
    rows.resize(static_cast<size_t>(s.rows()));
    out.rows = rows.data();
    if (const size_t n = rows.size() * s.A; n > capacity) {
      storage.reset();
      storage = std::make_unique_for_overwrite<HeldCell[]>(n);
      capacity = n;
    }
    out.held = storage.get();
  }
  void close(const alpha::factors::Ctx &c, const alpha::factors::RootView &v) {
    rx = v.rx;
    if (!want)
      ric = v.line(0, c.b.s);
  }
};
using LookProbes = alpha::factors::Probes<LookP>;

// 观察的根 (因子 factor / 表达式 features) + 对需求的另加: K 线叶 bars / 前后带 front · back (日) / 每格宿主工作量 work (字节)
struct StreamCfg {
  const FactorSpec *factor = nullptr;
  std::span<FeatureSpec> features;
  BarMask bars = 0;
  bool cells = false; // 行核同出全部组的真持有格
  int front = 0, back = 0;
  double work = 0.0;
};

struct Stream {
  using Rc = alpha::factors::Rc;
  alpha::factors::Lease &flow;
  StreamCfg cfg;
  alpha::factors::Job job;
  std::optional<alpha::factors::ForestPass<LookProbes>> forest;
  std::string err;

  Stream(alpha::factors::Lease &F, const ViewEnv &env, StreamCfg c) : flow(F), cfg(c) {
    const auto &sc = env.factor_scope;
    assert(!cfg.cells || cfg.factor);
    alpha::factors::Roots roots;
    if (cfg.factor)
      roots.add(cfg.factor->e, {cfg.factor->frame, fx::dir_of(cfg.factor->e), st::Ret::Excess});
    for (FeatureSpec &f : cfg.features)
      if (f.err.empty())
        f.entry = roots.add_plain(f.e);
    const rule::Holds hd = rule::Holds::of({env.ctx->hold});
    if (cfg.factor || !roots.plain.empty())
      forest.emplace(sc, hd, std::move(roots), [&](LookProbes &q) { q.at<LookP>().want = cfg.cells; });
    auto n = forest ? forest->need() : alpha::factors::Need{.y = {.hd = hd}};
    for (int b = 0; b < alpha::factors::kBars; ++b)
      if (const auto id = sc.ft->b.at[b].leaf; (cfg.bars & (1u << b)) && id != alpha::factors::kNoCol && !std::ranges::contains(n.x, id))
        n.x.push_back(id);
    n.bands = {std::max(n.bands.front, cfg.front), std::max(n.bands.back, cfg.back)};
    n.work.cell += cfg.work + (cfg.cells ? sizeof(HeldCell) : 0);
    if (cfg.factor)
      n.work.row += cfg.cells ? sizeof(st::Row) : sizeof(float);
    if (alpha::factors::open_job(flow, sc, std::move(n), job) != Rc::Ok)
      err = "没算成: " + job.why;
  }

  std::span<const base::Ymd> dates() const { return std::span(job.dm.dates).subspan(job.dm.warm); }

  template <class Fn>
  bool run(Fn &&consume, alpha::factors::Days win = {}) {
    TRACE_N("AgentViewStream");
    if (!err.empty())
      return false;
    win.hi = std::min(win.hi, dates().size());
    assert(win.lo < win.hi);
    const int w0 = static_cast<int>(win.lo) * job.seg(), w1 = static_cast<int>(win.hi) * job.seg();
    const LookP *fp = cfg.factor ? &forest->probes(0).at<LookP>() : nullptr;
    std::vector<const factor::HostPlane *> planes(cfg.features.size());
    const auto tap = [&](const alpha::factors::Block &blk) {
      for (size_t i = 0; i < planes.size(); ++i) {
        FeatureSpec &f = cfg.features[i];
        if (f.err.empty()) {
          f.err = forest->why(f.entry, Rc::Ok, job);
          planes[i] = f.err.empty() ? forest->plane(flow, f.entry) : nullptr;
          assert(planes[i] || !f.err.empty());
        }
      }
      const int t = blk.s.t_lo, u = blk.u_lo();
      const int lo = std::max(0, w0 - u), hi = std::min(blk.s.rows(), w1 - u);
      assert(lo < hi && "只装与日窗相交的块");
      ChunkView cv{job, blk, job.ft().b, dates(), u + lo, t + lo, t + hi};
      cv.feature_pl = planes;
      if (fp) {
        cv.rx = fp->rx;
        if (fp->want) {
          cv.rows = std::span(fp->rows).subspan(lo, hi - lo);
          cv.held = fp->storage.get() + static_cast<size_t>(lo) * blk.s.A;
        } else
          cv.ric = fp->ric.subspan(lo, hi - lo);
      }
      consume(cv);
    };
    const Rc rc = alpha::factors::run_job(flow, job, *this, tap, win);
    if (rc == Rc::Broken)
      err = "因子没算成: " + forest->why(0, rc, job);
    else if (rc == Rc::Stale)
      err = std::string("没算成: ") + alpha::factors::kStaleMsg;
    return rc == Rc::Ok;
  }

  Rc init(alpha::factors::Lease &F, const alpha::factors::Job &j) { return forest ? forest->init(F, j) : Rc::Ok; }
  Rc block(alpha::factors::Lease &F, const alpha::factors::Block &b) { return forest ? forest->block(F, b) : Rc::Ok; }
  void finish(const alpha::factors::Job &j) {
    if (forest)
      forest->finish(j);
  }
};

} // namespace agent::stream
