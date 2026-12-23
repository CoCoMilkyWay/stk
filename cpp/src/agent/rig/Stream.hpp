// Stream — view / view_stock 的观察作业: 定域 → 按日窗装块并原地归约。
//   view 截评估域 (保留预热); view_stock 在定域后选票和统计日窗。只看行情不种森林。
#pragma once

#include "agent/rig/Price.hpp"
#include "alpha/factors/engine/Engine.hpp"
#include "lib/base/log/Profiler.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace agent::stream {

// ---- 分块流式观察核: 装载前核日期 → 跳过无关块 → 块内全核 DAG + Stat → 原地归约 ----
struct HeldCell {
  uint16_t a, g; // 池轴列 / 组号 (已定向)
  float ret;     // 做多收益 (续持取名义值)
};
static_assert(st::kMaxA <= UINT16_MAX && st::kGroups <= UINT16_MAX);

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
  std::span<const base::Ymd> dates;                     // 评估期交易日
  int u0 = 0, t_lo = 0, t_hi = 0;                       // 本块落在日段内的统计行 [t_lo, t_hi) 对应全局统计行 u0 + (t - t_lo)
  const uint16_t *rx = nullptr;                         // [blk.T][A] 已定向 (高 = 做多端)
  std::span<const st::Row> rows;                        // [t_hi - t_lo] 已定向 (含尾部 Row::tail)
  std::span<const std::span<const HeldCell>> cells;     // [t_hi - t_lo] 真持有的格 (行内 a 升序; 不要格 = 空)
  std::span<const factor::HostPlane *const> feature_pl; // 与 features 对齐 (坏式或解析失败为 nullptr)
  int size() const { return t_hi - t_lo; }
  double value(size_t i, size_t k) const {
    const auto *p = feature_pl[i];
    return p && p->m[k] ? static_cast<double>(p->v[k]) : kNaN;
  }
};

// 一行的超额基准 = 池基准 (契约 Label::mk: 标签有效格的做多收益均值, 与因子无关); 有因子时行不 ok (rIC 不可算) = NaN
inline float market_of(const ChunkView &cv, int t) {
  const float mk = cv.blk.y.labels[0]->mk[static_cast<size_t>(t)];
  if (cv.rows.empty())
    return mk;
  const int r = t - cv.t_lo;
  assert(r >= 0 && r < static_cast<int>(cv.rows.size()) && "行须在本块的日段内");
  return cv.rows[static_cast<size_t>(r)].ok ? mk : NAN;
}

// 观察流的因子根探针 (块级, alpha::factors::ForestPass 进, 只 CPU): 本块统计行的 Row (已定向, 含尾部) + rx + 真持有的格
//   (cells 时; 行核同出 sink.cell, 不另走链)
struct LookP : alpha::factors::ProbeBase {
  static constexpr uint8_t need(bool) { return alpha::factors::kNeedRows | alpha::factors::kNeedRx; }
  static constexpr bool kCells = true;
  bool want = false; // 要真持有的格
  int t_lo = 0, A = 0;
  std::vector<st::Row> rows;
  std::unique_ptr<HeldCell[]> storage; // 每行独占 A 格, 只写持有前缀
  size_t capacity = 0;
  std::vector<std::span<const HeldCell>> cells;
  const uint16_t *rx = nullptr; // [blk.T][A] 已定向 (高 = 做多端)
  void open(const alpha::factors::Ctx &c, st::StatOut &out) {
    assert(c.L.hd.n == 1 && !out.rows);
    const st::Span &s = c.b.s;
    t_lo = s.t_lo, A = s.A;
    rows.resize(static_cast<size_t>(s.rows()));
    out.rows = rows.data();
    if (want) {
      if (const size_t n = rows.size() * A; n > capacity) {
        storage.reset();
        storage = std::make_unique_for_overwrite<HeldCell[]>(n);
        capacity = n;
      }
      cells.assign(rows.size(), {});
    }
  }
  void row(int, int t, const st::Row &r) {
    if (want && !r.ok)
      cells[static_cast<size_t>(t - t_lo)] = {};
  }
  void cell(int, int t, int a, int g, float ret) {
    if (!want)
      return;
    const size_t i = static_cast<size_t>(t - t_lo), n = cells[i].size();
    HeldCell *dst = storage.get() + i * A;
    dst[n] = {static_cast<uint16_t>(a), static_cast<uint16_t>(g), ret};
    cells[i] = {dst, n + 1};
  }
  void close(const alpha::factors::Ctx &, const alpha::factors::RootView &v) { rx = v.rx; }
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
      n.work.row += sizeof(st::Row) + (cfg.cells ? sizeof(std::span<const HeldCell>) : 0);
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
        cv.rows = std::span(fp->rows).subspan(lo, hi - lo);
        if (fp->want)
          cv.cells = std::span(fp->cells).subspan(lo, hi - lo);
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
