// Stream — 观察核的公共件 (view / view_stock / view_book 共用): 作业需求 / 装载 / 块视图 / 行内持仓
//   run_stream (收计算句柄 Lease) = 森林作业 alpha::factors::ForestPass<LookProbes> 两拍: open_job (森林的需求 + 观察另加的) → 装载前核日段 (落成这一趟的统计日窗, 无关块不装)
//     → run_job (全核 DAG + Stat 进 LookP) → 块后钩子把段内的行交 ChunkView 原地归约 (零中间 [T][A] 平面搬运)
//   日段 = 评估域 (view 的 from / to 落成 FactorScope::clip0 / clip1, 由 span_of 截取, 预热在前); 各工具的入口与结果见 tools/<工具>/
#pragma once

#include "agent/rig/Price.hpp"
#include "alpha/factors/Engine.hpp"
#include "lib/base/log/Profiler.hpp"

#include <algorithm>
#include <cassert>
#include <span>
#include <utility>
#include <vector>

namespace agent::stream {

// ---- 分块流式观察核: 装载前核日期 → 跳过无关块 → 块内全核 DAG + Stat → 原地归约 ----
struct HeldCell {
  int a = 0;       // 池轴列
  int g = 0;       // 组号 (已定向)
  float ret = 0.f; // 做多收益 (续持取名义值)
};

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
  const std::vector<base::Ymd> &dates;             // stat_dates
  int u0 = 0, t_lo = 0, t_hi = 0;                  // 本块落在日段内的统计行 [t_lo, t_hi) 对应全局统计行 u0 + (t - t_lo)
  const uint16_t *rx = nullptr;                    // [blk.T][A] 已定向 (高 = 做多端)
  std::span<const st::Row> rows;                   // [t_hi - t_lo] 已定向 (含尾部 Row::tail)
  std::span<const std::vector<HeldCell>> cells;    // [t_hi - t_lo] 真持有的格 (行内 a 升序; 不要格 = 空)
  std::span<const factor::HostPlane *> feature_pl; // 与 features 对齐 (坏式或解析失败为 nullptr)
  int w0 = 0, w1 = 0;                              // 日段的全局统计行 [w0, w1) (抽样步长按它定)
  int w_rows() const { return w1 - w0; }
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
//   (cells 时; 行核 walk 时同出 sink.cell, 不另走链)
struct LookP : alpha::factors::ProbeBase {
  static constexpr uint8_t need(bool) { return alpha::factors::kNeedRows | alpha::factors::kNeedRx; }
  static constexpr bool kCells = true;
  bool want = false; // 要真持有的格
  int t_lo = 0;
  std::vector<st::Row> rows;                // [本块统计行]
  std::vector<std::vector<HeldCell>> cells; // [本块统计行] (不要格 = 空)
  const uint16_t *rx = nullptr;             // [blk.T][A] 已定向 (高 = 做多端)
  static constexpr alpha::factors::Bytes scratch(int) { return {.row = sizeof(st::Row)}; }
  void open(const alpha::factors::Ctx &c) {
    const st::Span &s = c.b.s;
    t_lo = s.t_lo;
    rows.assign(static_cast<size_t>(s.t_hi() - s.t_lo), {});
    if (want) {
      cells.resize(rows.size());
      for (auto &r : cells)
        r.clear();
    }
  }
  void row(int, int t, const st::Row &r) { rows[static_cast<size_t>(t - t_lo)] = r; }
  void cell(int, int t, int a, int g, const st::Pos &p, const float *y) { // 观察只一个持有期; 行内格按 a 升序到 (同行同线程)
    if (want)
      cells[static_cast<size_t>(t - t_lo)].push_back({a, g, st::ret_at(p, 0, y)});
  }
  void close(const alpha::factors::Ctx &, const alpha::factors::RootView &v) {
    rx = v.rx;
    for (size_t r = 0; r < cells.size(); ++r) // 行不 ok (rIC 不可算) 不收格
      if (!rows[r].ok)
        cells[r].clear();
  }
};
using LookProbes = alpha::factors::Probes<LookP>;

// 观察的根 (因子 factor / 表达式 features) + 对需求的另加: K 线叶 bars / 前后带 front · back (日) / 每格宿主工作量 work (字节)
struct StreamCfg {
  const FactorSpec *factor = nullptr;
  std::vector<FeatureSpec> *features = nullptr;
  BarMask bars = 0;
  bool cells = false; // 行核同出全部组的真持有格
  int front = 0, back = 0;
  double work = 0.0;
};

// 观察核 = 森林作业 (alpha::factors::ForestPass<LookProbes>: 因子根 0 / 1 + 表达式的纯表达式根; 恒 CPU) 两拍:
//   open_job (森林的 need 并上 cfg 的另加) → range_fn(作业, 统计日, 段) 核定统计日段 [s_lo, s_hi) = 这一趟的统计日窗 (只装与它相交的块) → run_job, 块后钩子只把段内的行交给 chunk_fn;
//   作业留在 job. 返回: Ok = 跑完 (body 由调用方填); Empty / Broken = 正常输入错误 (err 已填); Cancel / Stale = 中断
template <class RangeFn, class ChunkFn>
alpha::factors::Rc run_stream(const ViewEnv &env, alpha::factors::Lease &F, const StreamCfg &cfg, std::vector<base::Ymd> &stat_dates, alpha::factors::Job &job,
                              std::string &err, RangeFn &&range_fn, ChunkFn &&chunk_fn) {
  TRACE_N("AgentViewStream");
  const alpha::factors::FeatureTable &ft = *env.fsc.ft;
  const alpha::factors::BCols &bm = ft.b;
  alpha::factors::Roots rs;
  if (cfg.factor)
    rs.add(cfg.factor->e, {cfg.factor->frame, fx::dir_of(cfg.factor->e), st::Ret::Excess});
  if (cfg.features)
    for (FeatureSpec &f : *cfg.features)
      if (f.err.empty())
        f.entry = rs.add_plain(f.e);
  alpha::factors::ForestPass<LookProbes> p(env.fsc, rule::Holds::of({env.ctx->hold}), std::move(rs), [&](LookProbes &q) {
    q.at<LookP>().want = cfg.cells;
  });
  alpha::factors::Need n = p.need();
  for (int b = 0; b < alpha::factors::kBars; ++b)
    if (const alpha::factors::LeafId id = bm.at[b].leaf; (cfg.bars & (1u << b)) && id != alpha::factors::kNoCol && std::ranges::find(n.x, id) == n.x.end())
      n.x.push_back(id);
  n.bands = {std::max(n.bands.front, cfg.front), std::max(n.bands.back, cfg.back)};
  n.work += cfg.work;
  if (cfg.cells) {
    assert(cfg.factor);
    n.work += sizeof(HeldCell);
  }
  if (const alpha::factors::Rc rc = alpha::factors::open_job(F, env.fsc, std::move(n), job); rc != alpha::factors::Rc::Ok) {
    err = "没算成: " + job.why;
    return rc;
  }
  stat_dates = job.dm.stat_dates();
  size_t s_lo = 0, s_hi = stat_dates.size();
  if (!range_fn(std::as_const(job), stat_dates, s_lo, s_hi, err))
    return alpha::factors::Rc::Empty;
  assert(s_lo < s_hi && s_hi <= stat_dates.size());

  const LookP *fp = cfg.factor ? &p.probes(0).at<LookP>() : nullptr;
  std::vector<const factor::HostPlane *> feature_pl;
  const auto tap = [&](const alpha::factors::Block &blk) {
    feature_pl.clear();
    if (cfg.features)
      for (FeatureSpec &f : *cfg.features) {
        if (f.entry >= 0)
          if (std::string why = p.why(f.entry, alpha::factors::Rc::Ok, job); !why.empty())
            f.err = std::move(why);
        feature_pl.push_back(f.entry >= 0 && f.err.empty() ? p.plane(F, f.entry) : nullptr);
      }
    const st::Span &span = blk.s;
    const int t_lo = span.t_lo, n_stat = span.t_hi() - t_lo;
    const int w0 = static_cast<int>(s_lo) * ft.seg, w1 = static_cast<int>(s_hi) * ft.seg, u_lo = blk.u_lo();
    const int c0 = std::max(0, w0 - u_lo), c1 = std::min(n_stat, w1 - u_lo);
    assert(c0 < c1 && "只装与日段相交的块");
    const size_t n_in = static_cast<size_t>(c1 - c0);
    const std::span<const st::Row> rows = fp ? std::span<const st::Row>(fp->rows).subspan(static_cast<size_t>(c0), n_in) : std::span<const st::Row>{};
    const std::span<const std::vector<HeldCell>> cells =
        fp && fp->want ? std::span<const std::vector<HeldCell>>(fp->cells).subspan(static_cast<size_t>(c0), n_in) : std::span<const std::vector<HeldCell>>{};
    chunk_fn(ChunkView{job, blk, bm, stat_dates, u_lo + c0, t_lo + c0, t_lo + c1, fp ? fp->rx : nullptr, rows, cells, feature_pl, w0, w1});
  };
  const alpha::factors::Rc rc = alpha::factors::run_job(F, job, p, tap, alpha::factors::Days{s_lo, s_hi});
  if (rc == alpha::factors::Rc::Broken)
    err = "因子没算成: " + p.why(0, rc, job);
  else if (rc == alpha::factors::Rc::Stale)
    err = std::string("没算成: ") + alpha::factors::kStaleMsg;
  return rc;
}
// 统计日段 = 评估域全段
template <class ChunkFn>
alpha::factors::Rc run_stream(const ViewEnv &env, alpha::factors::Lease &F, const StreamCfg &cfg, std::vector<base::Ymd> &stat_dates, alpha::factors::Job &job, std::string &err, ChunkFn &&chunk_fn) {
  return run_stream(
      env, F, cfg, stat_dates, job, err,
      [](const alpha::factors::Job &, const std::vector<base::Ymd> &ds, size_t &lo, size_t &hi, std::string &) {
        lo = 0, hi = ds.size();
        return true;
      },
      std::forward<ChunkFn>(chunk_fn));
}

} // namespace agent::stream
