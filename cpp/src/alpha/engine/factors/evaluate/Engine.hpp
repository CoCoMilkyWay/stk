// Engine — 因子评估引擎 (Run / Search / Inspect / Portfolio / Agent 观察共用; 作业层 open_job ⇄ run_job 在 Load, 篮子消费者在 Ledger):
//   森林 Forest: 去重算子 DAG + 一次性解析的 LeafId 表 + 因子根 (逐根评估口径 Mode, 经 Stat) + 可选纯表达式根 (直取平面, 不经 Stat);
//     根集 Roots 按条目登记 (一次 add 一个条目; 因子根按 规范串 × 口径 去重, 纯表达式根随后) 后种成森林批 (每张 ≤ kBatch 个因子根, 纯表达式根在末张之末).
//   双后端同构 Backend<Cpu | Gpu> (挂在进程唯一 Store::exec 上跨文件 / 跨趟常驻复用, 内存与显存纳入 Store 统一预算):
//     kBatch / kRanks (森林批大小 / 宿主定秩)
//     bind(blk) / release() / drop()
//     walk_dag(cancel, d, leaves, need, visit) / eval<Ps>(cancel, F, need, ps, on_node, on_step)
//     with_backend<Ps>: 运行时分派, 只在块内 (要真持有格的探针组恒 CPU); 调用方不见后端类型
//   森林消费者 ForestPass<Ps> (与篮子消费者 Ledger.hpp BasketPass 逐件对仗, 构造即定, 契约 need() / init(F, j) / block(F, 块) / finish(j); run_job 驱动):
//     构造 (作用域 + 持有期 + 非空根集 + 探针设参) 即种森林批 + 定后端; need() = 森林批对装载与预算的要求 (调用方按需改了再交 open_job: Search 每趟候选数 / Inspect 整期一块 / Agent 观察另加);
//     块 = bind → 森林批逐张 eval_block (唯一的块内评估: 值域核 → 走 DAG + 各因子根 Stat 进探针; 调仓时刻逐根随 Mode::at); 末块后好根 finish;
//     结局一律按条目: why (坏因) / probes (探针组) / fill (EvalStat) / peak (择时调仓时刻) ⇄ plane (纯表达式根的块上平面, 块后钩子里取)
//   择时 (Result.hpp timed) = 同一作业两趟: 每行一批那一趟的 peak (日内 rIC 峰, 钉住的照钉) → 按调仓时刻再一趟 (Run / Inspect 同一形)
#pragma once

#include "alpha/engine/factors/evaluate/Forest.hpp"
#include "alpha/engine/factors/evaluate/Probe.hpp"
#include "alpha/engine/factors/load/Job.hpp"
#include "alpha/engine/factors/load/Load.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/factor/eval/Cpu.hpp"
#include "lib/factor/eval/Gpu.hpp"
#include "lib/factor/eval/GpuRun.hpp"
#include "lib/factor/expr/Dag.hpp"
#include "lib/factor/expr/Expr.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace alpha::factors {

// ---- 双后端同构: Backend<Cpu> ⇄ Backend<Gpu> ----
struct Cpu {};
struct Gpu {};
template <class B>
class Backend;

template <class D>
class BackendBase {
public:
  base::exec::ForkJoin &ex() const { return ex_; }
  const Block &block() const {
    assert(c_ && "先 bind");
    return *c_;
  }
  template <class Ps, class Node, class Step>
  bool eval(const std::atomic<bool> &cancel, const Forest &F, const uint8_t *need, std::span<Ps> ps, Node &&on_node, Step &&on_step) {
    assert(ps.size() == F.size());
    return self().walk_dag(cancel, F.d, F.leaves, need, [&](int i, double ms) {
      on_node(i, ms);
      if (const std::vector<int> &ks = F.at[static_cast<size_t>(i)]; !ks.empty())
        roots(F, ks, ps, on_step);
      return !cancel.load(std::memory_order_relaxed);
    });
  }

protected:
  explicit BackendBase(base::exec::ForkJoin &ex) : ex_(ex) {}
  D &self() { return static_cast<D &>(*this); }
  // 块上的标签 (同块各根共用; 评估口径逐根在 Ctx::m)
  factor::stat::Labels labels() const {
    const factor::stat::Labels L = labels_of(block().y);
    factor::stat::assert_labels(L, block().s.g.S, false);
    return L;
  }

  base::exec::ForkJoin &ex_;
  const Block *c_ = nullptr;
  const factor::expr::Dag *d_ = nullptr;
  factor::stat::cpu::Workspace w_;
  factor::stat::RankOrder order_;
  std::vector<uint16_t> rx_;
  void drop_ranks() {
    w_ = {};
    order_ = {};
    std::vector<uint16_t>().swap(rx_);
  }
  double rank_bytes() const { return static_cast<double>(order_.bytes() + rx_.capacity() * sizeof(uint16_t)); }

private:
  // 同一节点到根的因子根 ks: 逐根 open → view (Stat 出 RootView) → close
  template <class Ps, class Step>
  void roots(const Forest &F, const std::vector<int> &ks, std::span<Ps> ps, Step &on_step) {
    const factor::stat::Labels L = labels();
    const uint8_t need = Ps::need(block().last);
    if (D::kRanks || (need & kNeedX))
      w_.ensure(block().s.A, ex_.threads());
    for (const int k : ks) {
      Ps &p = ps[static_cast<size_t>(k)];
      const Ctx cx{ex_, block(), L, w_, F.r[static_cast<size_t>(k)].m};
      auto out = p.open(cx);
      out.time = &block().ms.eval;
      if (Ps::kOrderOnly && L.hd.n == 1 && cx.hd(0).row >= 0)
        out.grid = factor::stat::RankGrid::daily(block().s, cx.hd(0).row);
      if ((need & (kNeedRx | kNeedOrder)) || (D::kRanks && (Ps::kRows || out.day || out.rows))) {
        if (const size_t n = out.grid.cells(block().s); rx_.size() < n)
          rx_.resize(n);
        out.rx = rx_.data();
      }
      RootView v = self().view(F, k, cx, need, p, out);
      v.rx = need & kNeedRx ? out.rx : nullptr;
      v.order = need & kNeedOrder ? &order_ : nullptr;
      p.close(cx, v);
      on_step(k);
    }
  }
};

template <>
class Backend<Cpu> : public BackendBase<Backend<Cpu>> {
  friend class BackendBase<Backend<Cpu>>;

public:
  static constexpr const char *kName = "cpu";
  static constexpr int kBatch = 64; // Search 一张森林的候选数上限 (宿主槽池)
  static constexpr bool kRanks = true;

  explicit Backend(base::exec::ForkJoin &ex) : BackendBase(ex) {}

  void bind(const Block &c) { c_ = &c; }
  void drop() {
    hp_ = factor::eval::cpu::HostPool{};
    drop_ranks();
    std::vector<factor::Arena>().swap(sc_);
    std::vector<const factor::HostPlane *>().swap(in_);
  }
  void release() {
    drop();
    c_ = nullptr, d_ = nullptr;
  }
  double host_bytes() const {
    double b = static_cast<double>(hp_.bytes()) + rank_bytes();
    for (const factor::Arena &a : sc_)
      b += static_cast<double>(a.buf.capacity());
    return b;
  }

  template <class Visit>
  bool walk_dag(const std::atomic<bool> &cancel, const factor::expr::Dag &d, std::span<const LeafId> leaves, const uint8_t *need, Visit &&visit) {
    in_ = leaves_of(block(), leaves);
    d_ = &d;
    const Span &sh = c_->s;
    return factor::eval::cpu::walk(ex_, d, in_, hp_, sc_, sh.T, sh.A, sh.g.S, c_->y.gate, need, [&](int i, const auto &, double ms) {
      return visit(i, ms) && !cancel.load(std::memory_order_relaxed);
    });
  }
  const factor::HostPlane *plane(int i) const { return factor::eval::cpu::plane_at(*d_, in_, hp_, i); }

private:
  template <class Ps>
  RootView view(const Forest &F, int k, const Ctx &cx, uint8_t need, Ps &p, factor::stat::StatOut out) {
    const int i = F.d.roots[static_cast<size_t>(k)];
    const factor::stat::Span &s = c_->s;
    const factor::HostPlane *rp = plane(i);
    RootView v;
    const factor::stat::Plane x{rp->v.data(), rp->m.data()};
    auto *order = need & kNeedOrder ? &order_ : nullptr;
    if constexpr (Ps::kRows)
      factor::stat::cpu::evaluate(ex_, x, c_->y.gate, cx.m, s, cx.L, out, w_, order, &p);
    else
      factor::stat::cpu::evaluate(ex_, x, c_->y.gate, cx.m, s, cx.L, out, w_, order);
    v.x = {(need & kNeedX) != 0 ? rp->v.data() : nullptr, (need & kNeedMask) != 0 ? rp->m.data() : nullptr};
    if ((need & kNeedAlpha) != 0) {
      const factor::HostPlane *ap = plane(F.r[k].alpha);
      v.alpha = {ap->v.data(), ap->m.data()};
    }
    return v;
  }

  std::vector<const factor::HostPlane *> in_;
  factor::eval::cpu::HostPool hp_;
  std::vector<factor::Arena> sc_;
};

template <>
class Backend<Gpu> : public BackendBase<Backend<Gpu>> {
  friend class BackendBase<Backend<Gpu>>;

public:
  static constexpr const char *kName = "gpu";
  static constexpr int kBatch = 8; // Search 一张森林的候选数上限 (设备槽池)
  static constexpr bool kRanks = false;

  explicit Backend(base::exec::ForkJoin &ex) : BackendBase(ex) { assert(factor::eval::gpu::available() && "GPU 后端不可用"); }
  ~Backend() { release_vram(); }
  Backend(const Backend &) = delete;
  Backend &operator=(const Backend &) = delete;

  void bind(const Block &c) {
    c_ = &c;
    const size_t n = c.s.n();
    if (n != n_) {
      release_vram();
      session_ = factor::eval::gpu::session_open(n);
      n_ = n;
    }
    if (x_gen_ != c.x_gen) {
      for (auto &[_, e] : x_cache_)
        free_x_.push_back(e.p);
      x_cache_.clear();
      if (!gate_)
        gate_ = factor::eval::gpu::mask_new(session_);
      const Measure elapsed{c.ms.transfer};
      factor::eval::gpu::upload_to(session_, gate_, nullptr, c.y.gate);
      x_gen_ = c.x_gen;
    }
  }
  void drop() {
    drop_ranks();
    std::vector<factor::stat::Row>().swap(rows_);
    std::vector<float>().swap(xv_);
    std::vector<uint8_t>().swap(mask_);
    std::vector<float>().swap(av_);
    std::vector<uint8_t>().swap(am_);
  }
  void release() {
    release_vram();
    drop();
    c_ = nullptr, d_ = nullptr;
  }
  double host_bytes() const {
    return rank_bytes() + static_cast<double>(rows_.capacity()) * sizeof(factor::stat::Row) +
           static_cast<double>(xv_.capacity() + av_.capacity()) * sizeof(float) + static_cast<double>(mask_.capacity() + am_.capacity());
  }
  double vram_bytes() const {
    if (!session_)
      return 0.0;
    return static_cast<double>(factor::eval::gpu::session_bytes(session_) + dp_.bytes(n_) + (gate_ ? n_ : 0) + (x_cache_.size() + free_x_.size()) * (sizeof(float) + 1) * n_ +
                               factor::eval::gpu::stat_bytes(stat_));
  }

  // 同形块切换作业时, 先还掉不在新预算里的根槽和候选会话, 再装新叶。
  void prepare(std::span<const Forest> fs, bool stat) {
    const rule::Holds hd = stat ? c_->y.hd : rule::Holds{};
    if (stat_ && !matches(hd, fs.front().candidates)) {
      factor::eval::gpu::stat_close(stat_);
      stat_ = nullptr;
    }
    size_t slots = 0;
    for (const Forest &f : fs)
      slots = std::max(slots, static_cast<size_t>(f.d.n_slots));
    while (dp_.slots.size() > slots) {
      free_x_.push_back(dp_.slots.back());
      dp_.slots.pop_back();
    }
  }

  template <class Visit>
  bool walk_dag(const std::atomic<bool> &cancel, const factor::expr::Dag &d, std::span<const LeafId> leaves, const uint8_t *need, Visit &&visit) {
    inputs(leaves);
    if (d.n_slots > static_cast<int>(dp_.slots.size()))
      evict_unused_x((static_cast<size_t>(d.n_slots) - dp_.slots.size()) * (sizeof(float) + 1) * n_);
    d_ = &d;
    const Span &sh = c_->s;
    return factor::eval::gpu::walk(session_, d, dev_, dp_, sh.T, sh.A, sh.g.S, gate_, need, [&](int i, const auto &, double ms) {
      return visit(i, ms) && !cancel.load(std::memory_order_relaxed);
    });
  }

  // 同口径候选的根槽同时存活, 一个批核产出 [候选][档][块统计日]。
  void candidates(const Forest &f, std::span<Probes<HoldP>> ps, std::span<const std::string> dead) {
    namespace st = factor::stat;
    const st::Labels lab = labels();
    const Span &s = c_->s;
    const factor::eval::gpu::DevPlane *x[kBatch];
    int count = 0;
    for (size_t i = 0; i < ps.size(); ++i)
      if (dead[i].empty())
        x[count++] = at(f.d.roots[i]);
    assert(count > 0 && count <= f.candidates && f.candidates <= kBatch);
    session(lab, true, f.candidates);
    auto &time = c_->ms.eval;
    const auto before = time;
    const Measure elapsed{c_->ms.transfer};
    const size_t D = s.days(), H = lab.hd.n;
    std::vector<st::Sum> days(count * H * D);
    factor::eval::gpu::stat_batch(stat_, x, count, gate_, f.r.front().m, s, {.day = days.data(), .time = &time});
    c_->ms.transfer -= (time.rank - before.rank) + (time.stat - before.stat);
    const st::Sum *src = days.data();
    for (size_t i = 0; i < ps.size(); ++i) {
      if (!dead[i].empty())
        continue;
      const Ctx cx{ex_, *c_, lab, w_, f.r[i].m};
      const auto out = ps[i].open(cx);
      for (size_t h = 0; h < H; ++h, src += D)
        std::copy_n(src, D, out.day + h * out.pitch);
      ps[i].close(cx, {});
    }
  }

private:
  struct LeafEntry {
    factor::eval::gpu::DevPlane *p = nullptr;
    uint64_t tick = 0;
    bool pinned = false;
  };

  factor::eval::gpu::DevPlane *pop_lru() {
    auto lru = x_cache_.end();
    for (auto it = x_cache_.begin(); it != x_cache_.end(); ++it)
      if (!it->second.pinned && (lru == x_cache_.end() || it->second.tick < lru->second.tick))
        lru = it;
    if (lru == x_cache_.end())
      return nullptr;
    factor::eval::gpu::DevPlane *p = lru->second.p;
    x_cache_.erase(lru);
    return p;
  }
  void evict_unused_x(size_t need_bytes) {
    if (!session_ || need_bytes == 0)
      return;
    size_t vfree = 0, vtotal = 0;
    factor::eval::gpu::mem_info(&vfree, &vtotal);
    const size_t unit = (sizeof(float) + 1) * n_;
    while (static_cast<double>(need_bytes) > 0.9 * static_cast<double>(vfree)) {
      if (!free_x_.empty()) {
        factor::eval::gpu::plane_del(session_, free_x_.back());
        free_x_.pop_back();
        vfree += unit;
        continue;
      }
      factor::eval::gpu::DevPlane *p = pop_lru();
      if (!p)
        break;
      factor::eval::gpu::plane_del(session_, p);
      vfree += unit;
    }
  }
  void inputs(std::span<const LeafId> leaves) {
    assert(c_ && session_ && "先 bind");
    for (auto &[_, e] : x_cache_)
      e.pinned = false;
    size_t miss = 0;
    for (const LeafId id : leaves)
      if (const auto it = x_cache_.find(id); it != x_cache_.end())
        it->second.pinned = true, it->second.tick = ++x_tick_;
      else
        ++miss;
    if (miss > free_x_.size()) {
      size_t vfree = 0, vtotal = 0;
      factor::eval::gpu::mem_info(&vfree, &vtotal);
      const size_t unit = (sizeof(float) + 1) * n_;
      while (miss > free_x_.size() && static_cast<double>((miss - free_x_.size()) * unit) > 0.9 * static_cast<double>(vfree)) {
        factor::eval::gpu::DevPlane *p = pop_lru();
        if (!p)
          break;
        free_x_.push_back(p);
      }
      while (free_x_.size() < miss)
        free_x_.push_back(factor::eval::gpu::plane_new(session_));
    }
    dev_.clear();
    dev_.reserve(leaves.size());
    for (const LeafId id : leaves) {
      if (const auto it = x_cache_.find(id); it != x_cache_.end()) {
        dev_.push_back(it->second.p);
        continue;
      }
      factor::eval::gpu::DevPlane *p = free_x_.back();
      free_x_.pop_back();
      const Leaf *lf = c_->x.find(id);
      assert(lf && "叶不在块上 (Job::x)");
      const Measure elapsed{c_->ms.transfer};
      factor::eval::gpu::upload_to(session_, p, lf->v.data(), lf->m.data());
      x_cache_.emplace(id, LeafEntry{p, ++x_tick_, true});
      dev_.push_back(p);
    }
  }
  void release_vram() {
    dp_.release();
    if (stat_)
      factor::eval::gpu::stat_close(stat_);
    stat_ = nullptr, st_gen_ = 0;
    if (session_) {
      if (gate_)
        factor::eval::gpu::plane_del(session_, gate_);
      for (auto &[_, e] : x_cache_)
        factor::eval::gpu::plane_del(session_, e.p);
      for (factor::eval::gpu::DevPlane *p : free_x_)
        factor::eval::gpu::plane_del(session_, p);
      factor::eval::gpu::session_close(session_);
    }
    session_ = nullptr, gate_ = nullptr;
    x_cache_.clear(), free_x_.clear(), dev_.clear();
    n_ = 0, x_gen_ = 0;
  }

  const factor::eval::gpu::DevPlane *at(int i) const { return factor::eval::gpu::plane_at(*d_, dev_, dp_, i); }

  bool matches(const rule::Holds &hd, int candidates) const {
    const Span &s = c_->s;
    return stat_ && st_T_ == s.T && st_A_ == s.A && st_seg_ == s.g.S && st_hd_ == hd && st_candidates_ == candidates;
  }

  // 同块各张森林共用标签和候选工作区, 尾批不缩容量。
  void session(const factor::stat::Labels &labels, bool stat, int candidates = 1) {
    const rule::Holds hd = stat ? labels.hd : rule::Holds{};
    const Span &sh = c_->s;
    if (!matches(hd, candidates)) {
      if (stat_)
        factor::eval::gpu::stat_close(stat_);
      evict_unused_x((7 * hd.n + 2 + 2 * candidates) * n_ + hd.n * (2 * sizeof(float) * sh.T + sizeof(factor::stat::Sum) * candidates * (sh.T / sh.g.S)));
      stat_ = factor::eval::gpu::stat_open(sh, candidates, hd);
      st_candidates_ = candidates;
      st_T_ = sh.T, st_A_ = sh.A, st_seg_ = sh.g.S, st_hd_ = hd, st_gen_ = 0;
    }
    if (stat && st_gen_ != c_->gen) {
      double prep = 0;
      const Measure elapsed{c_->ms.transfer};
      factor::eval::gpu::stat_load(stat_, labels, &prep);
      c_->ms.transfer -= prep;
      c_->ms.eval.rank += prep;
      st_gen_ = c_->gen;
    }
  }

  template <class Ps>
  RootView view(const Forest &F, int k, const Ctx &cx, uint8_t need, Ps &p, factor::stat::StatOut out) {
    static_assert(!Ps::kCells, "真持有格只在宿主行核里交");
    session(cx.L, Ps::kStat);
    RootView v;
    const factor::stat::Span &s = c_->s;
    const int H = cx.L.hd.n;
    const size_t n = s.n();
    const int i = F.d.roots[static_cast<size_t>(k)];
    // 整行已含 rIC, 回传一次, 按日交给探针时顺带落薄平面。
    auto dst = out;
    if constexpr (Ps::kRows) {
      rows_.resize(static_cast<size_t>(H) * s.rows());
      dst.rows = rows_.data(), dst.ric = nullptr;
    }
    {
      // 设备出口分配及同步回传的 wall 扣掉同一趟的核时间。
      const auto before = *dst.time;
      const Measure elapsed{c_->ms.transfer};
      factor::eval::gpu::stat_eval(stat_, at(i), gate_, cx.m, s, dst);
      c_->ms.transfer -= (dst.time->rank - before.rank) + (dst.time->stat - before.stat);
    }
    if (need & kNeedOrder) {
      const Measure elapsed{c_->ms.eval.rank};
      factor::stat::cpu::order_ranks(ex_, s, out.rx, out.grid, order_);
    }
    if constexpr (Ps::kRows)
      ex_.rows(s.days(), [&](int d0, int d1, int) {
        for (int t = s.t_lo + d0 * s.g.S; t < s.t_lo + d1 * s.g.S; ++t)
          for (int hi = 0; hi < H; ++hi) {
            const size_t at = static_cast<size_t>(hi) * s.rows() + (t - s.t_lo);
            out.land(at, rows_[at]);
            p.row(hi, t, rows_[at]);
          }
      });
    const auto read = [&](int node, std::vector<float> &values, std::vector<uint8_t> &mask, bool want_v, bool want_m) -> factor::stat::Plane {
      const auto &nd = F.d.nodes[node];
      if (nd.op < 0) {
        const auto *src = c_->x.find(F.leaves[nd.feature]);
        return {want_v ? src->v.data() : nullptr, want_m ? src->m.data() : nullptr};
      }
      if (want_v)
        values.resize(n);
      if (want_m)
        mask.resize(n);
      float *x = want_v ? values.data() : nullptr;
      uint8_t *m = want_m ? mask.data() : nullptr;
      const Measure elapsed{c_->ms.transfer};
      factor::eval::gpu::download(session_, at(node), x, m);
      return {x, m};
    };
    if (need & kNeedAlpha)
      v.alpha = read(F.r[k].alpha, av_, am_, true, true);
    if (need & (kNeedX | kNeedMask))
      v.x = v.alpha.m && F.r[k].alpha == i ? v.alpha : read(i, xv_, mask_, need & kNeedX, need & kNeedMask);
    return v;
  }

  size_t n_ = 0;
  uint64_t x_gen_ = 0, x_tick_ = 0;
  factor::eval::gpu::Session *session_ = nullptr;
  factor::eval::gpu::DevPlane *gate_ = nullptr;
  std::map<LeafId, LeafEntry> x_cache_;
  std::vector<factor::eval::gpu::DevPlane *> free_x_;
  std::vector<const factor::eval::gpu::DevPlane *> dev_;
  factor::eval::gpu::DevPool dp_;

  factor::eval::gpu::StatSession *stat_ = nullptr;
  int st_T_ = 0, st_A_ = 0, st_seg_ = 0, st_candidates_ = 0;
  rule::Holds st_hd_{};
  uint64_t st_gen_ = 0;

  std::vector<factor::stat::Row> rows_;
  std::vector<float> xv_;
  std::vector<uint8_t> mask_;
  std::vector<float> av_;
  std::vector<uint8_t> am_;
};

// Store 内常驻的双后端环境 (须在 Lease 内访问)
struct EngineSpace final : ExecSpace {
  Backend<Cpu> cpu;
  std::optional<Backend<Gpu>> gpu;
  explicit EngineSpace(base::exec::ForkJoin &ex) : cpu(ex) {}
  Backend<Gpu> &gpu_of(base::exec::ForkJoin &ex) {
    if (!gpu)
      gpu.emplace(ex);
    return *gpu;
  }
  double host_bytes() const override { return cpu.host_bytes() + (gpu ? gpu->host_bytes() : 0.0); }
  double vram_bytes() const override { return gpu ? gpu->vram_bytes() : 0.0; }
  void drop_host() override {
    cpu.drop();
    if (gpu)
      gpu->drop();
  }
  void clear() override {
    cpu.release();
    if (gpu)
      gpu->release();
  }
};

EngineSpace &engine_space(Store &S);

// 真持有格由宿主行核直写 StatOut::held, 其余按 gpu 分派。
template <class Ps, class Fn>
auto with_backend(Lease &F, bool gpu, Fn &&fn) {
  EngineSpace &es = engine_space(F.S);
  if constexpr (!Ps::kCells)
    if (gpu)
      return fn(es.gpu_of(F.S.ex));
  return fn(es.cpu);
}
inline const char *backend_name(bool gpu) { return gpu ? Backend<Gpu>::kName : Backend<Cpu>::kName; }
inline int batch_of(bool gpu) { return gpu ? Backend<Gpu>::kBatch : Backend<Cpu>::kBatch; }

// ---- 森林消费者 ForestPass (⇄ BasketPass) ----
// 值域核: dead [d.roots] 进出 (已坏的根不再核, 新坏的填因); need [节点] = 好根子树; → 好根数
int plan_forest(base::exec::ForkJoin &ex, const Block &c, const Forest &F, std::span<std::string> dead, std::vector<uint8_t> &need);

// 唯一的块内评估 (先 bind): 值域核 → 走 DAG + 各好因子根 Stat 进探针 ps [F.size()]; ms[k] += 因子根 k 子树算子 wall.
//   进度: 本森林 = 要算的算子节点 + 好因子根
template <class E, class Ps>
Rc eval_block(E &eng, Lease &F, const Block &c, const Forest &Fr, std::span<std::string> dead, std::span<Ps> ps, std::span<double> ms) {
  assert(ps.size() == Fr.size() && ms.size() == Fr.size() && dead.size() == Fr.d.roots.size());
  const std::vector<factor::expr::DagNode> &nd = Fr.d.nodes;
  std::vector<uint8_t> need;
  if (plan_forest(eng.ex(), c, Fr, dead, need) == 0)
    return Rc::Ok;
  size_t n = 0;
  for (size_t i = 0; i < nd.size(); ++i)
    n += need[i] && nd[i].op >= 0;
  for (size_t k = 0; k < Fr.size(); ++k)
    n += dead[k].empty();
  F.progress.begin(base::Phase::Running, n);
  std::vector<double> wall(nd.size(), 0.0);
  const auto node = [&](int i, double t) {
    if (nd[static_cast<size_t>(i)].op < 0)
      return;
    wall[static_cast<size_t>(i)] += t;
    c.ms.dag += t;
    F.progress.publish(1);
  };
  const bool ok = [&] {
    if constexpr (std::is_same_v<E, Backend<Gpu>> && std::is_same_v<Ps, Probes<HoldP>>) {
      if (Fr.candidates > 1) {
        if (!eng.walk_dag(F.cancel, Fr.d, Fr.leaves, need.data(), [&](int i, double t) {
              node(i, t);
              return true;
            }))
          return false;
        eng.candidates(Fr, ps, dead);
        F.progress.publish(std::ranges::count_if(dead, [](const auto &why) { return why.empty(); }));
        return true;
      }
    }
    return eng.eval(F.cancel, Fr, need.data(), ps, node, [&](int) { F.progress.publish(1); });
  }();
  for (size_t k = 0; k < Fr.size(); ++k)
    if (dead[k].empty())
      for (const int i : Fr.sub[k])
        ms[k] += wall[static_cast<size_t>(i)];
  return ok ? Rc::Ok : Rc::Cancel;
}

// 探针设参缺省: 无
struct NoSet {
  template <class P>
  void operator()(P &) const {}
};

// 森林的块消费者 + 森林作业的全部状态 (⇄ BasketPass; 构造即定, 契约 need() / init(F, j) / block(F, 块) / finish(j), run_job 驱动):
//   构造: 作用域 sc + 持有期 hd + 非空根集 rs (条目: 因子根 ⇄ 纯表达式根) + 探针设参 set (每个因子根的探针组一份, 评前设参数字段) → 种森林批 + 定后端
//     (要格的探针组 / 有纯表达式根 → CPU, 否则按作用域). 作业可按别的需求先开, 本消费者直接跑: Search 的候选 (模板的 need) / 择时第二趟 (第一趟的).
//   结局一律按条目 e (Roots::add 的返回): why (坏因) / probes (探针组) / fill (EvalStat) / peak (择时调仓时刻) ⇄ plane (纯表达式根的块上平面, 块后钩子里取).
//   森林批 = 根号相接的若干张森林, 因子根依次对上探针组; 纯表达式根只在末张之末. 块 = 按后端 bind → 森林批逐张 eval_block; 因子根全坏 = Broken
template <class Ps>
class ForestPass {
public:
  template <class Set = NoSet>
  ForestPass(const FactorScope &sc, const rule::Holds &hd, Roots rs, Set &&set = {})
      : sc_(sc), hd_(hd), roots_(std::move(rs)), gpu_(sc.gpu && !Ps::kCells && roots_.plain.empty()),
        fs_(roots_.plant(*sc.ft, batch_of(gpu_), Ps::need(true) & kNeedX)), ps_(roots_.r.size()) {
    assert(hd_.n > 0 && !fs_.empty() && "森林须有根");
    if constexpr (std::is_same_v<Ps, Probes<HoldP>>)
      if (gpu_ && ps_.size() > 1 && std::ranges::all_of(roots_.r, [&](const Root &r) { return r.m == roots_.r.front().m; }))
        batch_stat(static_cast<int>(fs_.front().size()));
    for (Ps &p : ps_)
      set(p);
  }
  bool single_stat() {
    if (fs_.front().candidates == 1)
      return false;
    batch_stat(1);
    return true;
  }
  // 严格域叶必须按全库轴检查, 不能因为越界值在本块池外而跳过 Broken。
  bool checks_full_axis() const {
    for (const Forest &f : fs_)
      for (const auto &n : f.d.nodes) {
        if (n.op < 0 || n.fu.n)
          continue;
        for (int i = 0; i < n.n_in; ++i)
          if (f.d.nodes[n.in[i]].op < 0 && factor::dom_strict(factor::expr::in_of(factor::expr::kOps[n.op], i)))
            return true;
      }
    return false;
  }

  // 森林批的需求: X 叶 = 各张之并, 每格工作量 / 显存 = 各张之最; 探针常驻按因子根数 R (0 = 只有纯表达式根: 不装标签秩, 前带只够回看), 前带按本森林的回看.
  //   调用方按需改了再交 open_job (Search 每趟候选数与模板回看 / Inspect 整期一块 / Agent 观察另加)
  Need need() const { return need(gpu_); }
  Need need(bool gpu) const {
    assert(!gpu || gpu_);
    const int R = static_cast<int>(ps_.size()), look = roots_.look(sc_.ft->seg);
    const FeatureTable &ft = *sc_.ft;
    const int H = R && Ps::kStat ? hd_.n : 0;
    const uint8_t bits = R ? Ps::need(true) : 0;
    Need n{.y = {.hd = hd_, .imp = Ps::imp, .ry = H && !gpu},
           .bands = R ? bands_of(look, hd_, ft.seg) : Bands{.front = (look + ft.seg - 1) / ft.seg}};
    for (const Ps &p : ps_)
      n.fixed = n.fixed + p.bytes(hd_.n);
    for (const Forest &f : fs_) {
      for (const LeafId id : f.leaves)
        if (std::ranges::find(n.x, id) == n.x.end())
          n.x.push_back(id);
      if (gpu)
        n.dev.cell = std::max(n.dev.cell, kPlaneBytes * (f.d.features.size() + f.d.n_slots));
      else
        n.work.cell = std::max(n.work.cell, kPlaneBytes * f.d.n_slots);
    }
    // 同一张工作平面跨根复用。只有各根均固定调仓时, 才按每日一行排预算。
    const bool daily = Ps::kOrderOnly && hd_.n == 1 && std::ranges::all_of(roots_.r, [&](const Root &r) { return r.m.at.r[hd_.k[0]] >= 0; });
    const double frac = daily ? 1.0 / ft.seg : 1.0;
    const double ranks = frac * sizeof(uint16_t);
    if ((bits & (kNeedRx | kNeedOrder)) || (!gpu && (bits & (kNeedRows | kNeedDay))))
      n.work.cell += ranks;
    if (bits & kNeedOrder)
      n.work = n.work + Bytes{.cell = ranks, .row = frac * sizeof(int)};
    if (bits & kNeedRic)
      n.work.row += static_cast<double>(R) * H * sizeof(float);
    if (gpu) {
      const int candidates = fs_.front().candidates;
      n.work.cell += ((bits & kNeedX) ? sizeof(float) : 0) + ((bits & kNeedMask) ? sizeof(uint8_t) : 0) + ((bits & kNeedAlpha) ? kPlaneBytes : 0);
      n.dev.cell += candidates * ranks + 3.0 + 7.0 * H; // 门控、成交码、暂存与各档标签
      n.dev.row = 2.0 * H * sizeof(float);              // mk / cap
      if (Ps::kRows) {
        n.work.row += H * sizeof(factor::stat::Row);
        n.dev.row += H * sizeof(factor::stat::Row);
      } else if (bits & kNeedRic)
        n.dev.row += H * sizeof(float);
      if (bits & kNeedDay)
        n.dev.day = candidates * H * sizeof(factor::stat::Sum);
      if (candidates > 1)
        n.work.day += n.dev.day;
    } else
      n.work.cell += 1.0; // 宿主暂存
    return n;
  }
  Rc init(Lease &, const Job &j) {
    gpu_ = gpu_ && !j.n.dev.empty();
    size_t n = 0;
    for (const Forest &Fr : fs_)
      n += Fr.d.roots.size();
    assert(n == roots_.r.size() + roots_.plain.size());
    dead_.assign(n, {});
    ms_.assign(ps_.size(), 0.0);
    scope_ = stat_scope(*j.sc, j.dm, backend_name(gpu_));
    for (Ps &p : ps_)
      p.init(j);
    return Rc::Ok;
  }
  Rc block(Lease &F, const Block &c) {
    return with_backend<Ps>(F, gpu_, [&](auto &eng) {
      eng.bind(c);
      if constexpr (std::is_same_v<std::remove_cvref_t<decltype(eng)>, Backend<Gpu>>)
        eng.prepare(fs_, Ps::kStat);
      for (size_t b0 = 0, i = 0; const Forest &Fr : fs_) {
        F.progress.at(base::ProgressLevel::Forest, ++i, fs_.size());
        const size_t m = Fr.size();
        if (eval_block(eng, F, c, Fr, std::span(dead_).subspan(b0, Fr.d.roots.size()), std::span(ps_).subspan(b0, m), std::span(ms_).subspan(b0, m)) != Rc::Ok)
          return Rc::Cancel;
        b0 += m;
      }
      const auto R = static_cast<std::ptrdiff_t>(ps_.size());
      if (R > 0 && std::none_of(dead_.begin(), dead_.begin() + R, [](const std::string &s) { return s.empty(); }))
        return Rc::Broken;
      return Rc::Ok;
    });
  }
  void finish(const Job &j) {
    for (size_t k = 0; k < ps_.size(); ++k)
      if (dead_[k].empty())
        ps_[k].finish(j);
  }

  // 条目 e 的坏因 (空 = 好根; 作业没成 = 作业的 why); rc = 这一趟的结局
  std::string why(int e, Rc rc, const Job &j) const {
    const size_t k = root(e);
    return k < dead_.size() && !dead_[k].empty() ? dead_[k] : rc == Rc::Ok ? std::string()
                                                                           : j.why;
  }
  // 因子条目 e 的探针组 (构造时设参, 评完取产出)
  Ps &probes(int e) { return ps_[factor_root(e)]; }
  const Ps &probes(int e) const { return ps_[factor_root(e)]; }
  double eval_ms(int e) const { return ms_[factor_root(e)]; }
  size_t root_count() const { return ps_.size(); }
  std::span<Ps> all_probes() { return ps_; }
  // 好的因子条目 e 的 EvalStat (Ps = EvalProbes<...>, 作业跑完之后): 探针组填, 作用域与子树 wall 由本消费者补
  const Tod &tod(int e) const { return probes(e).template at<IcPdfP>().tod; }
  // 择时只改变调仓行，日内 rIC 始终取第一趟的全部开仓行。
  void fill(int e, const Job &j, EvalStat &st, const Tod *all_rows = nullptr) const {
    const size_t k = factor_root(e);
    ps_[k].fill(j, st, all_rows);
    st.scope = scope_;
    st.eval_ms = ms_[k];
  }
  // 好的因子条目 e 的择时调仓时刻 (Ps 含 IcPdfP, 每行一批那一趟跑完之后): 日内 rIC 峰 (Probe peak_rows; 钉住的档照钉 pin)
  rule::HoldRows peak(int e, const rule::HoldRows &pin = {}) const { return peak_rows(tod(e), hd_, pin); }
  // 纯表达式条目 e 在刚评完的块上的平面 (块后钩子里取; 坏根 = nullptr). 纯表达式根在末张之末, 宿主槽保根 (恒 CPU)
  const factor::HostPlane *plane(Lease &F, int e) const {
    const size_t R = roots_.r.size(), k = root(e);
    assert(!gpu_ && k >= R && k < dead_.size() && "纯表达式条目");
    if (!dead_[k].empty())
      return nullptr;
    const Forest &Fr = fs_.back();
    return engine_space(F.S).cpu.plane(Fr.d.roots[k - R + Fr.size()]);
  }

private:
  void batch_stat(int count) {
    assert(roots_.plain.empty() && count > 0);
    for (Forest &f : fs_) {
      f.candidates = count;
      factor::expr::plan(f.d, count > 1);
    }
  }
  size_t root(int e) const { return static_cast<size_t>(roots_.of[static_cast<size_t>(e)]); }
  size_t factor_root(int e) const {
    const size_t k = root(e);
    assert(k < ps_.size() && "因子条目");
    return k;
  }

  const FactorScope &sc_;
  rule::Holds hd_;
  Roots roots_;
  bool gpu_;
  std::vector<Forest> fs_;        // 森林批 (每张 ≤ batch_of 个因子根)
  std::vector<Ps> ps_;            // [因子根] 探针组
  std::vector<std::string> dead_; // [根] 坏因 (空 = 好根)
  std::vector<double> ms_;        // [因子根] 子树算子 wall (各块累加)
  StatScope scope_;
};

} // namespace alpha::factors
