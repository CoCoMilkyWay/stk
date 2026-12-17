// Engine — 因子评估引擎 (Run / Search / Inspect / Portfolio / Agent 观察共用; 作业层 open_job ⇄ run_job 在 Load, 篮子消费者在 Ledger):
//   森林 Forest: 去重算子 DAG + 一次性解析的 LeafId 表 + 因子根 (逐根评估口径 Mode, 经 Stat) + 可选纯表达式根 (直取平面, 不经 Stat);
//     根集 Roots 登记 (因子根按 规范串 × 口径 去重, 纯表达式根随后) 后种成森林批 (每张 ≤ kBatch 个因子根, 纯表达式根在末张之末).
//   双后端同构 Backend<Cpu | Gpu> (挂在进程唯一 Store::exec 上跨文件 / 跨趟常驻复用, 内存与显存纳入 Store 统一预算):
//     budget(d, H) / kBatch / kRanks
//     bind(blk) / release() / drop()
//     walk_dag(cancel, d, leaves, need, visit) / eval<Ps>(cancel, F, need, ps, on_node, on_step)
//     with_backend<Ps>: 运行时分派, 只在块内 (要真持有格的探针组恒 CPU); 调用方不见后端类型
//   森林消费者 (与篮子消费者 Ledger.hpp BasketPass 逐件对仗, 契约 need(sc) / init(F, j) / block(F, 块) / finish(j); run_job 驱动):
//     forest_need    → 森林批对装载与预算的要求 (⇄ BasketPass::need; Search 首块定参前按模板占位森林直接调)
//     eval_block     → 一块一森林: 值域核 → 走 DAG + 各因子根 Stat 进探针 (唯一的块内评估); 择时根 (Root::peak, 只整期一块) 先全部行评一趟取日内 rIC,
//                      定各持有期的调仓时刻 (peak_rows) 后再评给探针: DAG 只走一遍
//     ForestPass<Ps> = 块消费者 + 森林作业的全部状态: 根集 → 种森林批 + 定后端 (need / init 谁先谁种, 只种一次) → 探针组 ps + 各根结局 (each / cause / fill) + 纯表达式根的块上平面 plane;
//                      块 = bind → 森林批逐张 eval_block; 末块后好根 finish
#pragma once

#include "factor/EvalCpu.hpp"
#include "factor/EvalGpu.hpp"
#include "factor/GpuRun.hpp"
#include "factor/Search/Space.hpp" // lookback
#include "gui/engine/Probe.hpp"
#include "misc/exec.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <deque>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Engine {

// ---- 森林: 因子根 + 可选纯表达式根 + LeafId 一步到位 ----
struct Root {
  const factor::expr::Expr *e = nullptr;
  factor::stat::Mode m; // 评估口径 (口径 / 方向 = 规范串的方向记号 / 收益口径 = 因子文件 type / 调仓时刻; Stat 契约【视图】)
  bool peak = false;    // 择时 (FactorRef::peak): 块内先评全部行定 m.at, 探针只见择时后的
};

struct Forest {
  factor::Dag d;
  std::vector<LeafId> leaves;        // d.feats 对应的 LeafId
  std::vector<Root> r;               // [k] 因子根 ↔ d.roots[k] (k < r.size()); 其后 d.roots[r.size()..] 为纯表达式根
  std::vector<std::vector<int>> at;  // [node] → 因子根 k
  std::vector<std::vector<int>> sub; // [根] → 子树节点 (种时一次; 值域核 / 子树 wall 逐块复用)
  size_t size() const { return r.size(); }
};

// 纯表达式根的平面在走完后按根取 → 有纯表达式根即保根槽 (Dag.hpp keep_roots)
inline Forest plant_forest(const FeatureTable &ft, std::span<const Root> rs, std::span<const factor::expr::Expr *const> plain = {}, bool fuse = true) {
  assert(!rs.empty() || !plain.empty());
  std::vector<const factor::expr::Expr *> es;
  es.reserve(rs.size() + plain.size());
  for (const Root &x : rs)
    es.push_back(x.e);
  for (const factor::expr::Expr *e : plain)
    es.push_back(e);
  Forest o{factor::build_forest(es, !plain.empty(), fuse), {}, {rs.begin(), rs.end()}, {}, {}};
  o.leaves = ft.x.ids(o.d.feats);
  o.at.resize(o.d.nodes.size());
  for (size_t k = 0; k < o.r.size(); ++k) {
    const int i = o.d.roots[k];
    assert(o.d.nodes[static_cast<size_t>(i)].op >= 0 && o.d.nodes[static_cast<size_t>(i)].n_in >= 1 && "因子根须是归一算子");
    o.at[static_cast<size_t>(i)].push_back(static_cast<int>(k));
  }
  for (const int i : o.d.roots)
    o.sub.push_back(o.d.subtree(i));
  return o;
}

// 回看行数 = 各根表达式 lookback 的最大值 (因子根 + 纯表达式根)
inline int look_of(std::span<const Root> rs, std::span<const factor::expr::Expr *const> plain, int seg) {
  int look = 0;
  for (const Root &r : rs)
    look = std::max(look, factor::search::space::lookback(*r.e, seg));
  for (const factor::expr::Expr *e : plain)
    look = std::max(look, factor::search::space::lookback(*e, seg));
  return look;
}

// 根集: 因子根 r (按 规范串 (含方向) × 口径 × 调仓时刻 / 择时 去重, 式子自持 es) ⇄ 纯表达式根 plain (式子由调用方持有; 只取平面不经 Stat; 在全部因子根之后);
//   条目 e = 第 e 次 add → 其根 of[e]; 根号 = 森林批依次的根序
struct Roots {
  std::deque<factor::expr::Expr> es;
  std::vector<Root> r;
  std::vector<const factor::expr::Expr *> plain;
  std::vector<int> of;
  // 因子根 (规范串 / 口径 / 收益口径 / 调仓时刻 / 择时; 方向随规范串) → 是否新根
  bool add(const FeatureTable &ft, const FactorRef &x) {
    assert(plain.empty() && "因子根在纯表达式根之前");
    assert((!x.peak || x.at == HoldRows{}) && "择时根的调仓时刻块内现定");
    size_t k = 0;
    while (k < r.size() && (r[k].e->canon != x.expr || r[k].m.f != x.frame || r[k].m.r != x.ret || !(r[k].m.at == x.at) || r[k].peak != x.peak))
      ++k;
    of.push_back(static_cast<int>(k));
    if (k < r.size())
      return false;
    const factor::expr::Expr &e = es.emplace_back(ft.reparse(x.expr));
    r.push_back({&e, {x.frame, factor::expr::dir_of(e), x.ret, x.at}, x.peak});
    return true;
  }
  // 纯表达式根 e → 其根号
  int add_plain(const factor::expr::Expr &e) {
    assert(!e.neg && "纯表达式根只取平面, 不带方向");
    plain.push_back(&e);
    return static_cast<int>(r.size() + plain.size() - 1);
  }
  int look(int seg) const { return look_of(r, plain, seg); }
  // 种成森林批: 因子根每张 ≤ batch 根, 纯表达式根在末张之末 (无根 = 无森林)
  std::vector<Forest> plant(const FeatureTable &ft, int batch) const {
    const size_t R = r.size(), b = static_cast<size_t>(batch), n = std::max((R + b - 1) / b, plain.empty() ? size_t{0} : size_t{1});
    std::vector<Forest> fs;
    for (size_t i = 0; i < n; ++i) {
      const size_t b0 = i * b;
      fs.push_back(plant_forest(ft, std::span<const Root>(r).subspan(b0, std::min(b, R - b0)),
                                i + 1 == n ? std::span<const factor::expr::Expr *const>(plain) : std::span<const factor::expr::Expr *const>{}));
    }
    return fs;
  }
};

// 只收逐行 rIC 的行 sink (择时那一趟, CPU 行核): ric[i·T + t] (不 ok = NaN)
struct RicRows {
  float *ric = nullptr;
  int T = 0;
  void row(int i, int t, const factor::stat::Row &r) const { ric[static_cast<size_t>(i) * T + t] = r.ok ? r.ric : std::numeric_limits<float>::quiet_NaN(); }
};

// ---- 双后端同构: Backend<Cpu> ⇄ Backend<Gpu> ----
struct Cpu {};
struct Gpu {};
template <class B>
class Backend;

template <class D>
class BackendBase {
public:
  misc::exec::ForkJoin &ex() const { return ex_; }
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
  explicit BackendBase(misc::exec::ForkJoin &ex) : ex_(ex) {}
  D &self() { return static_cast<D &>(*this); }
  // 块上的标签 (同块各根共用; 评估口径逐根在 Ctx::m)
  factor::stat::Labels labels() const {
    const factor::stat::Labels L = labels_of(block().y);
    factor::stat::assert_labels(L, block().s.g.S, false);
    return L;
  }

  // 择时那一趟的逐行 rIC ric [H][T] (不 ok = NaN) → 本块统计行折进 tod_
  void fold_tod(const std::vector<float> &ric, int H) {
    const Span &s = block().s;
    tod_.reset(H, s.g.S);
    for (int hi = 0; hi < H; ++hi)
      for (int t = s.t_lo; t < s.t_hi(); ++t)
        tod_.add(hi, t, ric[static_cast<size_t>(hi) * s.T + t]);
  }

  misc::exec::ForkJoin &ex_;
  const Block *c_ = nullptr;
  const factor::Dag *d_ = nullptr;
  Tod tod_; // 择时根的日内 rIC (当前根)

private:
  // 同一节点到根的因子根 ks: 逐根 [择时: 全部行评一趟 → 日内 rIC 定调仓时刻] → open → view (Stat 出 RootView) → close
  template <class Ps, class Step>
  void roots(const Forest &F, const std::vector<int> &ks, std::span<Ps> ps, Step &on_step) {
    const factor::stat::Labels L = labels();
    factor::cpu::stat::Workspace *w = self().work();
    const uint8_t need = Ps::need_at(block().last);
    for (const int k : ks) {
      Ps &p = ps[static_cast<size_t>(k)];
      const Root &rt = F.r[static_cast<size_t>(k)];
      Ctx cx{ex_, block(), L, w, rt.m};
      if (rt.peak) {
        assert(block().k == 0 && block().last && "择时只在整期一块的作业里 (调仓时刻要看全期)");
        self().tod(F, k, cx);
        cx.m.at = peak_rows(tod_, L.hd);
      }
      p.open(cx);
      RootView v = self().view(F, k, cx, need, p);
      v.tod = rt.peak ? &tod_ : nullptr;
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

  explicit Backend(misc::exec::ForkJoin &ex) : BackendBase(ex) {}

  static Budget budget(const factor::Dag &d, int) { return {.work = kPlaneBytes * d.n_slots + 3.0}; }

  void bind(const Block &c) { c_ = &c; }
  void drop() {
    hp_ = factor::cpu::HostPool{};
    w_ = factor::cpu::stat::Workspace{};
    std::vector<factor::check::Arena>().swap(sc_);
    std::vector<const factor::check::Plane *>().swap(in_);
    std::vector<uint16_t>().swap(rx_);
    std::vector<factor::stat::Sum>().swap(day_);
    std::vector<float>().swap(ric_);
  }
  void release() {
    drop();
    c_ = nullptr, d_ = nullptr;
  }
  double host_bytes() const {
    double b = static_cast<double>(hp_.bytes()) + static_cast<double>(rx_.capacity()) * sizeof(uint16_t) +
               static_cast<double>(day_.capacity()) * sizeof(factor::stat::Sum) + static_cast<double>(ric_.capacity()) * sizeof(float);
    for (const factor::check::Arena &a : sc_)
      b += static_cast<double>(a.buf.capacity());
    return b;
  }

  template <class Visit>
  bool walk_dag(const std::atomic<bool> &cancel, const factor::Dag &d, std::span<const LeafId> leaves, const uint8_t *need, Visit &&visit) {
    in_ = leaves_of(block(), leaves);
    d_ = &d;
    const Span &sh = c_->s;
    return factor::cpu::walk(ex_, d, in_, hp_, sc_, sh.T, sh.A, sh.g.S, c_->y.gate, need, [&](int i, const auto &, double ms) {
      return visit(i, ms) && !cancel.load(std::memory_order_relaxed);
    });
  }
  const factor::check::Plane *plane(int i) const { return factor::cpu::plane_at(*d_, in_, hp_, i); }

private:
  factor::cpu::stat::Workspace *work() {
    w_.ensure(block().s.A, ex_.threads());
    return &w_;
  }
  // 择时根 k 的全部行 (cx.m 的调仓时刻尚是缺省) 评一趟, 只取逐行 rIC → tod_ (rx_ / day_ 随后 view 重写)
  void tod(const Forest &F, int k, const Ctx &cx) {
    const factor::stat::Span &s = c_->s;
    const int H = cx.L.hd.n;
    const factor::check::Plane *rp = plane(F.d.roots[static_cast<size_t>(k)]);
    rx_.resize(s.n());
    day_.resize(static_cast<size_t>(H) * s.days());
    ric_.assign(static_cast<size_t>(H) * s.T, std::numeric_limits<float>::quiet_NaN());
    RicRows sink{ric_.data(), s.T};
    factor::cpu::stat::run(ex_, {rp->v.data(), rp->m.data()}, c_->y.gate, cx.m, s, cx.L, rx_.data(), w_, day_.data(), sink);
    fold_tod(ric_, H);
  }
  // 一个根平面的 Stat (rx_ / day_ / w_ 常驻复用; 探针组 p 即行 sink): → 已定向的 rx_ (块形), 逐日 day_[H][D]
  template <class Ps>
  RootView view(const Forest &F, int k, const Ctx &cx, uint8_t need, Ps &p) {
    const int i = F.d.roots[static_cast<size_t>(k)];
    const factor::stat::Span &s = c_->s;
    const factor::check::Plane *rp = plane(i);
    rx_.resize(s.n());
    RootView v;
    if constexpr (Ps::kStat) {
      day_.resize(static_cast<size_t>(cx.L.hd.n) * s.days());
      factor::cpu::stat::run(ex_, {rp->v.data(), rp->m.data()}, c_->y.gate, cx.m, s, cx.L, rx_.data(), w_, day_.data(), p);
      v.day = day_.data();
    } else {
      factor::cpu::stat::rank_x(ex_, {rp->v.data(), rp->m.data()}, c_->y.gate, cx.m, s, rx_.data(), w_);
    }
    v.x = {(need & kNeedX) != 0 ? rp->v.data() : nullptr, (need & kNeedMask) != 0 ? rp->m.data() : nullptr};
    v.rx = (need & kNeedRx) != 0 ? rx_.data() : nullptr;
    if ((need & kNeedAlpha) != 0) {
      const factor::check::Plane *ap = plane(F.d.nodes[static_cast<size_t>(i)].in[0]);
      v.alpha = {ap->v.data(), ap->m.data()};
    }
    return v;
  }

  std::vector<const factor::check::Plane *> in_;
  factor::cpu::HostPool hp_;
  std::vector<factor::check::Arena> sc_;
  factor::cpu::stat::Workspace w_;
  std::vector<uint16_t> rx_;
  std::vector<factor::stat::Sum> day_; // [H][D]
  std::vector<float> ric_;             // [H][T] 择时那一趟的逐行 rIC
};

template <>
class Backend<Gpu> : public BackendBase<Backend<Gpu>> {
  friend class BackendBase<Backend<Gpu>>;

public:
  static constexpr const char *kName = "gpu";
  static constexpr int kBatch = 8; // Search 一张森林的候选数上限 (设备槽池)
  static constexpr bool kRanks = false;

  explicit Backend(misc::exec::ForkJoin &ex) : BackendBase(ex) { assert(factor::gpu::available() && "GPU 后端不可用"); }
  ~Backend() { release_vram(); }
  Backend(const Backend &) = delete;
  Backend &operator=(const Backend &) = delete;

  static Budget budget(const factor::Dag &d, int H) {
    const double dev = kPlaneBytes * (static_cast<double>(d.feats.size()) + d.n_slots) + 2.0 + 7.0 * H;
    return {.work = 4.0 + kPlaneBytes, .dev = dev + 3.0};
  }

  void bind(const Block &c) {
    c_ = &c;
    const size_t n = c.s.n();
    if (n != n_) {
      release_vram();
      sess_ = factor::gpu::session_open(n);
      n_ = n;
    }
    if (x_gen_ != c.x_gen) {
      for (auto &[_, e] : x_cache_)
        free_x_.push_back(e.p);
      x_cache_.clear();
      if (!gate_)
        gate_ = factor::gpu::mask_new(sess_);
      factor::gpu::upload_to(sess_, gate_, nullptr, c.y.gate);
      x_gen_ = c.x_gen;
    }
  }
  void drop() {
    w_ = factor::cpu::stat::Workspace{};
    std::vector<factor::stat::Sum>().swap(day_);
    std::vector<factor::stat::Row>().swap(rows_);
    std::vector<float>().swap(ric_);
    std::vector<uint16_t>().swap(rx_);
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
    return static_cast<double>(rows_.capacity()) * sizeof(factor::stat::Row) + static_cast<double>(rx_.capacity()) * sizeof(uint16_t) +
           static_cast<double>(xv_.capacity() + av_.capacity() + ric_.capacity()) * sizeof(float) +
           static_cast<double>(mask_.capacity() + am_.capacity()) + static_cast<double>(day_.capacity()) * sizeof(factor::stat::Sum);
  }
  double vram_bytes() const {
    if (!sess_)
      return 0.0;
    return static_cast<double>(factor::gpu::session_bytes(sess_) + dp_.bytes(n_) + (gate_ ? n_ : 0) + (x_cache_.size() + free_x_.size()) * (sizeof(float) + 1) * n_ +
                               factor::gpu::stat_bytes(stat_));
  }

  template <class Visit>
  bool walk_dag(const std::atomic<bool> &cancel, const factor::Dag &d, std::span<const LeafId> leaves, const uint8_t *need, Visit &&visit) {
    inputs(leaves);
    if (d.n_slots > static_cast<int>(dp_.slots.size()))
      evict_unused_x((static_cast<size_t>(d.n_slots) - dp_.slots.size()) * (sizeof(float) + 1) * n_);
    d_ = &d;
    const Span &sh = c_->s;
    return factor::gpu::walk(sess_, d, dev_, dp_, sh.T, sh.A, sh.g.S, gate_, need, [&](int i, const auto &, double ms) {
      return visit(i, ms) && !cancel.load(std::memory_order_relaxed);
    });
  }

private:
  struct LeafEntry {
    factor::gpu::DevPlane *p = nullptr;
    uint64_t tick = 0;
    bool pinned = false;
  };

  factor::gpu::DevPlane *pop_lru() {
    auto lru = x_cache_.end();
    for (auto it = x_cache_.begin(); it != x_cache_.end(); ++it)
      if (!it->second.pinned && (lru == x_cache_.end() || it->second.tick < lru->second.tick))
        lru = it;
    if (lru == x_cache_.end())
      return nullptr;
    factor::gpu::DevPlane *p = lru->second.p;
    x_cache_.erase(lru);
    return p;
  }
  void evict_unused_x(size_t need_bytes) {
    if (!sess_ || need_bytes == 0)
      return;
    size_t vfree = 0, vtotal = 0;
    factor::gpu::mem_info(&vfree, &vtotal);
    const size_t unit = (sizeof(float) + 1) * n_;
    while (static_cast<double>(need_bytes) > 0.9 * static_cast<double>(vfree)) {
      if (!free_x_.empty()) {
        factor::gpu::plane_del(sess_, free_x_.back());
        free_x_.pop_back();
        vfree += unit;
        continue;
      }
      factor::gpu::DevPlane *p = pop_lru();
      if (!p)
        break;
      factor::gpu::plane_del(sess_, p);
      vfree += unit;
    }
  }
  void inputs(std::span<const LeafId> leaves) {
    assert(c_ && sess_ && "先 bind");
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
      factor::gpu::mem_info(&vfree, &vtotal);
      const size_t unit = (sizeof(float) + 1) * n_;
      while (miss > free_x_.size() && static_cast<double>((miss - free_x_.size()) * unit) > 0.9 * static_cast<double>(vfree)) {
        factor::gpu::DevPlane *p = pop_lru();
        if (!p)
          break;
        free_x_.push_back(p);
      }
      while (free_x_.size() < miss)
        free_x_.push_back(factor::gpu::plane_new(sess_));
    }
    dev_.clear();
    dev_.reserve(leaves.size());
    for (const LeafId id : leaves) {
      if (const auto it = x_cache_.find(id); it != x_cache_.end()) {
        dev_.push_back(it->second.p);
        continue;
      }
      factor::gpu::DevPlane *p = free_x_.back();
      free_x_.pop_back();
      const Leaf *lf = c_->x.find(id);
      assert(lf && "叶不在块上 (Job::x)");
      factor::gpu::upload_to(sess_, p, lf->v.data(), lf->m.data());
      x_cache_.emplace(id, LeafEntry{p, ++x_tick_, true});
      dev_.push_back(p);
    }
  }
  void release_vram() {
    dp_.release();
    if (stat_)
      factor::gpu::stat_close(stat_);
    stat_ = nullptr, st_gen_ = 0;
    if (sess_) {
      if (gate_)
        factor::gpu::plane_del(sess_, gate_);
      for (auto &[_, e] : x_cache_)
        factor::gpu::plane_del(sess_, e.p);
      for (factor::gpu::DevPlane *p : free_x_)
        factor::gpu::plane_del(sess_, p);
      factor::gpu::session_close(sess_);
    }
    sess_ = nullptr, gate_ = nullptr;
    x_cache_.clear(), free_x_.clear(), dev_.clear();
    n_ = 0, x_gen_ = 0;
  }

  const factor::gpu::DevPlane *at(int i) const { return factor::gpu::plane_at(*d_, dev_, dp_, i); }

  // Stat 常驻会话 (单候选): 形状 / 持有期变了才重开, 块换了才重传标签
  void session() {
    const YPlanes &y = block().y;
    const Span &sh = c_->s;
    const bool same = stat_ && st_T_ == sh.T && st_A_ == sh.A && st_seg_ == sh.g.S && st_hd_ == y.hd;
    if (!same) {
      if (stat_)
        factor::gpu::stat_close(stat_);
      evict_unused_x(static_cast<size_t>((7 * y.hd.n + 4) * n_));
      stat_ = factor::gpu::stat_open(sh, 1, y.hd);
      st_T_ = sh.T, st_A_ = sh.A, st_seg_ = sh.g.S, st_hd_ = y.hd, st_gen_ = 0;
    }
    if (st_gen_ != c_->gen) {
      factor::gpu::stat_load(stat_, labels_of(y));
      st_gen_ = c_->gen;
    }
  }

  // 逐根的会话 + 宿主工作区
  factor::cpu::stat::Workspace *work() {
    session();
    w_.ensure(block().s.A, ex_.threads());
    return &w_;
  }
  // 择时根 k 的全部行 (cx.m 的调仓时刻尚是缺省) 评一趟, 只拷回逐行 rIC → tod_
  void tod(const Forest &F, int k, const Ctx &cx) {
    const factor::stat::Span &s = c_->s;
    const int H = cx.L.hd.n;
    const factor::gpu::DevPlane *rp = at(F.d.roots[static_cast<size_t>(k)]);
    day_.resize(static_cast<size_t>(H) * s.days());
    ric_.resize(static_cast<size_t>(H) * s.T);
    factor::gpu::stat_eval(stat_, &rp, 1, gate_, cx.m, s, day_.data(), nullptr, ric_.data(), nullptr);
    fold_tod(ric_, H);
  }
  // 一个根平面单候选 stat_eval (按 need 拷回一级 / rx / 平面; 一级逐行交探针组 p)
  template <class Ps>
  RootView view(const Forest &F, int k, const Ctx &cx, uint8_t need, Ps &p) {
    static_assert(!Ps::kCells, "真持有格只在宿主行核里交 (Stat/Cpu.hpp sink.cell)");
    RootView v;
    const factor::stat::Span &s = c_->s;
    const int H = cx.L.hd.n;
    const size_t n = s.n();
    const int i = F.d.roots[static_cast<size_t>(k)];
    const bool rows = (need & kNeedRows) != 0, ric = !rows && (need & kNeedRic) != 0, rx = (need & kNeedRx) != 0;
    if constexpr (Ps::kStat)
      day_.resize(static_cast<size_t>(H) * s.days());
    if (rows)
      rows_.resize(static_cast<size_t>(H) * s.T);
    if (ric)
      ric_.resize(static_cast<size_t>(H) * s.T);
    if (rx)
      rx_.resize(n);
    if ((need & kNeedX) != 0)
      xv_.resize(n);
    if ((need & kNeedMask) != 0)
      mask_.resize(n);
    if ((need & kNeedAlpha) != 0)
      av_.resize(n), am_.resize(n);
    const factor::gpu::DevPlane *rp = at(i);
    if ((need & (kNeedX | kNeedMask)) != 0) {
      float *xv = (need & kNeedX) != 0 ? xv_.data() : nullptr;
      uint8_t *xm = (need & kNeedMask) != 0 ? mask_.data() : nullptr;
      factor::gpu::download(sess_, rp, xv, xm);
      v.x = {xv, xm};
    }
    factor::gpu::stat_eval(stat_, &rp, 1, gate_, cx.m, s, Ps::kStat ? day_.data() : nullptr, rows ? rows_.data() : nullptr, ric ? ric_.data() : nullptr,
                           rx ? rx_.data() : nullptr);
    v.day = Ps::kStat ? day_.data() : nullptr;
    v.rx = rx ? rx_.data() : nullptr;
    if (rows || ric) // 与 CPU 行核同交法: 按日切线程, 同日的行同一线程行序
      ex_.rows(s.days(), [&](int d0, int d1, int) {
        for (int t = s.t_lo + d0 * s.g.S; t < s.t_lo + d1 * s.g.S; ++t)
          for (int hi = 0; hi < H; ++hi) {
            const size_t at = static_cast<size_t>(hi) * s.T + t;
            if (rows)
              p.row(hi, t, rows_[at]);
            else
              p.ric(hi, t, ric_[at]);
          }
      });
    if ((need & kNeedAlpha) != 0) {
      const int in0 = F.d.nodes[static_cast<size_t>(i)].in[0];
      const factor::DagNode &an = F.d.nodes[static_cast<size_t>(in0)];
      if (an.op < 0) {
        const factor::check::Plane *q = c_->x.find(F.leaves[static_cast<size_t>(an.feat)]);
        v.alpha = {q->v.data(), q->m.data()};
      } else {
        factor::gpu::download(sess_, at(in0), av_.data(), am_.data());
        v.alpha = {av_.data(), am_.data()};
      }
    }
    return v;
  }

  size_t n_ = 0;
  uint64_t x_gen_ = 0, x_tick_ = 0;
  factor::gpu::Session *sess_ = nullptr;
  factor::gpu::DevPlane *gate_ = nullptr;
  std::map<LeafId, LeafEntry> x_cache_;
  std::vector<factor::gpu::DevPlane *> free_x_;
  std::vector<const factor::gpu::DevPlane *> dev_;
  factor::gpu::DevPool dp_;

  factor::gpu::StatSession *stat_ = nullptr;
  int st_T_ = 0, st_A_ = 0, st_seg_ = 0;
  Holds st_hd_{};
  uint64_t st_gen_ = 0;

  factor::cpu::stat::Workspace w_;
  std::vector<factor::stat::Sum> day_; // [H][D]
  std::vector<factor::stat::Row> rows_;
  std::vector<float> ric_;
  std::vector<uint16_t> rx_;
  std::vector<float> xv_;
  std::vector<uint8_t> mask_;
  std::vector<float> av_;
  std::vector<uint8_t> am_;
};

// Store 内常驻的双后端环境 (须在 Lease 内访问)
struct EngineSpace final : ExecSpace {
  Backend<Cpu> cpu;
  std::optional<Backend<Gpu>> gpu;
  explicit EngineSpace(misc::exec::ForkJoin &ex) : cpu(ex) {}
  Backend<Gpu> &gpu_of(misc::exec::ForkJoin &ex) {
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

// 后端 (运行时分派, 块内): 真持有格只在 CPU 行核交 (Stat/Cpu.hpp sink.cell) → 要格的探针组 (Ps::kCells) 恒 CPU; 其余按 gpu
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

// ---- 森林消费者: forest_need (⇄ BasketPass::need) / ForestPass (⇄ BasketPass) ----
// 森林批 fs 的需求: X 叶 = 各张之并, 每格工作量 / 显存 = 各张之最; R = 本作业的因子根数 (= 探针组数; Search = 候选数上限, fs 只是模板的占位;
//   0 = 只有纯表达式根: 不装标签秩, 前带只够回看); look = 回看行数. 整期一块由调用方改 bands
template <class Ps>
Need forest_need(const FeatureTable &ft, std::span<const Forest> fs, int R, int look, const Holds &hd, bool gpu) {
  assert(look >= 0);
  const auto bud = [&](const factor::Dag &d) { return gpu ? Backend<Gpu>::budget(d, hd.n) : Backend<Cpu>::budget(d, hd.n); };
  Budget b = bud(factor::Dag{});
  Need n{.hd = hd,
         .imp = Ps::imp,
         .ry = (gpu ? Backend<Gpu>::kRanks : Backend<Cpu>::kRanks) && R > 0,
         .bands = R > 0 ? bands_of(look, hd, ft.seg) : Bands{.front = (look + ft.seg - 1) / ft.seg},
         .fixed = Ps::bytes(hd.n) * R + Ps::scratch(hd.n)};
  for (const Forest &f : fs) {
    for (const LeafId id : f.leaves)
      if (std::ranges::find(n.x, id) == n.x.end())
        n.x.push_back(id);
    const Budget x = bud(f.d);
    b.work = std::max(b.work, x.work), b.dev = std::max(b.dev, x.dev);
  }
  n.work = b.work, n.dev = b.dev;
  return n;
}

// 值域核: dead [d.roots] 进出 (已坏的根不再核, 新坏的填因); need [节点] = 好根子树; → 好根数
int plan_forest(misc::exec::ForkJoin &ex, const Block &c, const Forest &F, std::span<std::string> dead, std::vector<uint8_t> &need);

// 唯一的块内评估 (先 bind): 值域核 → 走 DAG + 各好因子根 Stat 进探针 ps [F.size()]; ms[k] += 因子根 k 子树算子 wall.
//   进度: 本森林 = 要算的算子节点 + 好因子根
template <class E, class Ps>
Rc eval_block(E &eng, Lease &F, const Block &c, const Forest &Fr, std::span<std::string> dead, std::span<Ps> ps, std::span<double> ms) {
  assert(ps.size() == Fr.size() && ms.size() == Fr.size() && dead.size() == Fr.d.roots.size());
  const std::vector<factor::DagNode> &nd = Fr.d.nodes;
  std::vector<uint8_t> need;
  if (plan_forest(eng.ex(), c, Fr, dead, need) == 0)
    return Rc::Ok;
  size_t n = 0;
  for (size_t i = 0; i < nd.size(); ++i)
    n += need[i] && nd[i].op >= 0;
  for (size_t k = 0; k < Fr.size(); ++k)
    n += dead[k].empty();
  F.prog.begin(Phase::Running, n);
  std::vector<double> wall(nd.size(), 0.0);
  const bool ok = eng.eval(
      F.cancel, Fr, need.data(), ps,
      [&](int i, double t) {
        if (nd[static_cast<size_t>(i)].op < 0)
          return;
        wall[static_cast<size_t>(i)] += t;
        F.prog.publish(1);
      },
      [&](int) { F.prog.publish(1); });
  for (size_t k = 0; k < Fr.size(); ++k)
    if (dead[k].empty())
      for (const int i : Fr.sub[k])
        ms[k] += wall[static_cast<size_t>(i)];
  return ok ? Rc::Ok : Rc::Cancel;
}

// 森林的块消费者 + 森林作业的全部状态 (⇄ BasketPass; 契约 need(sc) / init(F, j) / block(F, 块) / finish(j), run_job 驱动):
//   调用方给: 持有期 hd + 根集 (add: 因子根, 探针组 ps [因子根] 加根即长 ⇄ add_plain: 纯表达式根, 恒 CPU); 根集定了才种森林批 + 定后端 (need / init 谁先谁种, 只种一次).
//     Search 的候选要等首块定参后才有: 作业按模板占位森林的 forest_need 先开, 候选齐了直接跑 (init 时种).
//   作业给: 作用域 (init) + 各根结局 (run_job) → each / cause / fill; 纯表达式根的块上平面 plane (块后钩子里取).
//   森林批 = 根号相接的若干张森林, 因子根依次对上 ps; 纯表达式根只在末张之末. 块 = 按后端 bind → 森林批逐张 eval_block; 因子根全坏 = Broken
template <class Ps>
class ForestPass {
public:
  std::vector<Ps> ps; // [因子根] 探针组 (调用方评前设参数字段, 评完取产出)

  explicit ForestPass(const Holds &hd) : hd_(hd) {}
  void add(const FeatureTable &ft, const FactorRef &x) {
    assert(!planted_ && "根集种下后不再加根");
    if (roots_.add(ft, x))
      ps.emplace_back();
  }
  int add_plain(const factor::expr::Expr &e) {
    assert(!planted_ && "根集种下后不再加根");
    return roots_.add_plain(e);
  }

  Need need(const FactorScope &sc) {
    plant(sc);
    return forest_need<Ps>(*sc.ft, fs_, static_cast<int>(ps.size()), roots_.look(sc.ft->seg), hd_, gpu_);
  }
  Rc init(Lease &, const Job &j) {
    plant(*j.sc);
    size_t n = 0;
    for (const Forest &Fr : fs_)
      n += Fr.d.roots.size();
    assert(n == roots_.r.size() + roots_.plain.size());
    dead_.assign(n, {});
    ms_.assign(ps.size(), 0.0);
    scope_ = stat_scope(*j.sc, j.dm, backend_name(gpu_));
    for (Ps &p : ps)
      p.init(j);
    return Rc::Ok;
  }
  Rc block(Lease &F, const Block &c) {
    if (fs_.empty())
      return Rc::Ok;
    return with_backend<Ps>(F, gpu_, [&](auto &eng) {
      eng.bind(c);
      for (size_t b0 = 0, i = 0; const Forest &Fr : fs_) {
        F.prog.at(ProgLevel::Forest, ++i, fs_.size());
        const size_t m = Fr.size();
        if (eval_block(eng, F, c, Fr, std::span(dead_).subspan(b0, Fr.d.roots.size()), std::span(ps).subspan(b0, m), std::span(ms_).subspan(b0, m)) != Rc::Ok)
          return Rc::Cancel;
        b0 += m;
      }
      const auto R = static_cast<std::ptrdiff_t>(ps.size());
      if (R > 0 && std::none_of(dead_.begin(), dead_.begin() + R, [](const std::string &s) { return s.empty(); }))
        return Rc::Broken;
      return Rc::Ok;
    });
  }
  void finish(const Job &j) {
    for (size_t k = 0; k < ps.size(); ++k)
      if (dead_[k].empty())
        ps[k].finish(j);
  }

  // 根 k 的坏因 (空 = 好根; 作业没成 = 作业的 why; 根号 = 因子根在前, 纯表达式根随后)
  std::string cause(const Job &j, int k, Rc rc) const {
    const size_t i = static_cast<size_t>(k);
    return i < dead_.size() && !dead_[i].empty() ? dead_[i] : rc == Rc::Ok ? std::string()
                                                                           : j.why;
  }
  // 各条目的结局 fn(条目, 根, 坏因); 中断不回调
  template <class Fn>
  void each(const Job &j, Rc rc, Fn &&fn) const {
    if (aborted(rc))
      return;
    for (size_t e = 0; e < roots_.of.size(); ++e)
      fn(static_cast<int>(e), roots_.of[e], cause(j, roots_.of[e], rc));
  }
  // 好根 k 的 EvalStat (Ps = EvalProbes<...>, 作业跑完之后): 探针组填, 作用域与子树 wall 由本消费者补
  void fill(const Job &j, int k, EvalStat &st) const {
    ps[static_cast<size_t>(k)].fill(j, st);
    st.scope = scope_;
    st.eval_ms = ms_[static_cast<size_t>(k)];
  }
  // 纯表达式根 k (add_plain 的根号) 在刚评完的块上的平面 (块后钩子里取; 坏根 = nullptr). 纯表达式根在末张之末, 宿主槽保根 (恒 CPU)
  const factor::check::Plane *plane(Lease &F, int k) const {
    const size_t R = roots_.r.size(), i = static_cast<size_t>(k);
    assert(!gpu_ && i >= R && i < dead_.size() && "纯表达式根");
    if (!dead_[i].empty())
      return nullptr;
    const Forest &Fr = fs_.back();
    return engine_space(F.S).cpu.plane(Fr.d.roots[i - R + Fr.size()]);
  }

private:
  // 种森林批 (每张 ≤ batch_of 个因子根) + 定后端 (有因子根才上 GPU; 要格的探针组 / 有纯表达式根 → CPU, 否则按作用域); 只种一次
  void plant(const FactorScope &sc) {
    if (planted_)
      return;
    assert(hd_.n > 0 && ps.size() == roots_.r.size());
    planted_ = true;
    gpu_ = sc.gpu && !Ps::kCells && roots_.plain.empty() && !roots_.r.empty();
    fs_ = roots_.plant(*sc.ft, batch_of(gpu_));
  }

  Holds hd_;
  Roots roots_;
  bool planted_ = false;
  std::vector<Forest> fs_;
  bool gpu_ = false;
  std::vector<std::string> dead_; // [根] 坏因 (空 = 好根)
  std::vector<double> ms_;        // [因子根] 子树算子 wall (各块累加)
  StatScope scope_;
};

} // namespace GUI::Engine
