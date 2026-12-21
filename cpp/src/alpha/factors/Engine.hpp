// Engine — 因子评估引擎 (Run / Search / Inspect / Portfolio / Agent 观察共用; 作业层 open_job ⇄ run_job 在 Load, 篮子消费者在 Ledger):
//   森林 Forest: 去重算子 DAG (lift = 字段表的, 提频即在相位平面上评) + 一次性解析的 LeafId 表 + 因子根 (逐根评估口径 Mode, 经 Stat) + 可选纯表达式根 (直取平面, 不经 Stat);
//     根集 Roots 按条目登记 (一次 add 一个条目; 因子根按 规范串 × 口径 去重, 纯表达式根随后) 后种成森林批 (每张 ≤ kBatch 个因子根, 纯表达式根在末张之末).
//   双后端同构 Backend<Cpu | Gpu> (挂在进程唯一 Store::exec 上跨文件 / 跨趟常驻复用, 内存与显存纳入 Store 统一预算):
//     work(d) ⇄ dev(d, H) (每格宿主工作区 ⇄ 显存字节) / kBatch / kRanks
//     bind(blk) / release() / drop()
//     walk_dag(cancel, d, leaves, need, visit) / eval<Ps>(cancel, F, need, ps, on_node, on_step)
//     with_backend<Ps>: 运行时分派, 只在块内 (要真持有格的探针组恒 CPU); 调用方不见后端类型
//   森林消费者 ForestPass<Ps> (与篮子消费者 Ledger.hpp BasketPass 逐件对仗, 构造即定, 契约 need() / init(F, j) / block(F, 块) / finish(j); run_job 驱动):
//     构造 (作用域 + 持有期 + 非空根集 + 探针设参) 即种森林批 + 定后端; need() = 森林批对装载与预算的要求 (调用方按需改了再交 open_job: Search 每趟候选数 / Inspect 整期一块 / Agent 观察另加);
//     块 = bind → 森林批逐张 eval_block (唯一的块内评估: 值域核 → 走 DAG + 各因子根 Stat 进探针; 调仓时刻逐根随 Mode::at); 末块后好根 finish;
//     结局一律按条目: why (坏因) / probes (探针组) / fill (EvalStat) / peak (择时调仓时刻) ⇄ plane (纯表达式根的块上平面, 块后钩子里取)
//   择时 (Table.hpp timed) = 同一作业两趟: 每行一批那一趟的 peak (日内 rIC 峰, 钉住的照钉) → 按调仓时刻再一趟 (Run / Inspect 同一形)
#pragma once

#include "alpha/factors/Probe.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/factor/eval/Cpu.hpp"
#include "lib/factor/eval/Gpu.hpp"
#include "lib/factor/eval/GpuRun.hpp"
#include "lib/factor/search/Space.hpp" // lookback

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace alpha::factors {

// ---- 森林: 因子根 + 可选纯表达式根 + LeafId 一步到位 ----
struct Root {
  const factor::expr::Expr *e = nullptr;
  factor::stat::Mode m; // 评估口径 (口径 / 方向 = 规范串的方向记号 / 收益口径 = 因子文件 type / 调仓时刻; Stat 契约【视图】)
};

struct Forest {
  factor::Dag d;
  std::vector<LeafId> leaves;        // d.features 对应的 LeafId
  std::vector<Root> r;               // [k] 因子根 ↔ d.roots[k] (k < r.size()); 其后 d.roots[r.size()..] 为纯表达式根
  std::vector<std::vector<int>> at;  // [node] → 因子根 k
  std::vector<std::vector<int>> sub; // [根] → 子树节点 (种时一次; 值域核 / 子树 wall 逐块复用)
  size_t size() const { return r.size(); }
};

// 纯表达式根的平面在走完后按根取 → 有纯表达式根即保根槽 (Dag.hpp keep_roots)
inline Forest plant_forest(const FeatureTable &ft, std::span<const Root> rs, std::span<const factor::expr::Expr *const> plain = {}) {
  assert(!rs.empty() || !plain.empty());
  std::vector<const factor::expr::Expr *> es;
  es.reserve(rs.size() + plain.size());
  for (const Root &x : rs)
    es.push_back(x.e);
  for (const factor::expr::Expr *e : plain)
    es.push_back(e);
  Forest o{factor::build_forest(es, !plain.empty()), {}, {rs.begin(), rs.end()}, {}, {}};
  o.d.lift = ft.lift;
  o.leaves = ft.x.ids(o.d.features);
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

// 根集: 条目 e = 第 e 次 add (调用方唯一的把手) → 其根 of[e]; 根号 = 森林批依次的根序:
//   因子根 r (按 规范串 (含方向) × 评估口径 去重, 式子自持 es) ⇄ 纯表达式根 plain (式子由调用方持有; 只取平面不经 Stat; 在全部因子根之后)
struct Roots {
  std::deque<factor::expr::Expr> es;
  std::vector<Root> r;
  std::vector<const factor::expr::Expr *> plain;
  std::vector<int> of;
  Roots() = default;
  // 一组因子 refs 依次作条目
  Roots(const FeatureTable &ft, std::span<const FactorRef> refs) {
    for (const FactorRef &x : refs)
      add(ft, x);
  }
  // 因子根 (已解析的式 e × 评估口径 m) → 条目号
  int add(factor::expr::Expr e, const factor::stat::Mode &m) {
    assert(plain.empty() && "因子根在纯表达式根之前");
    size_t k = 0;
    while (k < r.size() && (r[k].e->canon != e.canon || !(r[k].m == m)))
      ++k;
    if (k == r.size())
      r.push_back({&es.emplace_back(std::move(e)), m});
    of.push_back(static_cast<int>(k));
    return static_cast<int>(of.size() - 1);
  }
  // 因子 x (规范串 / 口径 / 收益口径 / 调仓时刻; 方向随规范串) → 条目号
  int add(const FeatureTable &ft, const FactorRef &x) {
    factor::expr::Expr e = ft.reparse(x.expr);
    const factor::stat::Mode m{x.frame, factor::expr::dir_of(e), x.ret, x.at};
    return add(std::move(e), m);
  }
  // 纯表达式根 e → 条目号
  int add_plain(const factor::expr::Expr &e) {
    assert(!e.neg && "纯表达式根只取平面, 不带方向");
    plain.push_back(&e);
    of.push_back(static_cast<int>(r.size() + plain.size() - 1));
    return static_cast<int>(of.size() - 1);
  }
  // 回看行数 = 各根表达式 lookback 的最大值 (因子根 + 纯表达式根; 因子行, seg = 因子层每日行数)
  int look(int seg) const {
    int look = 0;
    for (const Root &x : r)
      look = std::max(look, factor::search::space::lookback(*x.e, seg));
    for (const factor::expr::Expr *e : plain)
      look = std::max(look, factor::search::space::lookback(*e, seg));
    return look;
  }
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
  const factor::Dag *d_ = nullptr;

private:
  // 同一节点到根的因子根 ks: 逐根 open → view (Stat 出 RootView) → close
  template <class Ps, class Step>
  void roots(const Forest &F, const std::vector<int> &ks, std::span<Ps> ps, Step &on_step) {
    const factor::stat::Labels L = labels();
    factor::stat::cpu::Workspace *w = self().work();
    const uint8_t need = Ps::need(block().last);
    for (const int k : ks) {
      Ps &p = ps[static_cast<size_t>(k)];
      const Ctx cx{ex_, block(), L, w, F.r[static_cast<size_t>(k)].m};
      p.open(cx);
      p.close(cx, self().view(F, k, cx, need, p));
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

  static double work(const factor::Dag &d) { return kPlaneBytes * factor::eval::cpu::planes(d) + 3.0; }
  static double dev(const factor::Dag &, int) { return 0.0; }

  void bind(const Block &c) { c_ = &c; }
  void drop() {
    hp_ = factor::eval::cpu::HostPool{};
    w_ = factor::stat::cpu::Workspace{};
    std::vector<factor::Arena>().swap(sc_);
    std::vector<const factor::HostPlane *>().swap(in_);
    std::vector<uint16_t>().swap(rx_);
    std::vector<factor::stat::Sum>().swap(day_);
  }
  void release() {
    drop();
    c_ = nullptr, d_ = nullptr;
  }
  double host_bytes() const {
    double b = static_cast<double>(hp_.bytes()) + static_cast<double>(rx_.capacity()) * sizeof(uint16_t) + static_cast<double>(day_.capacity()) * sizeof(factor::stat::Sum);
    for (const factor::Arena &a : sc_)
      b += static_cast<double>(a.buf.capacity());
    return b;
  }

  template <class Visit>
  bool walk_dag(const std::atomic<bool> &cancel, const factor::Dag &d, std::span<const LeafId> leaves, const uint8_t *need, Visit &&visit) {
    in_ = leaves_of(block(), leaves);
    d_ = &d;
    const Span &sh = c_->s;
    return factor::eval::cpu::walk(ex_, d, in_, hp_, sc_, sh.T, sh.A, sh.g.S, c_->y.gate, need, [&](int i, const auto &, double ms) {
      return visit(i, ms) && !cancel.load(std::memory_order_relaxed);
    });
  }
  // 节点 i 在块 (网格) 上的平面 (非等长提频按需散回)
  const factor::HostPlane *plane(int i) {
    const Span &sh = c_->s;
    return factor::eval::cpu::grid_at(ex_, *d_, in_, hp_, i, sh.T, sh.A, sh.g.S);
  }

private:
  factor::stat::cpu::Workspace *work() {
    w_.ensure(block().s.A, ex_.threads());
    return &w_;
  }
  // 一个根平面的 Stat (rx_ / day_ / w_ 常驻复用; 探针组 p 即行 sink): → 已定向的 rx_ (块形), 逐日 day_[H][D]
  template <class Ps>
  RootView view(const Forest &F, int k, const Ctx &cx, uint8_t need, Ps &p) {
    const int i = F.d.roots[static_cast<size_t>(k)];
    const factor::stat::Span &s = c_->s;
    const factor::HostPlane *rp = plane(i);
    rx_.resize(s.n());
    RootView v;
    if constexpr (Ps::kStat) {
      day_.resize(static_cast<size_t>(cx.L.hd.n) * s.days());
      factor::stat::cpu::run(ex_, {rp->v.data(), rp->m.data()}, c_->y.gate, cx.m, s, cx.L, rx_.data(), w_, day_.data(), p);
      v.day = day_.data();
    } else {
      factor::stat::cpu::rank_x(ex_, {rp->v.data(), rp->m.data()}, c_->y.gate, cx.m, s, rx_.data(), w_);
    }
    v.x = {(need & kNeedX) != 0 ? rp->v.data() : nullptr, (need & kNeedMask) != 0 ? rp->m.data() : nullptr};
    v.rx = (need & kNeedRx) != 0 ? rx_.data() : nullptr;
    if ((need & kNeedAlpha) != 0) {
      const factor::HostPlane *ap = plane(F.d.nodes[static_cast<size_t>(i)].in[0]);
      v.alpha = {ap->v.data(), ap->m.data()};
    }
    return v;
  }

  std::vector<const factor::HostPlane *> in_;
  factor::eval::cpu::HostPool hp_;
  std::vector<factor::Arena> sc_;
  factor::stat::cpu::Workspace w_;
  std::vector<uint16_t> rx_;
  std::vector<factor::stat::Sum> day_; // [H][D]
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

  static double work(const factor::Dag &) { return 4.0 + kPlaneBytes; }
  static double dev(const factor::Dag &d, int H) { return kPlaneBytes * (static_cast<double>(d.features.size()) + d.n_slots) + 5.0 + 7.0 * H; }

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
      factor::eval::gpu::upload_to(session_, gate_, nullptr, c.y.gate);
      x_gen_ = c.x_gen;
    }
  }
  void drop() {
    w_ = factor::stat::cpu::Workspace{};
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
    if (!session_)
      return 0.0;
    return static_cast<double>(factor::eval::gpu::session_bytes(session_) + dp_.bytes(n_) + (gate_ ? n_ : 0) + (x_cache_.size() + free_x_.size()) * (sizeof(float) + 1) * n_ +
                               factor::eval::gpu::stat_bytes(stat_));
  }

  template <class Visit>
  bool walk_dag(const std::atomic<bool> &cancel, const factor::Dag &d, std::span<const LeafId> leaves, const uint8_t *need, Visit &&visit) {
    inputs(leaves);
    if (d.n_slots > static_cast<int>(dp_.slots.size()))
      evict_unused_x((static_cast<size_t>(d.n_slots) - dp_.slots.size()) * (sizeof(float) + 1) * n_);
    d_ = &d;
    const Span &sh = c_->s;
    return factor::eval::gpu::walk(session_, d, dev_, dp_, sh.T, sh.A, sh.g.S, gate_, need, [&](int i, const auto &, double ms) {
      return visit(i, ms) && !cancel.load(std::memory_order_relaxed);
    });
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

  // Stat 常驻会话 (单候选): 形状 / 持有期变了才重开, 块换了才重传标签
  void session() {
    const YPlanes &y = block().y;
    const Span &sh = c_->s;
    const bool same = stat_ && st_T_ == sh.T && st_A_ == sh.A && st_seg_ == sh.g.S && st_hd_ == y.hd;
    if (!same) {
      if (stat_)
        factor::eval::gpu::stat_close(stat_);
      evict_unused_x(static_cast<size_t>((7 * y.hd.n + 4) * n_));
      stat_ = factor::eval::gpu::stat_open(sh, 1, y.hd);
      st_T_ = sh.T, st_A_ = sh.A, st_seg_ = sh.g.S, st_hd_ = y.hd, st_gen_ = 0;
    }
    if (st_gen_ != c_->gen) {
      factor::eval::gpu::stat_load(stat_, labels_of(y));
      st_gen_ = c_->gen;
    }
  }

  // 逐根的会话 + 宿主工作区
  factor::stat::cpu::Workspace *work() {
    session();
    w_.ensure(block().s.A, ex_.threads());
    return &w_;
  }
  // 一个根平面单候选 stat_eval (按 need 拷回一级 / rx / 平面; 一级逐行交探针组 p)
  template <class Ps>
  RootView view(const Forest &F, int k, const Ctx &cx, uint8_t need, Ps &p) {
    static_assert(!Ps::kCells, "真持有格只在宿主行核里交 (stat/Cpu.hpp sink.cell)");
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
    const factor::eval::gpu::DevPlane *rp = at(i);
    if ((need & (kNeedX | kNeedMask)) != 0) {
      float *xv = (need & kNeedX) != 0 ? xv_.data() : nullptr;
      uint8_t *xm = (need & kNeedMask) != 0 ? mask_.data() : nullptr;
      factor::eval::gpu::download(session_, rp, xv, xm);
      v.x = {xv, xm};
    }
    factor::eval::gpu::stat_eval(stat_, &rp, 1, gate_, cx.m, s, Ps::kStat ? day_.data() : nullptr, rows ? rows_.data() : nullptr, ric ? ric_.data() : nullptr,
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
        const factor::HostPlane *q = c_->x.find(F.leaves[static_cast<size_t>(an.feature)]);
        v.alpha = {q->v.data(), q->m.data()};
      } else {
        factor::eval::gpu::download(session_, at(in0), av_.data(), am_.data());
        v.alpha = {av_.data(), am_.data()};
      }
    }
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
  int st_T_ = 0, st_A_ = 0, st_seg_ = 0;
  rule::Holds st_hd_{};
  uint64_t st_gen_ = 0;

  factor::stat::cpu::Workspace w_;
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

// 后端 (运行时分派, 块内): 真持有格只在 CPU 行核交 (stat/Cpu.hpp sink.cell) → 要格的探针组 (Ps::kCells) 恒 CPU; 其余按 gpu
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
// 根集 rs 在字段表 ft 上只能 CPU 评: 相位平面不同网格形 (非等长层提频) / 提频表上有 ROLL × ALL (按相位拆调用) — GPU 会话形状 = 网格 (eval/Gpu.hpp)
inline bool cpu_only(const FeatureTable &ft, const Roots &rs) {
  if (ft.lift.P == 1)
    return false;
  if (!ft.lift.flat())
    return true;
  const auto split = [](const factor::expr::Expr &e) {
    return std::ranges::any_of(e.nodes, [](const factor::expr::Node &n) { return n.op >= 0 && factor::expr::kOps[n.op].t == factor::T::ROLL && factor::expr::kOps[n.op].a != factor::A::SELF; });
  };
  return std::ranges::any_of(rs.r, [&](const Root &x) { return split(*x.e); }) || std::ranges::any_of(rs.plain, [&](const factor::expr::Expr *e) { return split(*e); });
}

// ---- 森林消费者 ForestPass (⇄ BasketPass) ----
// 值域核: dead [d.roots] 进出 (已坏的根不再核, 新坏的填因); need [节点] = 好根子树; → 好根数
int plan_forest(base::exec::ForkJoin &ex, const Block &c, const Forest &F, std::span<std::string> dead, std::vector<uint8_t> &need);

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
  F.progress.begin(base::Phase::Running, n);
  std::vector<double> wall(nd.size(), 0.0);
  const bool ok = eng.eval(
      F.cancel, Fr, need.data(), ps,
      [&](int i, double t) {
        if (nd[static_cast<size_t>(i)].op < 0)
          return;
        wall[static_cast<size_t>(i)] += t;
        F.progress.publish(1);
      },
      [&](int) { F.progress.publish(1); });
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
//     (要格的探针组 / 有纯表达式根 / cpu_only → CPU, 否则按作用域). 作业可按别的需求先开, 本消费者直接跑: Search 的候选 (模板的 need) / 择时第二趟 (第一趟的).
//   结局一律按条目 e (Roots::add 的返回): why (坏因) / probes (探针组) / fill (EvalStat) / peak (择时调仓时刻) ⇄ plane (纯表达式根的块上平面, 块后钩子里取).
//   森林批 = 根号相接的若干张森林, 因子根依次对上探针组; 纯表达式根只在末张之末. 块 = 按后端 bind → 森林批逐张 eval_block; 因子根全坏 = Broken
template <class Ps>
class ForestPass {
public:
  template <class Set = NoSet>
  ForestPass(const FactorScope &sc, const rule::Holds &hd, Roots rs, Set &&set = {})
      : sc_(sc), hd_(hd), roots_(std::move(rs)), gpu_(sc.gpu && !Ps::kCells && roots_.plain.empty() && !cpu_only(*sc.ft, roots_)), fs_(roots_.plant(*sc.ft, batch_of(gpu_))),
        ps_(roots_.r.size()) {
    assert(hd_.n > 0 && !fs_.empty() && "森林须有根");
    for (Ps &p : ps_)
      set(p);
  }

  // 森林批的需求: X 叶 = 各张之并, 每格工作量 / 显存 = 各张之最; 探针常驻按因子根数 R (0 = 只有纯表达式根: 不装标签秩, 前带只够回看), 前带按本森林的回看.
  //   调用方按需改了再交 open_job (Search 每趟候选数与模板回看 / Inspect 整期一块 / Agent 观察另加)
  Need need() const {
    const FeatureTable &ft = *sc_.ft;
    const int R = static_cast<int>(ps_.size()), look = ft.look(roots_.look(ft.eseg()));
    const auto work = [&](const factor::Dag &d) { return gpu_ ? Backend<Gpu>::work(d) : Backend<Cpu>::work(d); };
    const auto dev = [&](const factor::Dag &d) { return gpu_ ? Backend<Gpu>::dev(d, hd_.n) : Backend<Cpu>::dev(d, hd_.n); };
    Need n{.y = {.hd = hd_, .imp = Ps::imp, .ry = (gpu_ ? Backend<Gpu>::kRanks : Backend<Cpu>::kRanks) && R > 0},
           .bands = R > 0 ? bands_of(look, hd_, ft.seg) : Bands{.front = (look + ft.seg - 1) / ft.seg},
           .work = work(factor::Dag{}),
           .dev = dev(factor::Dag{}),
           .fixed = Ps::bytes(hd_.n) * R + Ps::scratch(hd_.n)};
    for (const Forest &f : fs_) {
      for (const LeafId id : f.leaves)
        if (std::ranges::find(n.x, id) == n.x.end())
          n.x.push_back(id);
      n.work = std::max(n.work, work(f.d)), n.dev = std::max(n.dev, dev(f.d));
    }
    return n;
  }
  Rc init(Lease &, const Job &j) {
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
  // 好的因子条目 e 的 EvalStat (Ps = EvalProbes<...>, 作业跑完之后): 探针组填, 作用域与子树 wall 由本消费者补
  void fill(int e, const Job &j, EvalStat &st) const {
    const size_t k = factor_root(e);
    ps_[k].fill(j, st);
    st.scope = scope_;
    st.eval_ms = ms_[k];
  }
  // 好的因子条目 e 的择时调仓时刻 (Ps 含 IcPdfP, 每行一批那一趟跑完之后): 日内 rIC 峰 (Probe peak_rows; 钉住的档照钉 pin)
  rule::HoldRows peak(int e, const rule::HoldRows &pin = {}) const { return peak_rows(probes(e).template at<IcPdfP>().tod, hd_, pin); }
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

// 提频对拍 (Table.hpp【提频】的低线): 式 exprs (因子层写法) 在提频作用域 lifted 上评的根 ≡ 同池同年数原层的根, 在每个 lv 行末逐位相同 (掩码 + 有效值);
//   两边都是纯表达式根 (恒 CPU), 只比评估期末 kLiftCheckDays 个统计日, 不等即断言; 评估域不成 (库未建 …) = 无可对
inline constexpr size_t kLiftCheckDays = 3;
void check_lift(Lease &F, const FactorScope &lifted, std::span<const std::string> exprs);

} // namespace alpha::factors
