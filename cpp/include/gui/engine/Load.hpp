// Load — 评估域 / 分块计划 / 两侧特征库装载 / 进程唯一计算面 Store / 作业层 (全部因子服务、篮子账与观察工具共用):
//   结局 Rc; 评估域 Domain (domain_of: 所用库 + 评估期 + 预热 + A 轴) → 预算 Budget + 前后带 Bands → 分块 Plan (plan_chunks);
//   两侧严格对仗 (共享逐天并行骨架 read_days, 统一经 Store::pin 钉成 Block):
//     X (特征输入叶: LeafId → Leaf → XPlanes, load_x; 含池篮子复用的 bar.1d 估值七叶)
//     Y (截面门控 + 建仓可成交码 YCore + 标签平面 [hold] (含逐行池基准 / 满仓: 钉时 pool_mean) + 冲击平面 [金额段] (成本模型) → YPlanes, load_y)
//     一日的装载核 (叶 leaf_day / 门控 gate_day (因果), 收视图函数 PlanAt::of) 与实盘因子 (LiveFactor.hpp) 同一份: 盘上一日 disk_day (回测块 / 实盘尾窗) ⇄ 内存 LiveBar 张量 (临时整日 / 今日)
//   Store = 进程唯一的计算面 (线程池 ex + 库 lr + 宿主平面 LRU + 常驻算子/评估工作区 ExecSpace + 计算权优先级队列):
//     计算请求 FactorFlow (取消 / 进度 / 优先级) → 计算句柄 Lease (独占租约, 排到计算权才成; 计算核一律收它 = 持句柄即持计算权; 跨文件 / 跨趟零重分配复用).
//   作业层 = 需求 Need × 块消费者 Pass: open_job (Need → Job = 作业上下文) ⇄ run_job (唯一的块循环 = 一趟: init → 日窗内的块逐个钉住 → block → tap → finish);
//     eval_job = 两拍 (需求取自消费者 need(sc), 可经 edit 改: Inspect 整期一块); 两拍之间另有动作的直调两拍 (Search 首块定参 = 日窗只含块 0 的几趟 / Agent 观察另加 K 线叶与前后带并核日段).
//     块自述 (块号 k / 末块 last / 统计首行 u_lo); 块消费者两种对仗 (契约 need(sc) / init(F, j) / block(F, 块) / finish(j), 与探针的 init ⇄ finish 同构): 森林 ForestPass (Engine.hpp) ⇄ 篮子 BasketPass (Ledger.hpp);
//     块后另有动作的 (Search 首块定参与装载日志 / Agent 观察段内归约) 交 run_job 的块后钩子 tap(块).
#pragma once

#include "factor/Check.hpp" // check::Plane
#include "factor/Stat/Book.hpp"
#include "factor/Stat/Contract.hpp"
#include "features/Storage/FeaturePlane.hpp" // Day / LibReaders
#include "gui/engine/Table.hpp"              // FeatureTable / FactorScope / StatScope
#include "misc/epoch.hpp"
#include "misc/exec.hpp"
#include "misc/lru.hpp"
#include "shared/Progress.hpp"    // Progress
#include "shared/ReadRequest.hpp" // ReadScope

#include <atomic>
#include <cassert>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace GUI::Engine {

// ---- 评估结局 (装载 / 评估 / 全部服务同一个) ----
enum class Rc : uint8_t { Ok,
                          Empty,  // 评估域不成 (所用库未建 / 无共同落盘日 / 整期一块装不下 / 要冲击平面而成本模型未训练), why
                          Broken, // 特征叶值域越界 (全部根), why
                          Cancel,
                          Stale }; // 库判废 (弃平面缓存 + 置 kStaleMsg)
inline constexpr const char *kStaleMsg = "特征库判废 (池轴/字段表与当前不符), 需重算特征";
inline bool aborted(Rc rc) { return rc == Rc::Cancel || rc == Rc::Stale; }

// ---- 评估域 Domain 与分块计划 Plan ----
// 预热: FactorScope::years > 0 时评估期之前另装 max(⌈统计日 · kWarmFrac⌉, warm_days) 日, 只给时序回看, 不计统计 (库首不够则预热至多占一半)
inline constexpr double kWarmFrac = 0.1;
// 单窗最长回看 kMaxD 行折成的本层日数: 盖住 TS 口径根 TsRankRoll(ts_norm_d) 与任一单层窗, 统计期首行即满窗
constexpr size_t warm_days(int seg) { return static_cast<size_t>((factor::kMaxD + seg - 1) / seg); }
struct Domain {
  PoolId pool = kAllPool;       // 因子池
  LibMask used = 0;             // 所用库: 标签库 ∪ 叶所在库
  reader::ReadScope rs;         // main = 标签库, libs = used 各库清单, axis = A 轴, to = A → 各库轴
  std::vector<misc::Ymd> dates; // 装载日 = 预热 [0, warm) + 评估期 [warm, n) (升序; 评估期非空)
  std::vector<Day> days;        // [dates] 当日 + 承接日及其落盘位
  size_t warm = 0;              // 预热日数
  std::string key() const;      // 缓存键: 池 | 所用库目录 + 池轴 | 装载日首末 + 天数
  size_t stat_days() const { return dates.size() - warm; }
  misc::Ymd first() const { return dates[warm]; }
  std::vector<misc::Ymd> stat_dates() const { return {dates.begin() + static_cast<std::ptrdiff_t>(warm), dates.end()}; }
  bool uses(const Col &c) const { return used & lib_bit(lib_id(pool, c.tier)); }
};
void open_libs(const FactorScope &sc, LibReaders &lr);
LibMask used_libs(const FeatureTable &ft, PoolId pool, std::span<const LeafId> leaves);
// 规范串 canon (模板 / 具体式) 所用的库 = 标签库 ∪ 叶所在库: 同库集 = 同评估域 (组合按它分组共享森林)
LibMask libs_of(const FeatureTable &ft, PoolId pool, std::string_view canon);
bool span_of(const FeatureTable &ft, const FactorScope &sc, std::span<const LeafId> leaves, Domain &dm, std::string &why);
bool domain_of(const FeatureTable &ft, const FactorScope &sc, std::span<const LeafId> leaves, Domain &dm, std::string &why);
StatScope stat_scope(const FactorScope &sc, const Domain &dm, const char *backend);

// 宿主内存预算 (总内存 × kHostFrac − 当前已用) 与空闲显存预算 (空闲显存 × kVramFrac); Store::budget / vram 另加回本计算面可复用部分
inline constexpr double kHostFrac = 0.8;
inline constexpr double kVramFrac = 0.85;
double host_budget();
double vram_budget();

// 一块 = 评估域日 [d0, d1): 前带 [d0, s0) 只给回看 / lag / 交接链, 统计日 [s0, s1), 后带 [s1, d1) 只给续持; 首块 d0 = 0 (含整段预热)
struct Chunk {
  size_t d0 = 0, s0 = 0, s1 = 0, d1 = 0;
  int days() const { return static_cast<int>(d1 - d0); }
};
// 字节 / 格: load = 宿主块 (X + Y, 由两侧规格现算); work = 引擎宿主槽与暂存; dev = 显存; fixed = 与格无关的宿主常驻 (字节; 由作业的 Bytes 按评估域形状现乘)
struct Budget {
  double load = 0.0, work = 0.0, fixed = 0.0, dev = 0.0;
  double host(double n) const { return n * (load + work) + fixed; }
  double vram(double n) const { return n * dev; }
};
// 前后带日数; whole = 整期一块 (无带)
struct Bands {
  int front = 0, back = 0;
  bool whole = false;
};
struct Plan {
  std::vector<Chunk> chunks;
  int D = 0;            // 每块统计日上限
  double per_day = 0.0; // 每日格数 (seg × A)
  double host = 0.0;    // 宿主可用预算 (字节, 已扣 fixed)
  double vram = 0.0;    // 显存可用预算 (字节; dev = 0 → 0)
  double cache = 0.0;   // 全部块的装载量 (字节)
  int max_days() const;
  double max_cells() const { return max_days() * per_day; }
};
Plan plan_chunks(const Domain &dm, int seg, const Budget &b, Bands bd, double host, double vram = 0.0);

// ---- 两侧规格与平面: X ↔ Y 同形 (形状 = 契约 Span, 整块 t_lo = t_back = 0) ----
using factor::stat::Span;
// 评估域全段 (含预热) 的形状
inline Span dom_shape(const Domain &dm, int seg) { return {static_cast<int>(dm.days.size()) * seg, static_cast<int>(dm.rs.axis.size()), factor::geo_of(seg)}; }
// 线性字节式 (探针 / 账的常驻与暂存; 按评估域形状现乘): cell · T·A + row · T + day · 日数
struct Bytes {
  double cell = 0.0, row = 0.0, day = 0.0;
  constexpr Bytes operator+(const Bytes &o) const { return {cell + o.cell, row + o.row, day + o.day}; }
  constexpr Bytes operator*(double k) const { return {cell * k, row * k, day * k}; }
  double at(const Span &sh) const { return cell * static_cast<double>(sh.n()) + row * sh.T + day * sh.days(); }
};
struct YSpec {
  Holds hd;                // 持有期
  bool imp = false;        // 冲击平面 (全部金额段; 成本模型现算)
  bool ry = false;         // 标签秩 (Stat 根 · CPU)
  std::string key() const; // Y 的身份 (装载 / 缓存 / 设备标签会话按它) = 持有期 + 冲击 (含成本模型代号)
};
inline constexpr double kPlaneBytes = 5.0;

struct Leaf : factor::check::Plane {
  mutable std::map<factor::Dom, std::string> dom;
};

// ---- 一日的装载核 (回测块装载 ⇄ 实盘因子同一份): 源只在视图的日源 (盘上 DiskDay ⇄ 内存 LiveBar), 调度只在行段 [t0, t1) (回测整日 ⇄ 实盘逐拍接续) ----
// 平面列 c 第 t 行的源视图: 值行 v / 同层门控行 g (nullptr = 不门控) / A → 源库轴 ids (nullptr = 同轴) / 门控语义; v nullptr = 无源
struct View {
  const feature_storage_t *v = nullptr, *g = nullptr;
  const uint32_t *ids = nullptr;
  L2::ValidType vt = L2::ValidType::ALL;
  // 格 a (A 轴) → 源格 x (+ 门控值, 不门控 = 1); 无源 / 资产不在该库轴 → false
  bool get(size_t a, feature_storage_t &x) const {
    const uint32_t i = !v ? kAbsent : ids ? ids[a]
                                          : static_cast<uint32_t>(a);
    if (i == kAbsent)
      return false;
    x = v[i];
    return true;
  }
  bool get(size_t a, feature_storage_t &x, float &gv) const {
    if (!get(a, x))
      return false;
    gv = g ? static_cast<float>(g[ids ? ids[a] : a]) : 1.f;
    return true;
  }
};
// 日源契约: row(si, k, r, prev) = 源 si 读列表第 k 列 (k = 值列数 即门控列) 源行 r (prev = 前一交易日) 的全轴行首, 无源 nullptr; ids(库) = A → 该库轴
// 盘上一日 = 该日各源已 load_day 的暂存 (回测块 / 实盘尾窗日)
struct DiskDay {
  const Readers &rd;
  const IoSlot &sl;
  const feature_storage_t *row(size_t si, size_t k, size_t r, bool prev) const {
    const IoSlot::Buf &b = sl.src[si];
    return (prev ? b.has_prev : b.has_cur) ? col_row(prev ? &b.prev : &b.cur, k, r) : nullptr;
  }
  const uint32_t *ids(LibId l) const { return rd.ids[l]; }
};
// 读计划的视图定址: 平面列 c → (源, 源内值列), 一次定; view = 网格行 t 经 as-of 落到源行 (−1 = 前一交易日末行) 取日源的值行 + 同层门控行 (as-of 唯一一处)
struct PlanAt {
  const ReadPlan &plan;
  std::vector<std::pair<uint32_t, uint32_t>> at;
  explicit PlanAt(const ReadPlan &p) : plan(p), at(p.n()) {
    for (size_t si = 0; si < p.srcs.size(); ++si)
      for (size_t k = 0; k < p.srcs[si].slot.size(); ++k)
        at[p.srcs[si].slot[k]] = {static_cast<uint32_t>(si), static_cast<uint32_t>(k)};
  }
  template <class D>
  View view(const D &day, size_t c, size_t t) const {
    const auto [si, k] = at[c];
    const Source &s = plan.srcs[si];
    const bool prev = s.row[t] < 0;
    const size_t r = prev ? level_valid_rows(s.level) - 1 : static_cast<size_t>(s.row[t]);
    View w{.v = day.row(si, k, r, prev), .ids = day.ids(s.lib), .vt = s.cs.vts[k]};
    if (w.v && s.cs.gated())
      w.g = day.row(si, s.cs.n(), r, prev);
    return w;
  }
  // 日源 day 上的视图函数 (c, t) → view (leaf_day / gate_day 收它; day 须活过它)
  template <class D>
  auto of(const D &day) const {
    return [this, &day](size_t c, size_t t) { return view(day, c, t); };
  }
};
// 盘上一日 (回测块 read_days ⇄ 实盘尾窗同一份): 读计划各源该日读进暂存 sl → fn(该日的视图函数); 读后库判废 (stale()) → 不调 fn, false
template <class Stale, class Fn>
bool disk_day(const Readers &rd, const PlanAt &pa, const Day &day, IoSlot &sl, Stale &&stale, Fn &&fn) {
  load_day(rd, pa.plan, day, sl);
  if (stale())
    return false;
  const DiskDay disk{rd, sl};
  fn(pa.of(disk));
  return true;
}
// 叶一日的行 [t0, t1) (平面列 [0, out.size()) = 各叶): 门控不过 / 无源 / 不合值域口径 (fmeta::keep) = 无效格; off = 本日首行的格偏移
template <class ViewFn>
void leaf_day(const ViewFn &view, size_t t0, size_t t1, size_t A, std::span<Leaf> out, size_t off) {
  feature_storage_t x;
  float g;
  for (size_t t = t0; t < t1; ++t) {
    const size_t row = off + t * A;
    for (size_t i = 0; i < out.size(); ++i) {
      const View w = view(i, t);
      float *v = out[i].v.data() + row;
      uint8_t *m = out[i].m.data() + row;
      for (size_t a = 0; a < A; ++a) {
        const bool ok = w.get(a, x, g) && fmeta::keep(g, w.vt, x);
        v[a] = ok ? static_cast<float>(x) : 0.f;
        m[a] = ok;
      }
    }
  }
}
// 截面门控一日的行 [t0, t1): gate[t][a] = cs_valid ∧ 本日至行 t 已有成交行 (因果: 每行只看到它及之前); gate = 本日首行;
//   has = [A] 本日已累计的成交位 (t0 = 0 即清零, 否则接着行 [0, t0) 的)
template <class ViewFn>
void gate_day(const ViewFn &view, size_t ts_i, size_t cs_i, size_t t0, size_t t1, size_t A, std::vector<uint8_t> &has, uint8_t *gate) {
  feature_storage_t x;
  if (t0 == 0)
    has.assign(A, 0);
  assert(has.size() == A);
  for (size_t t = t0; t < t1; ++t) {
    const View wt = view(ts_i, t), wc = view(cs_i, t);
    for (size_t a = 0; a < A; ++a) {
      has[a] |= wt.get(a, x) && fmeta::data_valid(static_cast<float>(x));
      gate[t * A + a] = wc.get(a, x) && fmeta::data_valid(static_cast<float>(x)) && has[a];
    }
  }
}
struct YCore {
  std::vector<uint8_t> gate;
  std::vector<uint8_t> eo;
};
// 一个持有期的标签平面 = 契约 LabelPlanes (做多 lv / 名义 nv (只偏移型) / 有效位 m + 逐行池基准 mk / 满仓 cap)
using factor::stat::LabelPlanes;
// 期线矩阵 / 期线写端 / 一组账线 / 账线写端 (factor/Stat/Fold.hpp; 森林探针 ⇄ 篮子账同一份, Beta 选池账亦然)
using factor::stat::BookLines;
using factor::stat::BookSink;
using factor::stat::LedgerLines;
using factor::stat::Lines;

struct XPlanes {
  std::vector<const Leaf *> v; // [LeafId] 钉住的叶; nullptr = 不在块上
  const Leaf *find(LeafId id) const { return id < v.size() ? v[id] : nullptr; }
};
struct YPlanes {
  const uint8_t *gate = nullptr;
  const uint8_t *eo = nullptr;
  Holds hd;
  const LabelPlanes *labels[kHoldCount] = {}; // [hd 下标]
  const uint16_t *ry[kHoldCount] = {};        // [hd 下标]
  factor::stat::Impact imp;                   // 块首的冲击平面 [金额段][侧] (账集 Book.hpp; 不装 = 空) + 封顶 (作用域成本口径 CostSpec::top)
};
// 块上的标签 (契约 Labels: 各持有期标签 + 共用的 eo)
factor::stat::Labels labels_of(const YPlanes &y);

// 块视图 (自述): 评估域日段 ck 的钉住平面, 块号 k / 末块 last (止于评估期末) (x_gen = 层|域|日段|代, gen = x_gen + YSpec); s = 块形 + 统计行 [t_lo, t_hi) (X ↔ Y 同形);
//   u0 = 块行 0 的评估期行 (块行 t ↔ 评估期行 u0 + t; 首块含预热, 为负), u_lo() = 统计首行的评估期行; load_s = 本块装载用时 (秒; 全部命中缓存 = 0)
struct Block {
  Chunk ck;
  size_t k = 0;
  bool last = false;
  Span s;
  int u0 = 0;
  uint64_t x_gen = 0, gen = 0;
  double load_s = 0.0;
  XPlanes x;
  YPlanes y;
  std::vector<std::shared_ptr<const void>> pins;
  int u_lo() const { return u0 + s.t_lo; }
};
std::vector<const factor::check::Plane *> leaves_of(const Block &c, std::span<const LeafId> ids);

// 统计日窗 [lo, hi) (评估期日; 缺省 = 全期): 一趟只装统计日与之相交的块
struct Days {
  size_t lo = 0, hi = SIZE_MAX;
};
// 块后钩子缺省: 无
struct NoTap {
  void operator()(const Block &) const {}
};

// ---- Store: 进程唯一计算面 + 计算请求 FactorFlow → 计算句柄 Lease ----
enum class Prio : uint8_t { Batch,
                            Interactive };

class Lease;
struct Job;
// 唯一的块循环 (作业层; 钉块 Store::pin 只给它)
template <class P, class Tap = NoTap>
Rc run_job(Lease &F, const Job &j, P &p, Tap &&tap = {}, Days win = {});

// 引擎常驻执行环境接口 (Engine.cpp 实现唯一实例挂入 Store; 宿主与显存占用纳入 Store 统一预算)
struct ExecSpace {
  virtual ~ExecSpace() = default;
  virtual double host_bytes() const = 0;
  virtual double vram_bytes() const = 0;
  virtual void drop_host() = 0;
  virtual void clear() = 0;
};

class Store {
public:
  static Store &get();
  misc::exec::ForkJoin ex;
  LibReaders lr;

  double budget() const;
  double vram() const;
  void clear();
  Rc fail(); // 读库中断的结局: 库判废 → 弃缓存 Stale, 否则 Cancel

  ExecSpace *exec() const {
    own();
    return exec_.get();
  }
  void set_exec(std::unique_ptr<ExecSpace> e) {
    own();
    exec_ = std::move(e);
  }

private:
  friend class misc::Epochal<Store>;
  friend class Lease;
  template <class P, class Tap>
  friend Rc run_job(Lease &, const Job &, P &, Tap &&, Days);
  Store();
  bool acquire(Prio p, const std::atomic<bool> &cancel);
  void release();
  // 作业 j 的块 k 钉成 c (命中缓存的平面直接钉, 其余按作业的 X 叶 / Y 规格装载后入缓存)
  Rc pin(Lease &F, const Job &j, size_t k, Block &c);
  template <class T>
  std::shared_ptr<const T> find(const std::string &key);
  template <class T>
  std::shared_ptr<const T> put(const std::string &key, T &&v, double bytes);
  template <class T, class Set>
  bool hit(Block &c, const std::string &key, Set &&set);
  template <class T, class Set>
  void land(Block &c, const std::string &key, T &&v, double n, Set &&set);
  void room(double need, double reserve);
  void own() const { assert(owner_ == std::this_thread::get_id() && "Store 只给计算权持有者"); }

  std::mutex mu_;
  std::condition_variable cv_;
  bool busy_ = false;
  int waiting_[2] = {};
  std::thread::id owner_;
  misc::Lru<std::string, void> cache_; // 宿主平面 (代价 = 字节; 钉着的不逐)
  std::unique_ptr<ExecSpace> exec_;
  uint64_t epoch_ = 0;
};

// 计算请求 (服务 / Lab 各持一份, 不碰 Store): 取消位 + 进度面 + 优先级
struct FactorFlow {
  const std::atomic<bool> &cancel;
  Progress &prog;
  Prio prio;
  FactorFlow(const std::atomic<bool> &cancel, Progress &prog, Prio prio = Prio::Interactive) : cancel(cancel), prog(prog), prio(prio) {}
};

// 计算句柄 = 独占租约: 按请求的优先级排到计算权才成 (取消即不成); 计算面 S 与请求的取消 / 进度都经它, 计算核一律收它 (持句柄即持计算权)
class Lease {
public:
  Store &S;
  const std::atomic<bool> &cancel;
  Progress &prog;

  explicit Lease(const FactorFlow &f) : S(Store::get()), cancel(f.cancel), prog(f.prog), held_(S.acquire(f.prio, f.cancel)) {}
  ~Lease() {
    if (held_)
      S.release();
  }
  Lease(const Lease &) = delete;
  Lease &operator=(const Lease &) = delete;
  explicit operator bool() const { return held_; }

private:
  const bool held_;
};

// ---- 作业层: Need → open_job → Job ⇄ run_job (唯一的块循环 = 一趟); eval_job = 两拍 ----
// 前后带: 前带 = 回看 look 行 + 最长持有期 (rAC lag / 前一批) 折日 + 交接链 kChainDays 日 (只同刻型的链跨日; 分钟型的链不出当日, 锚点型不交接);
//   后带 = 最长持有期折日 (续持 / 整批平仓的 E 价点)
inline Bands bands_of(int look, const Holds &hd, int seg) {
  const int h = factor::stat::hold_reach(hd, seg);
  bool same = false;
  for (int i = 0; i < hd.n; ++i)
    same = same || hold_kind(hd.k[i]) == HoldKind::Same;
  return {(look + h + seg - 1) / seg + (same ? kChainDays : 0), (h + seg - 1) / seg};
}

// 一个作业对装载与预算的全部要求 (块消费者 need(sc) 给: ForestPass ⇄ BasketPass; 唯一消费方 open_job; 交给它前可改: eval_job 的 edit (Inspect 整期一块) / Agent 观察另加 K 线叶 / 前后带 / 工作量)
struct Need {
  std::vector<LeafId> x;        // X 叶
  Holds hd;                     // Y 标签的持有期
  bool imp = false;             // Y 冲击平面
  bool ry = false;              // Y 标签秩 (Stat 根 · CPU)
  Bands bands;                  // 前后带 (whole = 整期一块: 装不下即封顶年数)
  double work = 0.0, dev = 0.0; // 每格的宿主工作量 / 显存 (装载量由两侧规格现算)
  Bytes fixed;                  // 与格无关的宿主常驻 (按评估域形状现乘; 年数封顶时随之重算)
};

// 一个作业 = 作业上下文 (open_job 定后只读; 块消费者 / 探针的 init ⇄ finish 读它; 可跑多趟); 作用域 sc 须活过作业
struct Job {
  const FactorScope *sc = nullptr;
  std::vector<LeafId> x; // X 叶
  YSpec y;               // Y 规格
  Bands bands;
  Budget b;
  Domain dm;
  Plan P;
  std::string why;
  const FeatureTable &ft() const { return *sc->ft; }
  double reserve() const { return P.max_cells() * b.work + b.fixed; }
  // 作业形: 层每日行数 / A 轴 / 评估期日数 · 行数 / 标签持有期 / 冲击平面
  int seg() const { return ft().seg; }
  int A() const { return static_cast<int>(dm.rs.axis.size()); }
  int days() const { return static_cast<int>(dm.stat_days()); }
  int rows() const { return days() * seg(); }
  const Holds &hd() const { return y.hd; }
  bool imp() const { return y.imp; }
};

// 第一拍 (唯一的作业入口): 评估域 → 两侧规格 → 前后带 → 预算 (整期一块装不下即封顶年数, Empty) → 分块计划
Rc open_job(Lease &F, const FactorScope &sc, Need n, Job &j);

// 第二拍 = 唯一的块循环 = 一趟: 块消费者 p (ForestPass ⇄ BasketPass) init(F, j) → 日窗 win 内的块逐个钉住 → p.block(F, 块) → tap(块) → finish(j);
//   init / 装载 / 块非 Ok 或取消即返回 (不 finish). 进度: 外层计数 块 = 日窗内第几块 (块内装载 / 评估各自 begin)
template <class P, class Tap>
Rc run_job(Lease &F, const Job &j, P &p, Tap &&tap, Days win) {
  const size_t warm = j.dm.warm;
  assert(!j.P.chunks.empty() && win.lo < win.hi);
  if (const Rc rc = p.init(F, j); rc != Rc::Ok)
    return rc;
  std::vector<size_t> ks; // 日窗内的块
  for (size_t k = 0; k < j.P.chunks.size(); ++k)
    if (const Chunk &ck = j.P.chunks[k]; ck.s1 - warm > win.lo && ck.s0 - warm < win.hi)
      ks.push_back(k);
  for (size_t i = 0; i < ks.size(); ++i) {
    const size_t k = ks[i];
    F.prog.at(ProgLevel::Chunk, i + 1, ks.size());
    F.prog.at(ProgLevel::Read, 0, 0), F.prog.at(ProgLevel::Forest, 0, 0); // 块内两层逐块重来 (钉块报读盘, 块消费者报森林)
    Block c;
    if (const Rc rc = F.S.pin(F, j, k, c); rc != Rc::Ok)
      return rc;
    if (const Rc rc = p.block(F, std::as_const(c)); rc != Rc::Ok)
      return rc;
    tap(std::as_const(c));
    if (F.cancel.load(std::memory_order_relaxed))
      return Rc::Cancel;
  }
  p.finish(j);
  return Rc::Ok;
}

// 块消费者缺省: 无 (只钉块给块后钩子看: Search 首块定参)
struct NoPass {
  Rc init(Lease &, const Job &) { return Rc::Ok; }
  Rc block(Lease &, const Block &) { return Rc::Ok; }
  void finish(const Job &) {}
};
// 需求改写缺省: 不改
struct NoEdit {
  void operator()(Need &) const {}
};
// 作业 = 两拍: open_job(p.need(sc), 经 edit 改) → run_job(p)
template <class P, class Edit = NoEdit>
Rc eval_job(Lease &F, const FactorScope &sc, P &p, Job &j, Edit &&edit = {}) {
  Need n = p.need(sc);
  edit(n);
  const Rc rc = open_job(F, sc, std::move(n), j);
  return rc == Rc::Ok ? run_job(F, j, p) : rc;
}

} // namespace GUI::Engine
