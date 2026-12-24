// Load — include 因子 Stat CPU 头 (标签秩 prep_label / 池基准 pool_mean), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/engine/factors/load/Load.hpp"
#include "alpha/engine/cost/Model.hpp"

#include "features/engine/schema/Levels.hpp"
#include "features/engine/schema/MetaCol.hpp" // metacol::valid / keep / finite
#include "features/engine/schema/Schema.hpp"
#include "features/engine/store/read/Load.hpp"
#include "features/engine/store/read/Reader.hpp"
#include "features/engine/store/read/Request.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/os/Sys.hpp" // memory_usage
#include "lib/base/time/Date.hpp"
#include "lib/factor/eval/GpuRun.hpp"     // available / mem_info
#include "lib/factor/stat/book/Book.hpp"  // pool_mean
#include "lib/factor/stat/reduce/Cpu.hpp" // prep_label / Workspace

#include <algorithm>
#include <bit>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

static_assert([] {
  for (size_t i = 0; i < alpha::factors::kFactorLevelCount; ++i) {
    const alpha::factors::FactorLevel &l = alpha::factors::kFactorLevels[i];
    const factor::Geo g = l.geo();
    if (l.id != i)
      return false;
    for (int t = 0; t < g.S; ++t)
      if (static_cast<size_t>(g.minute(t)) != features::L_sec_to_L_1min(features::level_end_sec(l.level, static_cast<size_t>(t)) - 1))
        return false;
  }
  return true;
}(),
              "kFactorLevels 与 factor::kGeos / 特征库层 (行末分钟) 不符");

namespace alpha::factors {

using features::store::RowView;

Lease::Lease(const FactorFlow &f) : S(Store::get()), cancel(f.cancel), progress(f.progress), held_(S.acquire(f.prio, f.cancel)) {}
Lease::~Lease() {
  if (held_)
    S.release();
}

namespace {

// 宿主内存预算 (总内存 × kHostFrac − 当前已用) 与空闲显存预算 (空闲显存 × kVramFrac); Store::budget / vram 另加回本计算面可复用部分
constexpr double kHostFrac = 0.8;
constexpr double kVramFrac = 0.85;

double host_budget() {
  const base::MemUsage mu = base::mem_usage();
  return kHostFrac * static_cast<double>(mu.total_bytes) - static_cast<double>(mu.used_bytes);
}

double vram_budget() {
  size_t vfree = 0, vtotal = 0;
  factor::eval::gpu::mem_info(&vfree, &vtotal);
  return kVramFrac * static_cast<double>(vfree);
}

} // namespace

// ============================================================================
// 两侧规格与逐天并行装载: load_x ↔ load_y
// ============================================================================

std::string YSpec::key() const {
  std::string k = "h";
  for (int i = 0; i < hd.n; ++i)
    k += "," + std::to_string(hd.k[i]);
  return k;
}

namespace {

using U16 = std::vector<uint16_t>;
constexpr int kImpPlanes = rule::kAmtCount * rule::kSideCount; // 冲击平面的片数 [金额段][侧]
template <class T>
inline constexpr double kCellBytes = 0.0;
template <>
inline constexpr double kCellBytes<YCore> = 2.0;
template <>
inline constexpr double kCellBytes<LabelPlanes> = kPlaneBytes;
template <>
inline constexpr double kCellBytes<U16> = 2.0;
template <>
inline constexpr double kCellBytes<Leaf> = kPlaneBytes;

// 一格建仓可成交码: 落盘码 → 因子评估口径 (涨跌停都不交易, Mode.hpp eo_no_limit)
uint8_t eo_cell(const RowView &w, size_t a, bool in) {
  features::FeatureFloat x = {};
  const bool got = in && w.get(a, x);
  return factor::stat::eo_no_limit(features::metacol::entry_code(got, x));
}
// 一格标签: 做多 (w[0]) 与名义 (w[1], 只偏移型; nom = false 则不读), 解码同原料带 (metacol::lab_bits)
void lab_cell(const RowView (&w)[2], bool nom, size_t a, bool in, LabelPlanes &p, size_t i) {
  features::FeatureFloat x[2] = {};
  const bool got = w[0].get(a, x[0]) && (!nom || w[1].get(a, x[1]));
  const features::metacol::LabBits b = features::metacol::lab_bits(in && got, x[0], x[1], nom);
  p.lv[i] = b.lv;
  if (nom)
    p.nv[i] = b.nv;
  p.m[i] = b.m;
}

// 读计划的列 (请求序) + 其中按前一交易日读的 (read_plan prior)
struct ColList {
  features::PoolId pool;
  std::vector<features::ColRef> refs;
  std::vector<uint32_t> prior;
  size_t add(const Col &c, bool pri = false) {
    if (pri)
      prior.push_back(static_cast<uint32_t>(refs.size()));
    refs.push_back(c.ref(pool));
    return refs.size() - 1;
  }
};

Span shape_of(const Job &j, const Chunk &k) {
  assert(k.d0 < k.d1 && k.d1 <= j.dm.days.size());
  Span s;
  s.A = k.width(j.A());
  s.g = factor::geo_of(j.seg());
  s.T = k.days() * j.seg();
  assert(s.A >= 2 && s.A <= factor::stat::kMaxA && "资产轴超 Stat 容量 (kMaxA)");
  assert(static_cast<long long>(s.T) * s.A < (1LL << 31));
  return s;
}

template <class OnDay>
bool read_days(Lease &F, const Job &j, const Chunk &k, ColList cols, OnDay &&on_day) {
  const FeatureTable &ft = j.ft();
  const Domain &dm = j.dm;
  const features::store::LibReaders &lr = F.S.lr;
  base::exec::ForkJoin &ex = F.S.ex;
  const size_t n_cols = cols.refs.size();
  assert(n_cols > 0);
  F.progress.begin(base::Phase::Loading, k.d1 - k.d0);
  const features::store::ReadPlan plan = features::store::read_plan(factor_level(ft.lv).level, features::store::Rows::AsOf, /*carry=*/true, std::move(cols.refs), cols.prior);
  const features::store::PlanAt pa(plan);
  features::store::Readers rd = dm.rs.readers(lr.ptr);
  features::PerLib<std::vector<uint32_t>> to;
  if (!k.axis.empty())
    for (const features::LibId l : features::lib_ids()) {
      if (!rd.rd[l])
        continue;
      if (!rd.ids[l])
        rd.ids[l] = k.axis.data();
      else {
        to[l].reserve(k.axis.size());
        for (const uint32_t a : k.axis)
          to[l].push_back(rd.ids[l][a]);
        rd.ids[l] = to[l].data();
      }
    }
  std::vector<features::store::IoSlot> slots(static_cast<size_t>(ex.threads()));
  for (features::store::IoSlot &s : slots)
    s.prepare(plan, dm.rs.sizes(), n_cols);

  ex.tasks(static_cast<int>(k.d1 - k.d0), [&](int di, int ti) {
    if (F.cancel.load(std::memory_order_relaxed))
      return;
    const size_t d = static_cast<size_t>(di), tid = static_cast<size_t>(ti);
    const features::store::Day &day = dm.days[k.d0 + d];
    if (disk_day(rd, pa, day, slots[tid], [&] { return lr.stale(); }, [&](const auto &view) { on_day(view, day, d, tid); }))
      F.progress.publish(1);
  });
  return !F.cancel.load(std::memory_order_relaxed) && !lr.stale();
}

// 每格装载字节: X 叶 + Y 规格 (门控 / 标签 / 冲击平面 / 标签秩)
double cell_bytes(const Need &n) {
  const YSpec &y = n.y;
  return kCellBytes<Leaf> * static_cast<double>(n.x.size()) + kCellBytes<YCore> + kCellBytes<LabelPlanes> * y.hd.n +
         kCellBytes<U16> * ((y.imp ? kImpPlanes : 0) + (y.ry ? y.hd.n : 0));
}

bool load_x(Lease &F, const Job &j, const Chunk &k, std::span<const LeafId> ids, std::vector<Leaf> &out) {
  TRACE_N("FactorsLoadX");
  const FeatureTable &ft = j.ft();
  const Span sh = shape_of(j, k);
  const size_t A = static_cast<size_t>(sh.A), n = sh.n(), VR = static_cast<size_t>(ft.seg), nf = ids.size();
  ColList cols{j.dm.pool, {}, {}};
  out.assign(nf, Leaf{});
  for (size_t i = 0; i < nf; ++i) {
    const FeatureCol &c = ft.x.leaves[ids[i]];
    assert(c.allowed || c.target);
    cols.add(c);
    out[i].resize(n);
  }
  return read_days(F, j, k, std::move(cols), [&](const auto &view, const features::store::Day &, size_t d, size_t) { leaf_day(view, 0, VR, A, std::span<Leaf>(out), d * VR * A); });
}

// 相邻 N 列 [c0, c0 + N) 第 t 行的视图 ⇄ 其在格 a 的值 (任一列无源 → false)
template <size_t N, class ViewFn>
void views_at(const ViewFn &view, size_t c0, size_t t, RowView (&w)[N]) {
  for (size_t i = 0; i < N; ++i)
    w[i] = view(c0 + i, t);
}
template <size_t N>
bool cells_at(const RowView (&w)[N], size_t a, float (&o)[N]) {
  bool on = true;
  for (size_t i = 0; i < N; ++i) {
    features::FeatureFloat x = {};
    on = on && w[i].get(a, x);
    o[i] = static_cast<float>(x);
  }
  return on;
}

// imp = 装冲击平面 (全部金额段一张 [金额段][侧][n]; 成本模型逐格现算: 日半 cost::Day = 前一交易日列一资产一日一份 ⇄ 行半 = 本层行的 as-of 列 + 行末时刻 → 冲击金额段格点; 门控外 0, 输入不可用 +inf)
bool load_y(Lease &F, const Job &j, const Chunk &k, const YCore *have, YCore &core, const rule::Holds &hd, bool imp, std::vector<LabelPlanes> &labels, U16 &costs) {
  TRACE_N("FactorsLoadY");
  constexpr size_t kNone = SIZE_MAX;
  const FeatureTable &ft = j.ft();
  const Span sh = shape_of(j, k);
  const size_t A = static_cast<size_t>(sh.A), n = sh.n(), VR = static_cast<size_t>(ft.seg), H = static_cast<size_t>(hd.n);
  assert((!have || H > 0 || imp) && "无可装");
  ColList cols{j.dm.pool, {}, {}};
  size_t ts_i = kNone, cs_i = kNone, eo_i = kNone;
  if (!have) {
    ts_i = cols.add(ft.y.ts), cs_i = cols.add(ft.y.cs), eo_i = cols.add(ft.y.entry);
    assert(cols.refs[ts_i].lib == j.dm.rs.main && "门控 / 标签在标签库");
  }
  std::vector<size_t> lab_at(H);
  for (size_t i = 0; i < H; ++i) { // 做多 / 名义列相邻 (lab_at[i] + 腿; 锚点型只一列)
    assert(ft.y.has(hd.k[i]) && "持有期不在本层标签里");
    const LabCols &lc = ft.y.lab[hd.k[i]];
    lab_at[i] = cols.add(lc.lv);
    if (hold_offset(hd.k[i]))
      cols.add(lc.nv);
  }
  size_t day_at = kNone, row_at = kNone; // 成本模型两半的列: 日 kDayCols ⇄ 行 kRowCols (各自相邻)
  std::shared_ptr<const cost::Model> model;
  std::vector<double> mret; // [块内日] 全市场
  if (imp) {
    model = cost::cur();
    assert(model && "成本模型在作业开后没了 (open_job 已核过有)");
    day_at = cols.refs.size();
    for (const Col &c : ft.y.cost_day)
      cols.add(c, /*pri=*/true);
    row_at = cols.refs.size();
    for (const Col &c : ft.y.cost_row)
      cols.add(c);
    std::vector<base::Ymd> ds;
    for (size_t d = k.d0; d < k.d1; ++d)
      ds.push_back(j.dm.days[d].date);
    mret = cost::market(ds);
  }

  if (!have) {
    core = YCore{};
    core.gate.assign(n, 0);
    core.eo.assign(n, 0);
  }
  const YCore &g = have ? *have : core;
  assert(g.gate.size() == n && "门控与块不同形");
  labels.assign(H, LabelPlanes{});
  for (size_t i = 0; i < H; ++i)
    labels[i].assign(static_cast<size_t>(sh.T), A, hold_offset(hd.k[i]));
  costs.assign(imp ? kImpPlanes * n : 0, 0); // [金额段][侧][n]
  constexpr uint16_t kInf = 0x7C00;
  const size_t threads = static_cast<size_t>(F.S.ex.threads());
  std::vector<std::vector<uint8_t>> has_data(threads);
  std::vector<std::vector<std::optional<cost::Day>>> pri(imp ? threads : 0); // [线程][A] 本日日半

  return read_days(F, j, k, std::move(cols), [&](const auto &view, const features::store::Day &, size_t d, size_t tid) {
    if (!have)
      gate_day(view, ts_i, cs_i, 0, VR, A, has_data[tid], core.gate.data() + d * VR * A);
    if (imp) {
      std::vector<std::optional<cost::Day>> &P = pri[tid];
      P.assign(A, std::nullopt);
      RowView w[cost::kDayN];
      views_at(view, day_at, 0, w);
      for (size_t a = 0; a < A; ++a)
        if (float dy[cost::kDayN]; cells_at(w, a, dy))
          P[a] = model->day(dy, mret[d]);
    }
    for (size_t t = 0; t < VR; ++t) {
      const size_t row = (d * VR + t) * A;
      if (!have) {
        const RowView w = view(eo_i, t);
        for (size_t a = 0; a < A; ++a)
          core.eo[row + a] = eo_cell(w, a, core.gate[row + a]);
      }
      for (size_t i = 0; i < H; ++i) {
        const bool nom = hold_offset(hd.k[i]);
        const RowView w[2] = {view(lab_at[i], t), nom ? view(lab_at[i] + 1, t) : RowView{}};
        for (size_t a = 0; a < A; ++a)
          lab_cell(w, nom, a, g.gate[row + a], labels[i], row + a);
      }
      if (!imp)
        continue;
      const std::vector<std::optional<cost::Day>> &P = pri[tid];
      RowView w[cost::kRowN];
      views_at(view, row_at, t, w);
      const size_t sec = features::level_end_sec(factor_level(ft.lv).level, t) - 1; // 本层行 t 收行的交易秒 (行半的 as-of 时刻)
      for (size_t a = 0; a < A; ++a) {
        if (!g.gate[row + a])
          continue;
        float rw[cost::kRowN];
        const std::optional<cost::Impact> c = P[a] && cells_at(w, a, rw) ? model->impact(*P[a], rw, sec) : std::nullopt;
        for (int q = 0; q < rule::kAmtCount; ++q)
          for (int s = 0; s < rule::kSideCount; ++s)
            costs[static_cast<size_t>(q * rule::kSideCount + s) * n + row + a] = c ? std::bit_cast<uint16_t>(static_cast<features::FeatureFloat>((*c)[q][s])) : kInf;
      }
    }
  });
}

} // namespace

factor::stat::Labels labels_of(const YPlanes &y) {
  assert(y.hd.n > 0 && y.eo && "标签未钉");
  factor::stat::Labels out;
  out.hd = y.hd;
  out.eo = y.eo;
  for (int h = 0; h < y.hd.n; ++h) {
    assert(y.labels[h]);
    out.l[h] = factor::stat::label_of(*y.labels[h], y.ry[h]);
  }
  return out;
}

std::vector<const factor::HostPlane *> leaves_of(const Block &c, std::span<const LeafId> ids) {
  std::vector<const factor::HostPlane *> in;
  in.reserve(ids.size());
  for (const LeafId id : ids) {
    const Leaf *p = c.x.find(id);
    assert(p && "叶不在块上 (Job::x)");
    in.push_back(p);
  }
  return in;
}

// ============================================================================
// Store
// ============================================================================

Store::Store() : ex(base::exec::hw()) {}

Store &Store::get() {
  static base::Epochal<Store> s;
  return s.get();
}

bool Store::acquire(Prio p, const std::atomic<bool> &cancel) {
  const size_t i = static_cast<size_t>(p), hi = static_cast<size_t>(Prio::Interactive);
  std::unique_lock<std::mutex> lock(mu_);
  ++waiting_[i];
  while (busy_ || (p == Prio::Batch && waiting_[hi] > 0)) {
    if (cancel.load(std::memory_order_relaxed)) {
      --waiting_[i];
      cv_.notify_all();
      return false;
    }
    cv_.wait_for(lock, std::chrono::milliseconds(20));
  }
  --waiting_[i];
  busy_ = true;
  owner_ = std::this_thread::get_id();
  return true;
}

void Store::release() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    own();
    busy_ = false;
    owner_ = {};
  }
  cv_.notify_all();
}

template <class T>
std::shared_ptr<const T> Store::find(const std::string &key) {
  const std::shared_ptr<const void> *p = cache_.find(key);
  return p ? std::static_pointer_cast<const T>(*p) : nullptr;
}

template <class T>
std::shared_ptr<const T> Store::put(const std::string &key, T &&v, double bytes) {
  std::shared_ptr<const T> p = std::make_shared<const T>(std::forward<T>(v));
  cache_.put(key, p, bytes);
  return p;
}

template <class T, class Set>
bool Store::hit(Block &c, const std::string &key, Set &&set) {
  const std::shared_ptr<const T> p = find<T>(key);
  if (!p)
    return false;
  set(*p);
  c.pins.push_back(p);
  return true;
}

template <class T, class Set>
void Store::land(Block &c, const std::string &key, T &&v, double n, Set &&set) {
  static_assert(!std::is_reference_v<T>, "land 只收新装的平面 (右值)");
  const std::shared_ptr<const T> p = put(key, std::forward<T>(v), kCellBytes<T> * n);
  set(*p);
  c.pins.push_back(p);
}

double Store::budget() const {
  own();
  return host_budget() + cache_.cost() + (exec_ ? exec_->host_bytes() : 0.0);
}

double Store::vram() const {
  own();
  if (!factor::eval::gpu::available())
    return 0.0;
  return vram_budget() + kVramFrac * (exec_ ? exec_->vram_bytes() : 0.0);
}

void Store::room(double need, double reserve) {
  own();
  double ex_b = exec_ ? exec_->host_bytes() : 0.0;
  const double cap = host_budget() + cache_.cost() + ex_b;
  const auto fits = [&] { return cache_.cost() + std::max(ex_b, reserve) + need <= cap; };
  cache_.trim([&](double) { return !fits(); });
  if (!fits() && exec_ && ex_b > reserve) {
    exec_->drop_host();
    ex_b = 0.0;
  }
}

void Store::clear() {
  own();
  cache_.clear();
  if (exec_)
    exec_->clear();
  ++epoch_;
}

Rc Store::fail() {
  if (!lr.stale())
    return Rc::Cancel;
  clear();
  return Rc::Stale;
}

// cs_valid 在同一交易日的所有层相同。只取日层一行, 复用到同域的全部文件。
Rc Store::prepare_members(Lease &F, Job &j) {
  own();
  if (j.members || j.seg() == 1 || j.dm.pool == features::kAllPool)
    return Rc::Ok;
  const std::string key = "members|" + j.dm.key(j.dm.rs.main, 0, j.dm.days.size());
  j.members = find<Members>(key);
  if (j.members)
    return Rc::Ok;
  const auto &rd = *lr.ptr[j.dm.rs.main];
  Members days(j.dm.days.size());
  const size_t cs = features::level_col(features::TierId::Bar, features::L_1day, "cs_valid");
  F.progress.begin(base::Phase::Loading, days.size());
  ex.rows(static_cast<int>(days.size()), [&](int lo, int hi, int) {
    features::store::Reader::DayColumns dc;
    dc.bind(j.dm.rs.axis.size(), features::L_1day, {cs});
    for (int d = lo; d < hi; ++d) {
      if (F.cancel.load(std::memory_order_relaxed) || rd.stale())
        return;
      rd.read(j.dm.days[d].date, dc);
      if (rd.stale())
        return;
      for (uint32_t a = 0; a < dc.A; ++a)
        if (features::metacol::data_valid(dc.at(0, 0, a)))
          days[d].push_back(a);
      F.progress.publish(1);
    }
  });
  if (F.cancel.load(std::memory_order_relaxed) || rd.stale())
    return fail();
  size_t bytes = days.capacity() * sizeof(Members::value_type);
  for (const auto &v : days)
    bytes += v.capacity() * sizeof(uint32_t);
  j.members = put(key, std::move(days), static_cast<double>(bytes));
  return Rc::Ok;
}

Rc Store::pin(Lease &F, const Job &j, size_t ki, Block &c) {
  TRACE_N("FactorsPin");
  own();
  assert(&F.S == this && ki < j.P.chunks.size());
  const Chunk &k = j.P.chunks[ki];
  assert(k.d0 <= k.s0 && k.s0 < k.s1 && k.s1 <= k.d1 && k.d1 <= j.dm.days.size());
  const FeatureTable &ft = j.ft();
  // 公共门控、标签、冲击与 Bar 叶只看主库。同一日段不因旁读 Lob 或作业起点不同而重装。
  const auto main = j.dm.rs.main;
  const std::string base = std::string(factor_level(ft.lv).name) + "|" + j.dm.key(main, k.d0, k.d1) + (k.axis.empty() ? "|" : "|members|");
  std::string side;
  for (const features::LibId l : features::lib_ids())
    if (l != main && j.dm.rs.has(l))
      side += j.dm.key(l, k.d0, k.d1) + "|";
  const Span sh = shape_of(j, k);
  const double n = static_cast<double>(sh.n());
  c = Block{};
  const Measure elapsed{c.ms.load};
  c.d0 = k.d0;
  if (ki && !k.axis.empty()) {
    const auto &prev = j.P.chunks[ki - 1].axis;
    if (prev != k.axis) {
      c.remap.assign(prev.size(), UINT32_MAX);
      size_t i = 0;
      for (uint32_t a = 0; a < k.axis.size() && i < prev.size(); ++a) {
        while (i < prev.size() && prev[i] < k.axis[a])
          ++i;
        if (i < prev.size() && prev[i] == k.axis[a])
          c.remap[i++] = a;
      }
    }
  }
  c.k = ki;
  c.last = ki + 1 == j.P.chunks.size();
  c.s = sh;
  c.u0 = (static_cast<int>(k.d0) - static_cast<int>(j.dm.warm)) * ft.seg;
  c.s.t_lo = static_cast<int>(k.s0 - k.d0) * ft.seg, c.s.t_back = static_cast<int>(k.d1 - k.s1) * ft.seg;
  c.x_gen = std::hash<std::string>{}(base + side + "#" + std::to_string(epoch_));
  c.gen = std::hash<std::string>{}(base + j.n.y.key() + "#" + std::to_string(epoch_));
  c.x.v.assign(ft.x.leaves.size(), nullptr);
  YPlanes &y = c.y;
  y.hd = j.hd(), y.imp.top = static_cast<float>(j.sc->cost.top);
  if (y.hd.n > 0)
    factor::stat::assert_holds(y.hd, sh.g.S);

  const auto key = [&](char role, uint64_t id) { return base + role + std::to_string(id); };
  const auto leaf_key = [&](LeafId id) {
    const auto &leaf = ft.x.leaves[id];
    return leaf.ref(j.dm.pool).lib == main ? key('x', id) : key('x', id) + "|" + side;
  };
  const auto impact_key = j.imp() ? key('i', cost::cur_gen()) : std::string{};
  const YCore *core = nullptr;
  const auto set_core = [&](const YCore &p) { core = &p, y.gate = p.gate.data(), y.eo = p.eo.data(); };
  const auto set_hold = [&y](int i) { return [&y, i](const LabelPlanes &p) { y.labels[i] = &p; }; };
  const auto set_imp = [&y, n](const U16 &p) { y.imp.p = p.data(), y.imp.n = static_cast<size_t>(n); };
  const auto set_rank = [&y](int i) { return [&y, i](const U16 &p) { y.ry[i] = p.data(); }; };
  const auto set_leaf = [&c](LeafId id) { return [&c, id](const Leaf &p) { c.x.v[id] = &p; }; };

  hit<YCore>(c, key('g', 0), set_core);
  rule::Holds mh;
  std::vector<int> mh_at, mr;
  std::vector<LeafId> mx;
  for (int i = 0; i < y.hd.n; ++i) {
    if (!hit<LabelPlanes>(c, key('h', y.hd.k[i]), set_hold(i)))
      mh.k[mh.n++] = y.hd.k[i], mh_at.push_back(i);
    if (j.n.y.ry && !hit<U16>(c, key('r', y.hd.k[i]), set_rank(i)))
      mr.push_back(i);
  }
  const bool mi = j.imp() && !hit<U16>(c, impact_key, set_imp);
  for (const LeafId id : j.n.x)
    if (!hit<Leaf>(c, leaf_key(id), set_leaf(id)))
      mx.push_back(id);

  const double need = n * ((core ? 0.0 : kCellBytes<YCore>)+kCellBytes<LabelPlanes> * mh.n + kCellBytes<U16> * static_cast<double>((mi ? kImpPlanes : 0) + mr.size()) +
                           kCellBytes<Leaf> * static_cast<double>(mx.size()));
  room(need, j.reserve());
  if (need <= 0.0)
    return Rc::Ok;
  const bool want_y = !core || mh.n > 0 || mi;
  const size_t n_reads = static_cast<size_t>(want_y) + static_cast<size_t>(!mx.empty()); // 本块要读盘几趟 (标签侧 / 叶侧): 进度外层计数
  size_t i_read = 0;
  if (want_y) {
    YCore got;
    std::vector<LabelPlanes> labs;
    U16 cs;
    F.progress.at(base::ProgressLevel::Read, ++i_read, n_reads);
    if (!load_y(F, j, k, core, got, mh, mi, labs, cs))
      return fail();
    const uint8_t *eo = (core ? *core : got).eo.data();
    for (int i = 0; i < mh.n; ++i) // 池基准 / 满仓 (与因子无关; 交接链在块内走, 统计行由前后带盖住)
      factor::stat::pool_mean(ex, labs[static_cast<size_t>(i)], eo, hold_on(mh.k[i], sh.g));
    if (!core)
      land(c, key('g', 0), std::move(got), n, set_core);
    for (int i = 0; i < mh.n; ++i)
      land(c, key('h', mh.k[i]), std::move(labs[static_cast<size_t>(i)]), n, set_hold(mh_at[static_cast<size_t>(i)]));
    if (mi)
      land(c, impact_key, std::move(cs), kImpPlanes * n, set_imp);
  }
  if (!mx.empty()) {
    std::vector<Leaf> xs;
    F.progress.at(base::ProgressLevel::Read, ++i_read, n_reads);
    if (!load_x(F, j, k, mx, xs))
      return fail();
    for (size_t i = 0; i < mx.size(); ++i)
      land(c, leaf_key(mx[i]), std::move(xs[i]), n, set_leaf(mx[i]));
  }
  if (!mr.empty()) {
    const Measure elapsed_rank{c.ms.eval.rank, &c.ms.load};
    factor::stat::cpu::Workspace w;
    w.ensure(sh.A, ex.threads());
    for (const int i : mr) {
      U16 r(sh.n());
      factor::stat::cpu::prep_label(ex, factor::stat::label_of(*y.labels[i]), sh, r.data(), w);
      land(c, key('r', y.hd.k[i]), std::move(r), n, set_rank(i));
    }
  }
  F.progress.at(base::ProgressLevel::Read, 0, 0);
  return Rc::Ok;
}

// ============================================================================
// 作业层
// ============================================================================

namespace {

// 块级按整日折算: 宿主装载 + 工作区 ⇄ 显存。趟级常驻只扣一次。
Plan plan_chunks(const Job &j, double host, double vram) {
  const Domain &dm = j.dm;
  const Need &n = j.n;
  const int seg = j.seg();
  const int days = static_cast<int>(dm.days.size()), A = static_cast<int>(dm.rs.axis.size()), warm = static_cast<int>(dm.warm);
  const Bands &bd = n.bands;
  assert(days > warm && A > 0 && bd.front >= 0 && bd.back >= 0);
  Plan P;
  P.fixed = n.fixed.at(dom_shape(dm, seg));
  P.host = host - P.fixed;
  P.vram = vram;
  const auto append = [&](Chunk k) {
    const Span day{seg, k.width(A), factor::geo_of(seg)};
    const double load = day.n() * cell_bytes(n), work = n.work.at(day);
    if (k.days() * (load + work) > P.host || k.days() * n.dev.at(day) > vram)
      return false;
    P.load = std::max(P.load, load);
    P.work = std::max(P.work, work);
    P.D = std::max(P.D, static_cast<int>(k.s1 - k.s0));
    P.cache += k.days() * load;
    P.peak_work = std::max(P.peak_work, k.days() * work);
    P.peak_bytes = std::max(P.peak_bytes, k.days() * (load + work));
    P.cells += k.days() * day.n();
    P.chunks.push_back(std::move(k));
    return true;
  };
  if (j.members) {
    assert(!bd.whole && j.members->size() == dm.days.size());
    // 固定统计日界让不同森林共用装载面。超预算只对当前段二分, 不挪动后面的界。
    constexpr size_t kTile = 128;
    const size_t end = dm.days.size();
    for (size_t s = dm.warm; s < end;) {
      const size_t edge = std::min(end, dm.warm + ((s - dm.warm) / kTile + 1) * kTile);
      const size_t lo = s == dm.warm ? 0 : s - std::min(s, static_cast<size_t>(bd.front));
      for (size_t stop = edge;; stop = s + (stop - s) / 2) {
        Chunk k{lo, s, stop, std::min(end, stop + bd.back)};
        std::vector<uint8_t> seen(static_cast<size_t>(A));
        for (size_t d = lo; d < k.d1; ++d)
          for (const uint32_t a : (*j.members)[d])
            seen[a] = 1;
        for (uint32_t a = 0; a < seen.size(); ++a)
          if (seen[a])
            k.axis.push_back(a);
        if (k.axis.size() < 2) {
          assert(A >= 2);
          const uint32_t last = k.axis.empty() ? 0 : k.axis.front();
          k.axis = {0, std::max(1u, last)};
        }
        if (append(std::move(k))) {
          s = stop;
          break;
        }
        if (stop == s + 1)
          return {};
      }
    }
    return P;
  }
  const Span day{seg, A, factor::geo_of(seg)};
  const double day_host = day.n() * cell_bytes(n) + n.work.at(day), day_dev = n.dev.at(day);
  const int least = bd.min_days(days, warm);
  if (P.host < least * day_host || vram < least * day_dev)
    return {};
  int capacity = static_cast<int>(std::min<double>(days, P.host / day_host));
  if (day_dev > 0.0)
    capacity = static_cast<int>(std::min<double>(capacity, P.vram / day_dev));
  // 首块装整段预热, 后续块只回看前带; 能到域末的块无需预留后带。
  for (int s0 = warm; s0 < days;) {
    const int d0 = s0 == warm ? 0 : std::max(0, s0 - bd.front);
    const int d1 = std::min(days, d0 + capacity);
    const int s1 = d1 == days ? days : d1 - bd.back;
    assert(s0 < s1);
    const Chunk k{static_cast<size_t>(d0), static_cast<size_t>(s0), static_cast<size_t>(s1), static_cast<size_t>(d1)};
    [[maybe_unused]] const bool ok = append(k);
    assert(ok);
    s0 = s1;
  }
  return P;
}

// 整期一块装不下: 评估年数逐年减到装得下 (近期子期 = 整期的后缀), 记作用域年数上限 (UI 随之封顶) 并以 Empty 收场;
// 截取的一段: clip_fit → 起点逐年后移到装得下照常往下算, 否则以 Empty 收场
bool fit_years(Lease &F, Job &j) {
  const FactorScope &sc = *j.sc;
  const Need &n = j.n;
  const double host = F.S.budget();
  const double vram = n.dev.empty() ? 0.0 : F.S.vram();
  const auto fits = [&] {
    const Span sh = dom_shape(j.dm, j.seg());
    return sh.n() * cell_bytes(n) + n.work.at(sh) + n.fixed.at(sh) <= host && n.dev.at(sh) <= vram;
  };
  if (fits())
    return true;
  if (sc.clipped()) { // 截取的一段不降年数 (截下的日段落在近几年之外即成空), 也不封顶本作用域
    const size_t days = j.dm.stat_days();
    if (!sc.clip_fit) {
      j.why = "截取的一段 (" + std::to_string(days) + " 天) 整段装不下内存 / 显存预算; 截得更短";
      return false;
    }
    FactorScope s = sc;
    for (s.clip0 = j.dm.first() + 10000;; s.clip0 += 10000) {
      if (std::string why; !domain_of(*sc.ft, s, j.n.x, j.dm, why)) {
        j.why = "截取的一段 (" + std::to_string(days) + " 天) 缩到 1 年内仍装不下内存 / 显存预算";
        return false;
      }
      if (fits()) {
        std::fprintf(stderr, "[factors] 截取的一段 (%zu 天) 整段装不下内存 / 显存预算, 起点后移到 %s (%zu 天)\n", days, base::dash(j.dm.first()).c_str(), j.dm.stat_days());
        return true;
      }
    }
  }
  assert(sc.years > 0 && "全期整期一块装不下内存 / 显存预算");
  const size_t days = j.dm.stat_days();
  FactorScope s = sc;
  for (s.years = sc.years - 1; s.years >= 1; --s.years) {
    std::string why;
    [[maybe_unused]] const bool ok = domain_of(*sc.ft, s, j.n.x, j.dm, why);
    assert(ok && "近期子期是整期的后缀, 评估域必成");
    if (fits())
      break;
  }
  assert(s.years >= 1 && "1 年的整期装载都放不下内存 / 显存 (因子层太细)");
  cap_years(sc.pool, sc.lv, s.years);
  j.why = "评估期近 " + std::to_string(sc.years) + " 年 (" + std::to_string(days) + " 天) 整段装不下内存 / 显存预算, 本作用域最多 " + std::to_string(s.years) + " 年";
  std::fprintf(stderr, "[factors] %s, 评估年数封顶 %d 年\n", j.why.c_str(), s.years);
  return false;
}

} // namespace

Rc bind_job(Lease &F, const FactorScope &sc, Need n, Job &j) {
  assert(sc.ft && sc.lv == sc.ft->lv && "作用域层与字段表层不符");
  j = Job{.sc = &sc, .n = std::move(n)};
  if (!domain_of(*sc.ft, sc, j.n.x, j.dm, j.why))
    return Rc::Empty;
  if (j.imp() && !cost::cur()) {
    j.why = "成本模型未训练 (Alpha → Cost)";
    return Rc::Empty;
  }
  F.S.lr.open(sc.libs, nullptr);
  return Rc::Ok;
}

Rc open_job(Lease &F, const FactorScope &sc, Need n, Job &j) {
  const Rc rc = bind_job(F, sc, std::move(n), j);
  return rc == Rc::Ok ? plan_job(F, j) : rc;
}

Rc plan_job(Lease &F, Job &j) {
  if (!j.n.compact || j.n.bands.whole)
    j.members.reset();
  else if (const Rc rc = F.S.prepare_members(F, j); rc != Rc::Ok)
    return rc;
  if (j.n.bands.whole && !fit_years(F, j))
    return Rc::Empty;
  j.P = plan_chunks(j, F.S.budget(), j.n.dev.empty() ? 0.0 : F.S.vram());
  if (j.P.chunks.empty()) {
    j.why = "预算装不下最小的块 (1 统计日 + 前后带)";
    return Rc::Empty;
  }
  return Rc::Ok;
}

} // namespace alpha::factors
