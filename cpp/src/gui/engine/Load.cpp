// Load — 见头文件. include 因子 Stat CPU 头 (标签秩 prep_label / 池基准 pool_mean), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "gui/engine/Load.hpp"

#include "factor/GpuRun.hpp"     // available / mem_info
#include "factor/Stat/Book.hpp"  // pool_mean
#include "factor/Stat/Cpu.hpp"   // prep_label / Workspace
#include "features/MetaFlag.hpp" // fmeta::valid / keep / finite
#include "features/Storage/FeatureRead.hpp"
#include "features/TimeIndex.hpp"
#include "misc/cross_platform.hpp" // memory_usage
#include "misc/date.hpp"           // months_between
#include "misc/profiler.hpp"
#include "shared/ReadRequest.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdio>
#include <functional>
#include <memory>
#include <type_traits>
#include <utility>

static_assert(factor::kSegMax == static_cast<int>(TRADE_MINUTES_PER_DAY), "factor::kSegMax 必须等于 L_1min 每日分钟数");
static_assert([] {
  for (size_t i = 0; i < GUI::Engine::kFactorLevelCount; ++i) {
    const GUI::Engine::FactorLevel &l = GUI::Engine::kFactorLevels[i];
    const factor::Geo g = l.geo();
    if (l.id != i)
      return false;
    for (int t = 0; t < g.S; ++t)
      if (static_cast<size_t>(g.minute(t)) != L_sec_to_L_1min(level_end_sec(l.lvl, static_cast<size_t>(t)) - 1))
        return false;
  }
  return true;
}(),
              "kFactorLevels 与 factor::kGeos / 特征库层 (行末分钟) 不符");

namespace GUI::Engine {

// ============================================================================
// 评估域 Domain 与分块计划 Plan
// ============================================================================

void open_libs(const FactorScope &sc, LibReaders &lr) {
  PerLib<FeatureLib> ready;
  for (const LibId l : lib_ids())
    if (sc.libs[l].ready())
      ready[l] = sc.libs[l];
  lr.open(ready, nullptr);
}

std::string Domain::key() const {
  std::string k = std::to_string(pool);
  for (const LibId l : lib_ids())
    if (used & lib_bit(l))
      k += "|" + rs.libs[l].dir + "#" + std::to_string(rs.libs[l].axis.hash);
  return k + "|" + std::to_string(dates.front()) + "-" + std::to_string(dates.back()) + "#" + std::to_string(dates.size());
}

LibMask used_libs(const FeatureTable &ft, PoolId pool, std::span<const LeafId> leaves, const CostSpec &cost) {
  const LibId lab = label_lib(pool);
  assert(ft.y.ts.ref(pool).lib == lab && ft.y.cs.ref(pool).lib == lab && "门控 / 标签 / K 线在标签库");
  LibMask m = lib_bit(lab);
  if (ft.y.priced(cost.amt))
    m |= lib_bit(ft.y.cost[lob_of(cost.amt)][kBuy].ref(pool).lib);
  for (const LeafId id : leaves) {
    const FeatCol &c = ft.x.leaves[id];
    assert(c.allowed || c.target);
    m |= lib_bit(c.ref(pool).lib);
  }
  return m;
}

bool span_of(const FeatureTable &ft, const FactorScope &sc, std::span<const LeafId> leaves, Domain &dm, std::string &why) {
  assert(sc.lv == ft.lv && "作用域层与字段表层不符");
  const PoolId pool = pool_id(sc.pool);
  const LibId lab = label_lib(pool);
  const PerLib<FeatureLib> &libs = sc.libs;
  dm = Domain{};
  dm.pool = pool;
  dm.used = used_libs(ft, pool, leaves, sc.cost);
  for (const LibId l : lib_ids())
    if (dm.used & lib_bit(l)) {
      assert(!libs[l].dir.empty() && "请求没带该库清单 (factor_libs)");
      if (!libs[l].ready()) {
        why = lib_name(l) + " 特征库未建 (先算特征)";
        return false;
      }
      dm.rs.libs[l] = libs[l];
    }
  const FeatureLib &L0 = libs[lab];
  LibMask m_prev = 0;
  for (size_t i = 0; i < L0.dates.size(); ++i) {
    const misc::Ymd d = L0.dates[i];
    LibMask m = 0;
    for (const LibId l : lib_ids())
      if ((dm.used & lib_bit(l)) && reader::landed(libs[l], d))
        m |= lib_bit(l);
    if (m == dm.used) {
      dm.dates.push_back(d);
      dm.days.push_back(Day{d, i > 0 ? L0.dates[i - 1] : 0, m, i > 0 ? m_prev : 0});
    }
    m_prev = m;
  }
  if (dm.dates.empty()) {
    why = "所用特征库无共同落盘日";
    for (const LibId l : lib_ids())
      if (dm.used & lib_bit(l))
        why += " " + lib_name(l);
    return false;
  }
  const size_t n = dm.dates.size();
  size_t s = n, w = 0;
  if (sc.years > 0) {
    const misc::Ymd edge = dm.dates.back() - static_cast<misc::Ymd>(sc.years) * 10000;
    s = static_cast<size_t>(dm.dates.end() - std::upper_bound(dm.dates.begin(), dm.dates.end(), edge));
    w = std::max(static_cast<size_t>(std::ceil(static_cast<double>(s) * kWarmFrac)), warm_days(ft.seg));
    if (s + w > n) {
      w = std::min(w, n / 2);
      s = n - w;
    }
  }
  assert(s >= 1 && s + w <= n);
  if (sc.clipped()) {
    size_t a = n - s, b = n;
    while (a < b && dm.dates[a] < sc.clip0)
      ++a;
    while (b > a && dm.dates[b - 1] > sc.clip1)
      --b;
    if (a >= b) {
      why = "截取的日段里没有评估期的交易日";
      return false;
    }
    dm.dates.resize(b), dm.days.resize(b);
    s = b - a;
    w = std::min(a, sc.years > 0 ? std::max(static_cast<size_t>(std::ceil(static_cast<double>(s) * kWarmFrac)), warm_days(ft.seg)) : size_t{0});
    const auto cut = static_cast<std::ptrdiff_t>(a - w);
    dm.dates.erase(dm.dates.begin(), dm.dates.begin() + cut);
    dm.days.erase(dm.days.begin(), dm.days.begin() + cut);
    dm.warm = w;
    return true;
  }
  const auto cut = static_cast<std::ptrdiff_t>(n - s - w);
  dm.dates.erase(dm.dates.begin(), dm.dates.begin() + cut);
  dm.days.erase(dm.days.begin(), dm.days.begin() + cut);
  dm.warm = w;
  return true;
}

bool domain_of(const FeatureTable &ft, const FactorScope &sc, std::span<const LeafId> leaves, Domain &dm, std::string &why) {
  TraceN("Domain");
  if (!span_of(ft, sc, leaves, dm, why))
    return false;
  dm.rs.main = label_lib(dm.pool);
  dm.rs.days = dm.used;
  dm.rs.months = misc::months_between(dm.dates.front(), dm.dates.back());
  reader::map_axis(dm.rs, {});
  return true;
}

StatScope stat_scope(const FactorScope &sc, const Domain &dm, const char *backend) {
  StatScope o;
  o.pool = sc.pool;
  o.start_date = dm.first();
  o.end_date = dm.dates.back();
  o.years = sc.years;
  o.days = static_cast<int>(dm.stat_days()), o.T = o.days * sc.ft->seg, o.A = static_cast<int>(dm.rs.axis.size());
  o.cost_top = sc.cost.top;
  o.backend = backend;
  o.time = now_string();
  return o;
}

double host_budget() {
  const MemoryUsage mu = memory_usage();
  return kHostFrac * static_cast<double>(mu.total_bytes) - static_cast<double>(mu.used_bytes);
}

double vram_budget() {
  size_t vfree = 0, vtotal = 0;
  factor::gpu::mem_info(&vfree, &vtotal);
  return kVramFrac * static_cast<double>(vfree);
}

int Plan::max_days() const {
  int m = 0;
  for (const Chunk &k : chunks)
    m = std::max(m, k.days());
  return m;
}

Plan plan_chunks(const Domain &dm, int seg, const Budget &b, Bands bd, double host, double vram) {
  const int days = static_cast<int>(dm.days.size()), A = static_cast<int>(dm.rs.axis.size()), warm = static_cast<int>(dm.warm);
  assert(days > warm && A > 0 && bd.front >= 0 && bd.back >= 0);
  const double per_day = static_cast<double>(seg) * A;
  Plan P;
  P.per_day = per_day;
  P.host = host - b.fixed;
  P.vram = b.dev > 0.0 ? vram : 0.0;
  if (bd.whole) {
    P.chunks = {Chunk{0, static_cast<size_t>(warm), static_cast<size_t>(days), static_cast<size_t>(days)}};
    P.D = days - warm;
    P.cache = days * per_day * b.load;
    return P;
  }
  const int band = std::max(bd.front, warm) + bd.back, stat = days - warm, least = std::min(days, 1 + band);
  const double day_host = b.host(per_day) - b.fixed, day_dev = b.vram(per_day);
  assert(P.host >= least * day_host && "内存预算装不下最小的块 (1 统计日 + 前后带)");
  assert((b.dev <= 0.0 || P.vram >= least * day_dev) && "显存预算装不下最小的块 (1 统计日 + 前后带)");
  int D = std::clamp(static_cast<int>(P.host / day_host) - band, 1, stat);
  if (b.dev > 0.0)
    D = std::min(D, std::clamp(static_cast<int>(P.vram / day_dev) - band, 1, stat));
  P.D = D;
  for (int s0 = warm; s0 < days; s0 += D) {
    const int s1 = std::min(days, s0 + D);
    const Chunk k{static_cast<size_t>(s0 == warm ? 0 : std::max(0, s0 - bd.front)), static_cast<size_t>(s0), static_cast<size_t>(s1),
                  static_cast<size_t>(std::min(days, s1 + bd.back))};
    P.chunks.push_back(k);
    P.cache += k.days() * per_day * b.load;
  }
  return P;
}

// ============================================================================
// 两侧规格与逐天并行装载: load_x ↔ load_y
// ============================================================================

std::string YSpec::key() const {
  std::string k = "h";
  for (int i = 0; i < hd.n; ++i)
    k += "," + std::to_string(hd.k[i]);
  return k + "|a" + std::to_string(lob);
}

namespace {

using U16 = std::vector<uint16_t>;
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

struct View {
  const feature_storage_t *v = nullptr, *g = nullptr;
  const uint32_t *ids = nullptr;
  L2::ValidType vt = L2::ValidType::ALL;
};
uint32_t src_of(const View &w, size_t a) { return !w.v ? kAbsent : w.ids ? w.ids[a]
                                                                         : static_cast<uint32_t>(a); }
bool cell(const View &w, size_t a, feature_storage_t &x) {
  const uint32_t i = src_of(w, a);
  if (i == kAbsent)
    return false;
  x = w.v[i];
  return true;
}
bool cell(const View &w, size_t a, feature_storage_t &x, float &g) {
  const uint32_t i = src_of(w, a);
  if (i == kAbsent)
    return false;
  x = w.v[i];
  g = w.g ? static_cast<float>(w.g[i]) : 1.f;
  return true;
}
// 一格建仓可成交码: 落盘码 → 因子评估口径 (涨跌停都不交易, Contract.hpp eo_no_limit)
uint8_t eo_cell(const View &w, size_t a, bool in) {
  feature_storage_t x = {};
  const bool got = in && cell(w, a, x);
  return factor::stat::eo_no_limit(fmeta::entry_code(got, x));
}
// 一格标签: 做多 (w[0]) 与名义 (w[1], 只偏移型; nom = false 则不读), 解码同原料带 (fmeta::lab_bits)
void lab_cell(const View (&w)[2], bool nom, size_t a, bool in, LabelPlanes &p, size_t i) {
  feature_storage_t x[2] = {};
  const bool got = cell(w[0], a, x[0]) && (!nom || cell(w[1], a, x[1]));
  const fmeta::LabBits b = fmeta::lab_bits(in && got, x[0], x[1], nom);
  p.lv[i] = b.lv;
  if (nom)
    p.nv[i] = b.nv;
  p.m[i] = b.m;
}

struct ColList {
  PoolId pool;
  std::vector<ColRef> refs;
  size_t add(const Col &c) {
    refs.push_back(c.ref(pool));
    return refs.size() - 1;
  }
};

Span shape_of(const Job &j, const Chunk &k) {
  assert(k.d0 < k.d1 && k.d1 <= j.dm.days.size());
  Span s;
  s.A = j.A();
  s.g = factor::geo_of(j.seg());
  s.T = k.days() * j.seg();
  assert(s.A >= 2 && s.A <= factor::stat::kMaxA && "资产轴超 Stat 容量 (kMaxA)");
  assert(static_cast<long long>(s.T) * s.A < (1LL << 31));
  return s;
}

template <class OnDay>
bool read_days(Lease &F, const Job &j, const Chunk &k, std::vector<ColRef> cols, OnDay &&on_day) {
  const FeatureTable &ft = j.ft();
  const Domain &dm = j.dm;
  const LibReaders &lr = F.S.lr;
  misc::exec::ForkJoin &ex = F.S.ex;
  const size_t n_cols = cols.size();
  assert(n_cols > 0);
  F.prog.begin(Phase::Loading, k.d1 - k.d0);
  const ReadPlan plan = reader::read_plan(*ft.feature, factor_level(ft.lv).lvl, reader::Rows::AsOf, /*carry=*/true, std::move(cols));
  std::vector<std::pair<uint32_t, uint32_t>> at(n_cols);
  for (size_t si = 0; si < plan.srcs.size(); ++si)
    for (size_t c = 0; c < plan.srcs[si].slot.size(); ++c)
      at[plan.srcs[si].slot[c]] = {static_cast<uint32_t>(si), static_cast<uint32_t>(c)};
  const Readers rd = dm.rs.readers(lr.ptr);
  std::vector<IoSlot> slots(static_cast<size_t>(ex.threads()));
  for (IoSlot &s : slots)
    s.prepare(plan, dm.rs.sizes(), n_cols);

  ex.tasks(static_cast<int>(k.d1 - k.d0), [&](int di, int ti) {
    if (F.cancel.load(std::memory_order_relaxed))
      return;
    const size_t d = static_cast<size_t>(di), tid = static_cast<size_t>(ti);
    const Day &day = dm.days[k.d0 + d];
    IoSlot &slot = slots[tid];
    for (size_t si = 0; si < plan.srcs.size(); ++si)
      load_source(rd, plan.srcs[si], day, plan.srcs[si].cs.io, slot.src[si]);
    if (lr.stale())
      return;
    const auto view = [&](size_t c, size_t t) {
      const auto [si, ci] = at[c];
      const Source &s = plan.srcs[si];
      View w;
      w.ids = rd.ids[s.lib];
      w.vt = s.cs.vts[ci];
      size_t r = 0;
      if (const FeatureRead::DayColumns *dc = source_row(s, slot.src[si], t, r)) {
        w.v = col_row(dc, ci, r);
        w.g = s.cs.gated() ? col_row(dc, s.cs.n(), r) : nullptr;
      }
      return w;
    };
    on_day(view, day, d, tid);
    F.prog.publish(1);
  });
  return !F.cancel.load(std::memory_order_relaxed) && !lr.stale();
}

template <class ViewFn>
void gate_day(const ViewFn &view, size_t ts_i, size_t cs_i, size_t VR, size_t A, std::vector<uint8_t> &has, uint8_t *gate) {
  feature_storage_t x;
  std::fill(has.begin(), has.end(), static_cast<uint8_t>(0));
  for (size_t t = 0; t < VR; ++t) {
    const View wt = view(ts_i, t);
    for (size_t a = 0; a < A; ++a)
      has[a] |= cell(wt, a, x) && fmeta::data_valid(static_cast<float>(x));
  }
  for (size_t t = 0; t < VR; ++t) {
    const View wc = view(cs_i, t);
    for (size_t a = 0; a < A; ++a)
      gate[t * A + a] = cell(wc, a, x) && fmeta::data_valid(static_cast<float>(x)) && has[a];
  }
}

// 每格装载字节: X 叶 nx 片 + Y 规格 y (门控 / 标签 / 可算盘口段的冲击平面 / 标签秩)
double cell_bytes(const FeatureTable &ft, size_t nx, const YSpec &y) {
  const int books = std::popcount(static_cast<unsigned>(y.lob & ft.y.planes()));
  return kCellBytes<Leaf> * static_cast<double>(nx) + kCellBytes<YCore> + kCellBytes<LabelPlanes> * y.hd.n + kCellBytes<U16> * (kSides * books + (y.ry ? y.hd.n : 0));
}

bool load_x(Lease &F, const Job &j, const Chunk &k, std::span<const LeafId> ids, std::vector<Leaf> &out) {
  TraceN("FactorsLoadX");
  const FeatureTable &ft = j.ft();
  const Span sh = shape_of(j, k);
  const size_t A = static_cast<size_t>(sh.A), n = sh.n(), VR = static_cast<size_t>(ft.seg), nf = ids.size();
  ColList cols{j.dm.pool, {}};
  out.assign(nf, Leaf{});
  for (size_t i = 0; i < nf; ++i) {
    const FeatCol &c = ft.x.leaves[ids[i]];
    assert(c.allowed || c.target);
    cols.add(c);
    out[i].resize(n);
  }
  return read_days(F, j, k, std::move(cols.refs), [&](const auto &view, const Day &, size_t d, size_t) {
    feature_storage_t x;
    float g;
    for (size_t t = 0; t < VR; ++t) {
      const size_t row = (d * VR + t) * A;
      for (size_t i = 0; i < nf; ++i) {
        const View w = view(i, t);
        float *v = out[i].v.data() + row;
        uint8_t *m = out[i].m.data() + row;
        for (size_t a = 0; a < A; ++a) {
          const bool ok = cell(w, a, x, g) && fmeta::keep(g, w.vt, x);
          v[a] = ok ? static_cast<float>(x) : 0.f;
          m[a] = ok;
        }
      }
    }
  });
}

// lob = 要装平面的盘口段 (每段一份 [kSides][n], 两侧首尾相接)
bool load_y(Lease &F, const Job &j, const Chunk &k, const YCore *have, YCore &core, const Holds &hd, LobMask lob, std::vector<LabelPlanes> &labels,
            std::vector<std::vector<uint16_t>> &costs) {
  TraceN("FactorsLoadY");
  constexpr size_t kNone = SIZE_MAX;
  const FeatureTable &ft = j.ft();
  const Span sh = shape_of(j, k);
  const size_t A = static_cast<size_t>(sh.A), n = sh.n(), VR = static_cast<size_t>(ft.seg);
  std::vector<LobAmt> ad; // 要装的盘口段 (升序)
  for (int q = 0; q < kLobAmts; ++q)
    if (lob_has(lob, static_cast<LobAmt>(q)))
      ad.push_back(static_cast<LobAmt>(q));
  const size_t H = static_cast<size_t>(hd.n), C = ad.size();
  assert((!have || H + C > 0) && "无可装");
  ColList cols{j.dm.pool, {}};
  size_t ts_i = kNone, cs_i = kNone, eo_i = kNone;
  if (!have) {
    ts_i = cols.add(ft.y.ts), cs_i = cols.add(ft.y.cs), eo_i = cols.add(ft.y.entry);
    assert(cols.refs[ts_i].lib == j.dm.rs.main && "门控 / 标签在标签库");
  }
  std::vector<size_t> lab_at(H), cost_at(C);
  for (size_t i = 0; i < H; ++i) { // 做多 / 名义列相邻 (lab_at[i] + 腿; 锚点型只一列)
    assert(ft.y.has(hd.k[i]) && "持有期不在本层标签里");
    const LabCols &lc = ft.y.lab[hd.k[i]];
    lab_at[i] = cols.add(lc.lv);
    if (hold_offset(hd.k[i]))
      cols.add(lc.nv);
  }
  for (size_t c = 0; c < C; ++c) { // 两侧冲击列相邻 (cost_at[c] + side)
    const LobAmt q = ad[c];
    assert(ft.y.cost[q][kBuy].has() && j.dm.uses(ft.y.cost[q][kBuy]) && "只装有平面的盘口段, 要评估域含 Lob 库 (y_spec)");
    cost_at[c] = cols.add(ft.y.cost[q][kBuy]);
    cols.add(ft.y.cost[q][kSell]);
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
  costs.assign(C, std::vector<uint16_t>(kSides * n, 0)); // [side][n]
  constexpr uint16_t kInf = 0x7C00;
  std::vector<std::vector<uint8_t>> has_data(static_cast<size_t>(F.S.ex.threads()), std::vector<uint8_t>(A));

  return read_days(F, j, k, std::move(cols.refs), [&](const auto &view, const Day &, size_t d, size_t tid) {
    if (!have)
      gate_day(view, ts_i, cs_i, VR, A, has_data[tid], core.gate.data() + d * VR * A);
    for (size_t t = 0; t < VR; ++t) {
      const size_t row = (d * VR + t) * A;
      if (!have) {
        const View w = view(eo_i, t);
        for (size_t a = 0; a < A; ++a)
          core.eo[row + a] = eo_cell(w, a, core.gate[row + a]);
      }
      for (size_t i = 0; i < H; ++i) {
        const bool nom = hold_offset(hd.k[i]);
        const View w[2] = {view(lab_at[i], t), nom ? view(lab_at[i] + 1, t) : View{}};
        for (size_t a = 0; a < A; ++a)
          lab_cell(w, nom, a, g.gate[row + a], labels[i], row + a);
      }
      for (size_t c = 0; c < C; ++c)
        for (size_t s = 0; s < static_cast<size_t>(kSides); ++s) {
          const View w = view(cost_at[c] + s, t);
          uint16_t *p = costs[c].data() + s * n;
          for (size_t a = 0; a < A; ++a) {
            feature_storage_t x = {};
            const bool fin = cell(w, a, x) && fmeta::finite(x);
            p[row + a] = !g.gate[row + a] ? 0 : fin ? std::bit_cast<uint16_t>(x)
                                                    : kInf;
          }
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

std::vector<const factor::check::Plane *> leaves_of(const Block &c, std::span<const LeafId> ids) {
  std::vector<const factor::check::Plane *> in;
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

Store::Store() : ex(misc::exec::hw()) {}

Store &Store::get() {
  static misc::Epochal<Store> s;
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
  std::shared_ptr<const T> p = std::make_shared<const T>(std::move(v));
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
  const std::shared_ptr<const T> p = put(key, std::move(v), kCellBytes<T> * n);
  set(*p);
  c.pins.push_back(p);
}

double Store::budget() const {
  own();
  return host_budget() + cache_.cost() + (exec_ ? exec_->host_bytes() : 0.0);
}

double Store::vram() const {
  own();
  if (!factor::gpu::available())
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

Rc Store::pin(Lease &F, const Job &j, size_t ki, Block &c) {
  TraceN("FactorsPin");
  own();
  assert(&F.S == this && ki < j.P.chunks.size());
  const Chunk &k = j.P.chunks[ki];
  assert(k.d0 <= k.s0 && k.s0 < k.s1 && k.s1 <= k.d1 && k.d1 <= j.dm.days.size());
  const FeatureTable &ft = j.ft();
  const std::string dom = std::string(factor_level(ft.lv).name) + "|" + j.dm.key();
  const std::string base = dom + "|" + std::to_string(k.d0) + "-" + std::to_string(k.d1) + "|";
  const Span sh = shape_of(j, k);
  const double n = static_cast<double>(sh.n());
  c = Block{};
  c.ck = k;
  c.k = ki;
  c.last = ki + 1 == j.P.chunks.size();
  c.s = sh;
  c.u0 = (static_cast<int>(k.d0) - static_cast<int>(j.dm.warm)) * ft.seg;
  c.s.t_lo = static_cast<int>(k.s0 - k.d0) * ft.seg, c.s.t_back = static_cast<int>(k.d1 - k.s1) * ft.seg;
  c.x_gen = std::hash<std::string>{}(base + "#" + std::to_string(epoch_));
  c.gen = std::hash<std::string>{}(base + j.y.key() + "#" + std::to_string(epoch_));
  c.x.v.assign(ft.x.leaves.size(), nullptr);
  YPlanes &y = c.y;
  y.hd = j.y.hd, y.lob = j.y.lob, y.cost.top = j.y.top;
  if (y.hd.n > 0)
    factor::stat::assert_holds(y.hd, sh.g.S);

  const auto key = [&](char role, long long id) { return base + role + std::to_string(id); };
  const YCore *core = nullptr;
  const auto set_core = [&](const YCore &p) { core = &p, y.gate = p.gate.data(), y.eo = p.eo.data(); };
  const auto set_hold = [&y](int i) { return [&y, i](const LabelPlanes &p) { y.labels[i] = &p; }; };
  const auto set_imp = [&y, n](int q) { return [&y, q, n](const U16 &p) { y.cost.imp[q][kBuy] = p.data(), y.cost.imp[q][kSell] = p.data() + static_cast<size_t>(n); }; };
  const auto set_rank = [&y](int i) { return [&y, i](const U16 &p) { y.ry[i] = p.data(); }; };
  const auto set_leaf = [&c](LeafId id) { return [&c, id](const Leaf &p) { c.x.v[id] = &p; }; };

  hit<YCore>(c, key('g', 0), set_core);
  Holds mh;
  LobMask ma = 0;
  std::vector<int> mh_at, mr;
  std::vector<LeafId> mx;
  for (int i = 0; i < y.hd.n; ++i) {
    if (!hit<LabelPlanes>(c, key('h', y.hd.k[i]), set_hold(i)))
      mh.k[mh.n++] = y.hd.k[i], mh_at.push_back(i);
    if (j.y.ry && !hit<U16>(c, key('r', y.hd.k[i]), set_rank(i)))
      mr.push_back(i);
  }
  for (int q = 0; q < kLobAmts; ++q)
    if (lob_has(y.lob & ft.y.planes(), static_cast<LobAmt>(q)) && !hit<U16>(c, key('a', q), set_imp(q)))
      ma |= lob_bit(static_cast<LobAmt>(q));
  for (const LeafId id : j.x)
    if (!hit<Leaf>(c, key('x', id), set_leaf(id)))
      mx.push_back(id);

  const double need = n * ((core ? 0.0 : kCellBytes<YCore>)+kCellBytes<LabelPlanes> * mh.n + kCellBytes<U16> * static_cast<double>(kSides * std::popcount(static_cast<unsigned>(ma)) + mr.size()) +
                           kCellBytes<Leaf> * static_cast<double>(mx.size()));
  room(need, j.reserve());
  if (need <= 0.0)
    return Rc::Ok;
  const std::chrono::steady_clock::time_point t0 = std::chrono::steady_clock::now();
  if (!core || mh.n > 0 || ma != 0) {
    YCore got;
    std::vector<LabelPlanes> labs;
    std::vector<U16> cs;
    if (!load_y(F, j, k, core, got, mh, ma, labs, cs))
      return fail();
    const uint8_t *eo = (core ? *core : got).eo.data();
    for (int i = 0; i < mh.n; ++i) // 池基准 / 满仓 (与因子无关; 交接链在块内走, 统计行由前后带盖住)
      factor::stat::pool_mean(ex, labs[static_cast<size_t>(i)], eo, hold_on(mh.k[i], sh.g), 0, sh.T);
    if (!core)
      land(c, key('g', 0), std::move(got), n, set_core);
    for (int i = 0; i < mh.n; ++i)
      land(c, key('h', mh.k[i]), std::move(labs[static_cast<size_t>(i)]), n, set_hold(mh_at[static_cast<size_t>(i)]));
    for (int q = 0, i = 0; q < kLobAmts; ++q)
      if (lob_has(ma, static_cast<LobAmt>(q)))
        land(c, key('a', q), std::move(cs[static_cast<size_t>(i++)]), kSides * n, set_imp(q));
  }
  if (!mx.empty()) {
    std::vector<Leaf> xs;
    if (!load_x(F, j, k, mx, xs))
      return fail();
    for (size_t i = 0; i < mx.size(); ++i)
      land(c, key('x', mx[i]), std::move(xs[i]), n, set_leaf(mx[i]));
  }
  if (!mr.empty()) {
    factor::cpu::stat::Workspace w;
    w.ensure(sh.A, ex.threads());
    for (const int i : mr) {
      U16 r(sh.n());
      factor::cpu::stat::prep_label(ex, factor::stat::label_of(*y.labels[i]), sh, r.data(), w);
      land(c, key('r', y.hd.k[i]), std::move(r), n, set_rank(i));
    }
  }
  c.load_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  return Rc::Ok;
}

// ============================================================================
// 作业层
// ============================================================================

namespace {

// Y 的规格: 持有期 + 可算的盘口段 (成本段 None = 不要; 口径取盘口段时 Spec = 口径那一段 / All = 全部盘口段, 与固定段对照用; 固定段恒可算) + 标签秩 + 冲击封顶
YSpec y_spec(const FeatureTable &ft, const Domain &dm, const Need &n, const CostSpec &cost) {
  YSpec s{n.hd, 0, n.ry, static_cast<float>(cost.top)};
  if (n.segs == Segs::None || !is_lob(cost.amt))
    return s;
  assert((!ft.y.priced(cost.amt) || dm.uses(ft.y.cost[lob_of(cost.amt)][kBuy])) && "盘口段口径的评估域须含 Lob 库 (used_libs)");
  s.lob = n.segs == Segs::All ? kAllLob : lob_bit(lob_of(cost.amt));
  return s;
}

// 整期一块装不下: 评估年数逐年减到装得下 (近期子期 = 整期的后缀), 记作用域年数上限 (UI 随之封顶) 并以 Empty 收场
template <class B>
bool fit_years(Lease &F, const FactorScope &sc, Job &j, B &&bud) {
  const double host = F.S.budget();
  const double vram = bud().dev > 0.0 ? F.S.vram() : 0.0;
  const auto fits = [&] {
    const Budget b = bud();
    const double n = static_cast<double>(dom_shape(j.dm, j.seg()).n());
    return b.host(n) <= host && (b.dev <= 0.0 || b.vram(n) <= vram);
  };
  if (fits())
    return true;
  if (sc.clipped()) { // 截取的一段不降年数 (截下的日段落在近几年之外即成空), 也不封顶本作用域
    j.why = "截取的一段 (" + std::to_string(j.dm.stat_days()) + " 天) 整段装不下内存 / 显存预算; 截得更短";
    return false;
  }
  assert(sc.years > 0 && "全期整期一块装不下内存 / 显存预算");
  const size_t days = j.dm.stat_days();
  FactorScope s = sc;
  for (s.years = sc.years - 1; s.years >= 1; --s.years) {
    std::string why;
    [[maybe_unused]] const bool ok = domain_of(*sc.ft, s, j.x, j.dm, why);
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

Rc open_job(Lease &F, const FactorScope &sc, Need n, Job &j) {
  assert(sc.ft && sc.lv == sc.ft->lv && "作用域层与字段表层不符");
  j = Job{};
  j.sc = &sc;
  j.x = std::move(n.x);
  if (!domain_of(*sc.ft, sc, j.x, j.dm, j.why))
    return Rc::Empty;
  open_libs(sc, F.S.lr);
  j.y = y_spec(*sc.ft, j.dm, n, sc.cost);
  j.bands = n.bands;
  const auto bud = [&] { return Budget{.load = cell_bytes(*sc.ft, j.x.size(), j.y), .work = n.work, .fixed = n.fixed.at(dom_shape(j.dm, j.seg())), .dev = n.dev}; };
  if (j.bands.whole && !fit_years(F, sc, j, bud))
    return Rc::Empty;
  j.b = bud();
  j.P = plan_chunks(j.dm, j.seg(), j.b, j.bands, F.S.budget(), j.b.dev > 0.0 ? F.S.vram() : 0.0);
  return Rc::Ok;
}

} // namespace GUI::Engine
