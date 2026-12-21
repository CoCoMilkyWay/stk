// Load — include 因子 Stat CPU 头 (标签秩 prep_label / 池基准 pool_mean), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/factors/Load.hpp"
#include "alpha/cost/Model.hpp"

#include "features/schema/MetaCol.hpp" // metacol::valid / keep / finite
#include "features/schema/TimeIndex.hpp"
#include "features/store/Request.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/os/Sys.hpp"        // memory_usage
#include "lib/base/time/Date.hpp"     // months_between
#include "lib/factor/eval/GpuRun.hpp" // available / mem_info
#include "lib/factor/stat/Book.hpp"   // pool_mean
#include "lib/factor/stat/Cpu.hpp"    // prep_label / Workspace

#include <algorithm>
#include <bit>
#include <cassert>
#include <chrono>
#include <cmath>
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

// ============================================================================
// 评估域 Domain 与分块计划 Plan
// ============================================================================

namespace {

// 预热: FactorScope::years > 0 时评估期之前另装 max(⌈统计日 · kWarmFrac⌉, warm_days) 日, 只给时序回看, 不计统计 (库首不够则预热至多占一半)
constexpr double kWarmFrac = 0.1;
// 单窗最长回看 kMaxD 个因子行折成的网格日数: 盖住 TS 口径根 TsRankRoll(ts_norm_d) 与任一单层窗, 统计期首行即满窗
size_t warm_days(const FeatureTable &ft) { return static_cast<size_t>((ft.look(factor::kMaxD) + ft.seg - 1) / ft.seg); }
// 宿主内存预算 (总内存 × kHostFrac − 当前已用) 与空闲显存预算 (空闲显存 × kVramFrac); Store::budget / vram 另加回本计算面可复用部分
constexpr double kHostFrac = 0.8;
constexpr double kVramFrac = 0.85;

void open_libs(const FactorScope &sc, features::store::LibReaders &lr) {
  features::PerLib<features::store::Lib> ready;
  for (const features::LibId l : features::lib_ids())
    if (sc.libs[l].ready())
      ready[l] = sc.libs[l];
  lr.open(ready, nullptr);
}

features::LibMask used_libs(const FeatureTable &ft, features::PoolId pool, std::span<const LeafId> leaves) {
  const features::LibId lab = label_lib(pool);
  assert(ft.y.ts.ref(pool).lib == lab && ft.y.cs.ref(pool).lib == lab && "门控 / 标签 / K 线在标签库");
  features::LibMask m = features::lib_bit(lab);
  for (const LeafId id : leaves) {
    const FeatureCol &c = ft.x.leaves[id];
    assert(c.allowed || c.target);
    m |= features::lib_bit(c.ref(pool).lib);
  }
  return m;
}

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

std::string Domain::key() const {
  std::string k = std::to_string(pool);
  for (const features::LibId l : features::lib_ids())
    if (used & features::lib_bit(l))
      k += "|" + rs.libs[l].dir + "#" + std::to_string(rs.libs[l].axis.hash);
  return k + "|" + std::to_string(dates.front()) + "-" + std::to_string(dates.back()) + "#" + std::to_string(dates.size());
}

features::LibMask libs_of(const FeatureTable &ft, features::PoolId pool, std::string_view canon) {
  std::vector<std::string> features;
  for (const factor::expr::Node &n : ft.reparse(canon).nodes)
    if (n.op < 0 && !n.target)
      features.push_back(n.feature);
  return used_libs(ft, pool, ft.x.ids(features));
}

bool span_of(const FeatureTable &ft, const FactorScope &sc, std::span<const LeafId> leaves, Domain &dm, std::string &why) {
  assert(sc.lv == ft.lv && "作用域层与字段表层不符");
  const features::PoolId pool = features::store::pool_id(sc.pool);
  const features::LibId lab = label_lib(pool);
  const features::PerLib<features::store::Lib> &libs = sc.libs;
  dm = Domain{};
  dm.pool = pool;
  dm.used = used_libs(ft, pool, leaves);
  for (const features::LibId l : features::lib_ids())
    if (dm.used & features::lib_bit(l)) {
      assert(!libs[l].dir.empty() && "请求没带该库清单 (factor_libs)");
      if (!libs[l].ready()) {
        why = features::store::lib_name(l) + " 特征库未建 (先算特征)";
        return false;
      }
      dm.rs.libs[l] = libs[l];
    }
  const features::store::Lib &L0 = libs[lab];
  features::LibMask m_prev = 0;
  for (size_t i = 0; i < L0.dates.size(); ++i) {
    const base::Ymd d = L0.dates[i];
    features::LibMask m = 0;
    for (const features::LibId l : features::lib_ids())
      if ((dm.used & features::lib_bit(l)) && features::store::landed(libs[l], d))
        m |= features::lib_bit(l);
    if (m == dm.used) {
      dm.dates.push_back(d);
      dm.days.push_back(features::store::Day{d, i > 0 ? L0.dates[i - 1] : 0, m, i > 0 ? m_prev : 0});
    }
    m_prev = m;
  }
  if (dm.dates.empty()) {
    why = "所用特征库无共同落盘日";
    for (const features::LibId l : features::lib_ids())
      if (dm.used & features::lib_bit(l))
        why += " " + features::store::lib_name(l);
    return false;
  }
  const size_t n = dm.dates.size();
  size_t s = n, w = 0;
  if (sc.years > 0) {
    const base::Ymd edge = dm.dates.back() - static_cast<base::Ymd>(sc.years) * 10000;
    s = n - base::upper(dm.dates, edge);
    w = std::max(static_cast<size_t>(std::ceil(static_cast<double>(s) * kWarmFrac)), warm_days(ft));
    if (s + w > n) {
      w = std::min(w, n / 2);
      s = n - w;
    }
  }
  assert(s >= 1 && s + w <= n);
  if (sc.clipped()) {
    const size_t a = std::max(n - s, base::lower(dm.dates, sc.clip0)), b = base::upper(dm.dates, sc.clip1);
    if (a >= b) {
      why = "截取的日段里没有评估期的交易日";
      return false;
    }
    dm.dates.resize(b), dm.days.resize(b);
    s = b - a;
    w = std::min(a, sc.years > 0 ? std::max(static_cast<size_t>(std::ceil(static_cast<double>(s) * kWarmFrac)), warm_days(ft)) : size_t{0});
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
  TRACE_N("Domain");
  if (!span_of(ft, sc, leaves, dm, why))
    return false;
  dm.rs.main = label_lib(dm.pool);
  dm.rs.days = dm.used;
  dm.rs.months = base::months_between(dm.dates.front(), dm.dates.back());
  features::store::map_axis(dm.rs, {});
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
  o.time = now_str();
  return o;
}

int Plan::max_days() const {
  int m = 0;
  for (const Chunk &k : chunks)
    m = std::max(m, k.days());
  return m;
}

// ============================================================================
// 两侧规格与逐天并行装载: load_x ↔ load_y
// ============================================================================

std::string YSpec::key() const {
  std::string k = "h";
  for (int i = 0; i < hd.n; ++i)
    k += "," + std::to_string(hd.k[i]);
  return imp ? k + "|i" + std::to_string(cost::cur_gen()) : k; // 冲击平面随成本模型: 重训即另一份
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

// 一格建仓可成交码: 落盘码 → 因子评估口径 (涨跌停都不交易, Contract.hpp eo_no_limit)
uint8_t eo_cell(const View &w, size_t a, bool in) {
  features::FeatureFloat x = {};
  const bool got = in && w.get(a, x);
  return factor::stat::eo_no_limit(features::metacol::entry_code(got, x));
}
// 一格标签: 做多 (w[0]) 与名义 (w[1], 只偏移型; nom = false 则不读), 解码同原料带 (metacol::lab_bits)
void lab_cell(const View (&w)[2], bool nom, size_t a, bool in, LabelPlanes &p, size_t i) {
  features::FeatureFloat x[2] = {};
  const bool got = w[0].get(a, x[0]) && (!nom || w[1].get(a, x[1]));
  const features::metacol::LabBits b = features::metacol::lab_bits(in && got, x[0], x[1], nom);
  p.lv[i] = b.lv;
  if (nom)
    p.nv[i] = b.nv;
  p.m[i] = b.m;
}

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

// 提频表的读计划: 因子层本层的盘中源改投影 = 已收的末一根 lv 行 (Lift::held: 网格行恰是其行末 → 该行, 否则其前一行; 日内首个 lv 行收前 = 前一交易日末行).
//   as-of 对网格恒落本层的前一行 (本层与网格同刻收行而后写), 改后与 lv 网格在 lv 行末同值 (Table.hpp【提频】); 更粗层 / 盘后源的 as-of 两网格本就同值
void lift_rows(features::store::ReadPlan &p, const FeatureTable &ft) {
  if (ft.lift.P == 1)
    return;
  const size_t level = factor_level(ft.lv).level;
  for (features::store::Source &s : p.srcs) {
    if (s.level != level || s.settle)
      continue;
    s.cur = s.carry = false;
    for (size_t t = 0; t < s.row.size(); ++t) {
      s.row[t] = static_cast<int32_t>(ft.lift.held(static_cast<int>(t)));
      s.cur |= s.row[t] >= 0;
      s.carry |= s.row[t] < 0;
    }
  }
}

// 提频叶的源 (Table.hpp【提频】): 网格层 K 线 (开高低收 / 量 / 额) [kLiftBars] + 价基两列 [kLiftBasis] + 兄弟列 (叶序), 暂存同块形
//   价基 = 日层列按前一交易日读: 当日复权比 = close_adj_day (昨) / pre_close (当日前收); 跨日后缀折价 = 前收 / 昨收
inline constexpr Bar kLiftBars[] = {Bar::Open, Bar::High, Bar::Low, Bar::Close, Bar::Volume, Bar::Amount};
inline constexpr const char *kLiftBasis[] = {"close_adj_day", "pre_close"};
enum LiftSrc : size_t { kSrcOpen,
                        kSrcHigh,
                        kSrcLow,
                        kSrcClose,
                        kSrcVolume,
                        kSrcAmount,
                        kSrcAdj,
                        kSrcPre,
                        kLiftSrcs };
static_assert(std::size(kLiftBars) == kSrcAdj && std::size(kLiftBasis) == kLiftSrcs - kSrcAdj);

// 窗内一段相接的网格行: 量额原值和 + 有成交行的首开 / 极值
struct Part {
  double vol = 0.0, amt = 0.0;
  float open = 0.f, high = 0.f, low = 0.f;
  bool traded = false;
};
// a 在前, b 紧随其后
Part join(const Part &a, const Part &b) {
  Part o{a.vol + b.vol, a.amt + b.amt, a.traded ? a.open : b.open, 0.f, 0.f, a.traded || b.traded};
  o.high = !a.traded ? b.high : !b.traded ? a.high
                                          : std::max(a.high, b.high);
  o.low = !a.traded ? b.low : !b.traded ? a.low
                                        : std::min(a.low, b.low);
  return o;
}
// 前一交易日的一段折到当日价基 (q = 当日前收 / 昨收): 价 × q, 量 ÷ q, 额不变
Part rebase(Part p, double q) {
  p.open = static_cast<float>(p.open * q), p.high = static_cast<float>(p.high * q), p.low = static_cast<float>(p.low * q);
  p.vol /= q;
  return p;
}

} // namespace

features::store::ReadPlan plan_of(const FeatureTable &ft, ColList cols) {
  features::store::ReadPlan p = features::store::read_plan(*ft.feature, factor_level(ft.grid).level, features::store::Rows::AsOf, /*carry=*/true, std::move(cols.refs), cols.prior);
  lift_rows(p, ft);
  return p;
}

LeafCols leaf_cols(const FeatureTable &ft, features::PoolId pool, std::span<const LeafId> ids) {
  LeafCols o{{pool, {}, {}}, ids.size(), 0};
  bool lift = false;
  for (const LeafId id : ids) {
    const FeatureCol &c = ft.x.leaves[id];
    assert(c.allowed || c.target);
    o.cols.add(c);
    lift = lift || c.lifted();
  }
  if (!lift)
    return o;
  for (const Bar b : kLiftBars)
    o.cols.add(ft.b[b]);
  for (const char *code : kLiftBasis)
    o.cols.add(Col{features::TierId::Bar, features::L_1day, static_cast<uint32_t>(features::level_col(features::TierId::Bar, features::L_1day, code))}, /*pri=*/true);
  for (const LeafId id : ids)
    if (const FeatureCol &c = ft.x.leaves[id]; c.sib.has())
      o.cols.add(c.sib);
  o.src = o.cols.refs.size() - o.n;
  return o;
}

// 网格行 m (日内) 恰是 lv 行末 → 读进来的原值不动; 其余按叶的提频 (FeatureCol): 兄弟列照抄 (换落盘变换) ⇄ 箱聚合 = 行 (k, j) 的窗 (grid(k − 1, j), m] 的合成 —
//   窗 = 前一 lv 行的后缀 ∪ 本 lv 行的前缀: 每只资产后缀逆扫一趟, 前缀顺扫时与之合 (每格 O(1)); lv 行不跨日: 当日首个 lv 行的后缀整段在前一交易日, 先折到当日价基
//   (除权日窗内不混两种价基; 昨收无值且后缀有成交 → 无效); 有成交 = 量 > 0 且末收有值; 值 = Merge 式 (无成交的首开 / 极值 / 均价 = 末收) [× 当日复权比] → 叶的落盘变换;
//   末收 (与复权比) 无值 → 无效. 首窗所及从前一交易日起 (平面行 0 之前的截断)
void lift_leaves(base::exec::ForkJoin &ex, const FeatureTable &ft, size_t A, size_t t0, size_t t1, std::span<const LeafId> ids, std::span<Leaf> out,
                 std::span<const Leaf> src) {
  const factor::Lift &L = ft.lift;
  const size_t seg = static_cast<size_t>(ft.seg);
  assert(L.P > 1 && seg == factor::kSegMax && t0 <= t1);
  const features::ts::TfId tv = ft.b[Bar::Volume].tf, ta = ft.b[Bar::Amount].tf;
  std::vector<int> lo(seg);                 // 日内分钟 m 的窗首 (日内; 负 = 前一交易日)
  std::vector<uint8_t> end(seg), head(seg); // m 恰是 lv 行末 / lv 行首
  for (size_t m = 0; m < seg; ++m) {
    const int r = L.row_of(static_cast<int>(m)), k = r / L.P, j = r % L.P;
    lo[m] = (k > 0 ? L.grid(k - 1, j) : L.grid(L.lv.S - 1, j) - factor::kSegMax) + 1;
    end[m] = j == L.P - 1;
    head[m] = static_cast<int>(m) == L.start(k);
  }
  struct Pick {
    size_t li, s; // 提频叶的 ids 下标 / 兄弟源的 src 下标
  };
  std::vector<Pick> picks;
  for (size_t i = 0, s = kLiftSrcs; i < ids.size(); ++i)
    if (const FeatureCol &c = ft.x.leaves[ids[i]]; c.lifted())
      picks.push_back({i, c.sib.has() ? s++ : 0});
  assert(src.size() >= kLiftSrcs);
  const size_t b = t0 >= seg ? (t0 / seg - 1) * seg : 0;
  std::vector<std::vector<Part>> suf(static_cast<size_t>(ex.threads()));
  ex.tasks(static_cast<int>(A), [&](int ai, int tid) {
    const size_t a = static_cast<size_t>(ai);
    std::vector<Part> &S = suf[static_cast<size_t>(tid)];
    S.resize(t1 - b);
    const auto cell = [&](size_t t) {
      const size_t i = t * A + a;
      const double v = src[kSrcVolume].m[i] ? features::ts::raw(tv, src[kSrcVolume].v[i]) : 0.0, m = src[kSrcAmount].m[i] ? features::ts::raw(ta, src[kSrcAmount].v[i]) : 0.0;
      return Part{v, m, src[kSrcOpen].v[i], src[kSrcHigh].v[i], src[kSrcLow].v[i], v > 0.0 && src[kSrcClose].m[i]};
    };
    for (size_t t = t1; t-- > b;)
      S[t - b] = end[t % seg] || t + 1 == t1 ? cell(t) : join(cell(t), S[t + 1 - b]);
    Part pre;
    for (size_t t = b; t < t1; ++t) {
      pre = head[t % seg] ? cell(t) : join(pre, cell(t));
      if (t < t0 || end[t % seg])
        continue;
      const size_t i = t * A + a, day = t - t % seg;
      const std::ptrdiff_t w0 = static_cast<std::ptrdiff_t>(day) + lo[t % seg]; // 窗首 (平面行)
      const bool mp = src[kSrcPre].m[i] && src[kSrcPre].v[i] > 0.f;
      Part w = pre;
      bool mw = true; // 窗内价基可统一
      if (w0 >= static_cast<std::ptrdiff_t>(b)) {
        Part s = S[static_cast<size_t>(w0) - b];
        if (w0 < static_cast<std::ptrdiff_t>(day)) {
          const size_t y = (day - 1) * A + a; // 前一交易日末行
          const bool mq = mp && src[kSrcClose].m[y] && src[kSrcClose].v[y] > 0.f;
          mw = mq || !s.traded;
          if (mq)
            s = rebase(s, static_cast<double>(src[kSrcPre].v[i]) / src[kSrcClose].v[y]);
        }
        w = join(s, pre);
      }
      const float c = src[kSrcClose].v[i];
      const bool mc = src[kSrcClose].m[i] && mw, mr = src[kSrcAdj].m[i] && mp;
      const float r = mr ? src[kSrcAdj].v[i] / src[kSrcPre].v[i] : 0.f;
      for (const Pick &p : picks) {
        const FeatureCol &fc = ft.x.leaves[ids[p.li]];
        if (fc.sib.has()) {
          const Leaf &sl = src[p.s];
          const bool ok = sl.m[i];
          out[p.li].v[i] = !ok ? 0.f : fc.tf == fc.sib_tf ? sl.v[i]
                                                          : features::ts::apply(fc.tf, features::ts::raw(fc.sib_tf, sl.v[i]));
          out[p.li].m[i] = ok;
          continue;
        }
        double x = c;
        switch (fc.merge) {
        case features::Merge::First:
          x = w.traded ? w.open : c;
          break;
        case features::Merge::High:
          x = w.traded ? w.high : c;
          break;
        case features::Merge::Low:
          x = w.traded ? w.low : c;
          break;
        case features::Merge::Volume:
          x = w.vol;
          break;
        case features::Merge::Amount:
          x = w.amt;
          break;
        case features::Merge::Vwap:
          x = w.vol > 0.0 ? w.amt / w.vol : c;
          break;
        case features::Merge::Last:
        case features::Merge::None:
          break;
        }
        const bool ok = mc && (!fc.adj || mr);
        out[p.li].v[i] = ok ? features::ts::apply(fc.tf, static_cast<float>(fc.adj ? x * r : x)) : 0.f;
        out[p.li].m[i] = ok;
      }
    }
  });
}

namespace {

template <class OnDay>
bool read_days(Lease &F, const Job &j, const Chunk &k, ColList cols, OnDay &&on_day) {
  const FeatureTable &ft = j.ft();
  const Domain &dm = j.dm;
  const features::store::LibReaders &lr = F.S.lr;
  base::exec::ForkJoin &ex = F.S.ex;
  const size_t n_cols = cols.refs.size();
  assert(n_cols > 0);
  F.progress.begin(base::Phase::Loading, k.d1 - k.d0);
  const features::store::ReadPlan plan = plan_of(ft, std::move(cols));
  const PlanAt pa(plan);
  const features::store::Readers rd = dm.rs.readers(lr.ptr);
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
  LeafCols lc = leaf_cols(ft, j.dm.pool, ids);
  out.assign(nf, Leaf{});
  for (Leaf &l : out)
    l.resize(n);
  std::vector<Leaf> src(lc.src);
  for (Leaf &l : src)
    l.resize(n);
  if (!read_days(F, j, k, std::move(lc.cols), [&](const auto &view, const features::store::Day &, size_t d, size_t) {
        leaf_day(view, 0, VR, A, std::span<Leaf>(out), d * VR * A);
        if (!src.empty())
          leaf_day([&](size_t c, size_t t) { return view(nf + c, t); }, 0, VR, A, std::span<Leaf>(src), d * VR * A);
      }))
    return false;
  if (!src.empty())
    lift_leaves(F.S.ex, ft, A, 0, static_cast<size_t>(sh.T), ids, out, src);
  return true;
}

// 相邻 N 列 [c0, c0 + N) 第 t 行的视图 ⇄ 其在格 a 的值 (任一列无源 → false)
template <size_t N, class ViewFn>
void views_at(const ViewFn &view, size_t c0, size_t t, View (&w)[N]) {
  for (size_t i = 0; i < N; ++i)
    w[i] = view(c0 + i, t);
}
template <size_t N>
bool cells_at(const View (&w)[N], size_t a, float (&o)[N]) {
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
      View w[cost::kDayN];
      views_at(view, day_at, 0, w);
      for (size_t a = 0; a < A; ++a)
        if (float dy[cost::kDayN]; cells_at(w, a, dy))
          P[a] = model->day(dy, mret[d]);
    }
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
      if (!imp)
        continue;
      const std::vector<std::optional<cost::Day>> &P = pri[tid];
      View w[cost::kRowN];
      views_at(view, row_at, t, w);
      const size_t sec = features::level_end_sec(factor_level(ft.grid).level, t) - 1; // 网格行 t 收行的交易秒 (行半的 as-of 时刻)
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

Rc Store::pin(Lease &F, const Job &j, size_t ki, Block &c) {
  TRACE_N("FactorsPin");
  own();
  assert(&F.S == this && ki < j.P.chunks.size());
  const Chunk &k = j.P.chunks[ki];
  assert(k.d0 <= k.s0 && k.s0 < k.s1 && k.s1 <= k.d1 && k.d1 <= j.dm.days.size());
  const FeatureTable &ft = j.ft();
  // 平面的身份: 叶按字段表 (LeafId 随表; 提频表另成一份), 门控 / 标签 / 冲击按网格层 (同网格的表共用)
  const std::string days = "|" + j.dm.key() + "|" + std::to_string(k.d0) + "-" + std::to_string(k.d1) + "|";
  const std::string base = ft.name() + days, ybase = std::string(factor_level(ft.grid).name) + days;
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
  c.gen = std::hash<std::string>{}(ybase + j.n.y.key() + "#" + std::to_string(epoch_));
  c.x.v.assign(ft.x.leaves.size(), nullptr);
  YPlanes &y = c.y;
  y.hd = j.hd(), y.imp.top = static_cast<float>(j.sc->cost.top);
  if (y.hd.n > 0)
    factor::stat::assert_holds(y.hd, sh.g.S);

  const auto key = [&](char role, long long id) { return (role == 'x' ? base : ybase) + role + std::to_string(id); };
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
  const bool mi = j.imp() && !hit<U16>(c, key('i', 0), set_imp);
  for (const LeafId id : j.n.x)
    if (!hit<Leaf>(c, key('x', id), set_leaf(id)))
      mx.push_back(id);

  const double need = n * ((core ? 0.0 : kCellBytes<YCore>)+kCellBytes<LabelPlanes> * mh.n + kCellBytes<U16> * static_cast<double>((mi ? kImpPlanes : 0) + mr.size()) +
                           kCellBytes<Leaf> * static_cast<double>(mx.size()));
  room(need, j.reserve());
  if (need <= 0.0)
    return Rc::Ok;
  const std::chrono::steady_clock::time_point t0 = std::chrono::steady_clock::now();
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
      factor::stat::pool_mean(ex, labs[static_cast<size_t>(i)], eo, hold_on(mh.k[i], sh.g), 0, sh.T);
    if (!core)
      land(c, key('g', 0), std::move(got), n, set_core);
    for (int i = 0; i < mh.n; ++i)
      land(c, key('h', mh.k[i]), std::move(labs[static_cast<size_t>(i)]), n, set_hold(mh_at[static_cast<size_t>(i)]));
    if (mi)
      land(c, key('i', 0), std::move(cs), kImpPlanes * n, set_imp);
  }
  if (!mx.empty()) {
    std::vector<Leaf> xs;
    F.progress.at(base::ProgressLevel::Read, ++i_read, n_reads);
    if (!load_x(F, j, k, mx, xs))
      return fail();
    for (size_t i = 0; i < mx.size(); ++i)
      land(c, key('x', mx[i]), std::move(xs[i]), n, set_leaf(mx[i]));
  }
  if (!mr.empty()) {
    factor::stat::cpu::Workspace w;
    w.ensure(sh.A, ex.threads());
    for (const int i : mr) {
      U16 r(sh.n());
      factor::stat::cpu::prep_label(ex, factor::stat::label_of(*y.labels[i]), sh, r.data(), w);
      land(c, key('r', y.hd.k[i]), std::move(r), n, set_rank(i));
    }
  }
  F.progress.at(base::ProgressLevel::Read, 0, 0);
  c.load_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  return Rc::Ok;
}

// ============================================================================
// 作业层
// ============================================================================

namespace {

// 需求 n 在评估域 dm 上排块 (整期一块 = 无带): 每格字节 = 装载 (两侧规格现算) + 工作区 ⇄ 显存, 加与格无关的常驻; host / vram = 计算面的可用预算
Plan plan_chunks(const Domain &dm, int seg, const Need &n, double host, double vram) {
  const int days = static_cast<int>(dm.days.size()), A = static_cast<int>(dm.rs.axis.size()), warm = static_cast<int>(dm.warm);
  const Bands &bd = n.bands;
  assert(days > warm && A > 0 && bd.front >= 0 && bd.back >= 0);
  const double per_day = static_cast<double>(seg) * A;
  Plan P;
  P.per_day = per_day;
  P.load = cell_bytes(n);
  P.fixed = n.fixed.at(dom_shape(dm, seg));
  P.host = host - P.fixed;
  P.vram = n.dev > 0.0 ? vram : 0.0;
  if (bd.whole) {
    P.chunks = {Chunk{0, static_cast<size_t>(warm), static_cast<size_t>(days), static_cast<size_t>(days)}};
    P.D = days - warm;
    P.cache = days * per_day * P.load;
    return P;
  }
  const int band = std::max(bd.front, warm) + bd.back, stat = days - warm, least = std::min(days, 1 + band);
  const double day_host = per_day * (P.load + n.work), day_dev = per_day * n.dev;
  assert(P.host >= least * day_host && "内存预算装不下最小的块 (1 统计日 + 前后带)");
  assert((n.dev <= 0.0 || P.vram >= least * day_dev) && "显存预算装不下最小的块 (1 统计日 + 前后带)");
  int D = std::clamp(static_cast<int>(P.host / day_host) - band, 1, stat);
  if (n.dev > 0.0)
    D = std::min(D, std::clamp(static_cast<int>(P.vram / day_dev) - band, 1, stat));
  P.D = D;
  for (int s0 = warm; s0 < days; s0 += D) {
    const int s1 = std::min(days, s0 + D);
    const Chunk k{static_cast<size_t>(s0 == warm ? 0 : std::max(0, s0 - bd.front)), static_cast<size_t>(s0), static_cast<size_t>(s1),
                  static_cast<size_t>(std::min(days, s1 + bd.back))};
    P.chunks.push_back(k);
    P.cache += k.days() * per_day * P.load;
  }
  return P;
}

// 整期一块装不下: 评估年数逐年减到装得下 (近期子期 = 整期的后缀), 记作用域年数上限 (UI 随之封顶) 并以 Empty 收场
bool fit_years(Lease &F, Job &j) {
  const FactorScope &sc = *j.sc;
  const Need &n = j.n;
  const double host = F.S.budget();
  const double vram = n.dev > 0.0 ? F.S.vram() : 0.0;
  const auto fits = [&] {
    const Span sh = dom_shape(j.dm, j.seg());
    const double c = static_cast<double>(sh.n());
    return c * (cell_bytes(n) + n.work) + n.fixed.at(sh) <= host && (n.dev <= 0.0 || c * n.dev <= vram);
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
    [[maybe_unused]] const bool ok = domain_of(*sc.ft, s, j.n.x, j.dm, why);
    assert(ok && "近期子期是整期的后缀, 评估域必成");
    if (fits())
      break;
  }
  assert(s.years >= 1 && "1 年的整期装载都放不下内存 / 显存 (因子层太细)");
  cap_years(sc.pool, sc.ft->name(), s.years);
  j.why = "评估期近 " + std::to_string(sc.years) + " 年 (" + std::to_string(days) + " 天) 整段装不下内存 / 显存预算, 本作用域最多 " + std::to_string(s.years) + " 年";
  std::fprintf(stderr, "[factors] %s, 评估年数封顶 %d 年\n", j.why.c_str(), s.years);
  return false;
}

} // namespace

Rc open_job(Lease &F, const FactorScope &sc, Need n, Job &j) {
  assert(sc.ft && sc.lv == sc.ft->lv && "作用域层与字段表层不符");
  j = Job{.sc = &sc, .n = std::move(n)};
  if (!domain_of(*sc.ft, sc, j.n.x, j.dm, j.why))
    return Rc::Empty;
  if (j.imp() && !cost::cur()) {
    j.why = "成本模型未训练 (Alpha → Cost)";
    return Rc::Empty;
  }
  open_libs(sc, F.S.lr);
  return plan_job(F, j);
}

Rc plan_job(Lease &F, Job &j) {
  if (j.n.bands.whole && !fit_years(F, j))
    return Rc::Empty;
  j.P = plan_chunks(j.dm, j.seg(), j.n, F.S.budget(), j.n.dev > 0.0 ? F.S.vram() : 0.0);
  return Rc::Ok;
}

} // namespace alpha::factors
