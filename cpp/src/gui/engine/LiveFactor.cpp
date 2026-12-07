// LiveFactor — 见头文件. 因子契约头 (isfinite 入口 / 出口) 与 CPU 后端 / Stat 行核的消费者: CMake MATH_PRECISE 源.
#include "gui/engine/LiveFactor.hpp"

#include "gui/engine/Engine.hpp" // Roots / Forest / plant_forest
#include "gui/engine/Load.hpp"   // View / PlanAt / leaf_day / gate_day
#include "shared/Feature.hpp"
#include "shared/ReadRequest.hpp"
#include "worker/live/LiveBar.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <limits>
#include <span>
#include <utility>

namespace GUI::Engine {

namespace {

constexpr float kNoScore = std::numeric_limits<float>::quiet_NaN();

// 已定向 r16 → 分位; 无 → NaN
float pct16(uint16_t r) { return r == factor::stat::kRankNone ? kNoScore : static_cast<float>(r) / static_cast<float>(factor::stat::kRankMax); }

// 实盘不可算的叶 (无逐笔 / 回归目标要标签); 可 → 空
std::string leaf_why(const FeatureTable &ft, const factor::expr::Expr &e) {
  for (const factor::expr::Node &n : e.nodes) {
    if (n.op >= 0)
      continue;
    const FeatCol &c = *ft.x.find(n.feat);
    if (c.target)
      return "N 元回归要标签 (目标叶 " + n.feat + "), 盘中不可算";
    if (c.tier != TierId::Bar)
      return "叶 " + n.feat + " 在 Lob 库 (实盘无逐笔)";
  }
  return {};
}

} // namespace

// 一层一张森林 (见头文件)
struct LivePortfolio::Layer {
  size_t lvl = 0, A = 0;
  int seg = 0;
  Roots roots;              // 本层因子根 (按本层条目序 add)
  std::vector<size_t> legs; // 本层参与的条目 (legs 下标), legs[j] 的根 = roots.of[j]
  Forest f;
  ReadPlan plan;              // 平面列: [0, 叶) 叶 / 叶 = ts_valid / 叶 + 1 = cs_valid
  size_t W = 0;               // 尾窗日数
  std::vector<Leaf> x;        // [叶] [(W + 1) · seg][A]
  std::vector<uint8_t> gate;  // [(W + 1) · seg][A]
  std::vector<uint8_t> has;   // gate_day 暂存
  std::vector<const factor::check::Plane *> in;
  factor::cpu::HostPool hp;
  std::vector<factor::check::Arena> sc;
  size_t done = SIZE_MAX; // 上次走过时今日已收的本层行数
  uint64_t replays = 0;

  // 平面第 d 日 (行 [0, r1) 由 view 装, [r1, seg) 无效)
  template <class ViewFn>
  void fill(size_t d, size_t r1, const ViewFn &view) {
    const size_t S = static_cast<size_t>(seg), off = d * S * A, nf = x.size();
    leaf_day(view, r1, A, std::span<Leaf>(x), off);
    gate_day(view, nf, nf + 1, r1, A, has, gate.data() + off);
    const size_t lo = off + r1 * A, n = (S - r1) * A;
    for (Leaf &p : x) {
      std::fill_n(p.v.data() + lo, n, 0.f);
      std::fill_n(p.m.data() + lo, n, uint8_t{0});
    }
    std::fill_n(gate.data() + lo, n, uint8_t{0});
  }

  // 尾窗日 (盘上, 同回测块装载) → 平面 [0, W)
  void load_tail(const FeatureLib &lib) {
    FeatureRead reader(lib);
    Readers rd;
    rd.rd[lib.id] = &reader;
    PerLib<size_t> sizes;
    sizes[lib.id] = A;
    IoSlot sl;
    sl.prepare(plan, sizes, plan.n());
    const PlanAt pa(plan);
    const LibMask bit = lib_bit(lib.id);
    const size_t n = lib.dates.size();
    for (size_t d = 0; d < W; ++d) {
      const size_t i = n - W + d;
      const ::Day day{lib.dates[i], i > 0 ? lib.dates[i - 1] : 0, bit, i > 0 ? bit : LibMask{0}};
      assert(FeatureRead::has_date(lib.id, day.date) && (!day.prev || FeatureRead::has_date(lib.id, day.prev)) && "实盘: 尾窗日未落盘");
      for (size_t si = 0; si < plan.srcs.size(); ++si)
        load_source(rd, plan.srcs[si], day, plan.srcs[si].cs.io, sl.src[si]);
      assert(!reader.stale() && "实盘: 库判废 (先重算特征)");
      fill(d, static_cast<size_t>(seg), [&](size_t c, size_t t) { return pa.disk(rd, sl, c, t); });
    }
  }

  // 今日 (LiveBar 已收的本层行 [0, r1)) → 平面末日
  void load_today(const LiveBar &bar, size_t r1) {
    const PlanAt pa(plan);
    fill(W, r1, [&](size_t c, size_t t) {
      const Source &s = pa.src(c);
      const size_t k = pa.k(c);
      const int32_t at = s.row[t];
      const bool prev = at < 0;
      const size_t r = prev ? level_valid_rows(s.level) - 1 : static_cast<size_t>(at);
      return View{.v = bar.col(s.level, r, s.cs.io[k], prev), .g = s.cs.gated() ? bar.col(s.level, r, s.cs.gate(), prev) : nullptr, .vt = s.cs.vts[k]};
    });
  }
};

size_t LiveScore::find(uint32_t id) const {
  const auto it = std::ranges::lower_bound(ids, id);
  return it != ids.end() && *it == id ? static_cast<size_t>(it - ids.begin()) : ids.size();
}

std::string live_why(const std::vector<PortfolioEntry> &es) {
  if (es.empty())
    return "组合为空";
  for (const PortfolioEntry &e : es)
    if (e.pool != es.front().pool)
      return "组合跨池 (" + es.front().pool + " / " + e.pool + "): 实盘一组合只许一池";
  return {};
}

LivePortfolio::LivePortfolio(const Feature &feature, std::string name, const std::vector<PortfolioEntry> &es, const LiveBar &bar) : bar_(bar) {
  assert(live_why(es).empty());
  const FeatureLib &lib = bar.lib();
  const PoolId pool = lib.pool();
  assert(pool_def(pool).name == es.front().pool && "实盘特征不是本组合的池");
  base_.name = std::move(name);
  base_.pool = es.front().pool;
  base_.ids = lib.axis.ids;
  const size_t A = base_.ids.size();
  std::vector<PortfolioItem> items;
  ResolvePortfolio(feature, es, items);
  for (PortfolioItem &it : items)
    base_.legs.push_back({std::move(it)});

  for (FactorLevelId lv = 0; lv < kFactorLevelCount; ++lv) {
    const std::shared_ptr<const FeatureTable> ft = table_of(feature, lv);
    auto L = std::make_unique<Layer>();
    for (size_t k = 0; k < base_.legs.size(); ++k) {
      PortfolioItem &it = base_.legs[k].it;
      if (it.e.lv != lv || !it.missing.empty() || !(it.missing = leaf_why(*ft, ft->reparse(it.e.expr))).empty())
        continue;
      L->roots.add(*ft, it.e.expr, {it.frame, factor::stat::dir_of(it.e.sign), it.ret});
      L->legs.push_back(k);
    }
    if (L->legs.empty())
      continue;
    L->lvl = factor_level(lv).lvl;
    L->A = A;
    L->seg = ft->seg;
    L->f = plant_forest(*ft, L->roots.r);
    std::vector<ColRef> cols;
    for (const LeafId id : L->f.leaves)
      cols.push_back(ft->x.leaves[id].ref(pool));
    cols.push_back(ft->y.ts.ref(pool));
    cols.push_back(ft->y.cs.ref(pool));
    L->plan = reader::read_plan(feature, L->lvl, reader::Rows::AsOf, /*carry=*/true, std::move(cols));
    for ([[maybe_unused]] const Source &s : L->plan.srcs)
      assert(s.lib == lib.id && "实盘: 叶 / 门控须都在池 Bar 库");
    const size_t seg = static_cast<size_t>(L->seg);
    L->W = std::min(std::max<size_t>((static_cast<size_t>(L->roots.look(L->seg)) + seg - 1) / seg, 1), lib.dates.size());
    const size_t n = (L->W + 1) * seg * A;
    L->x.assign(L->f.leaves.size(), Leaf{});
    for (Leaf &p : L->x)
      p.resize(n);
    L->gate.assign(n, 0);
    L->load_tail(lib);
    layers_.push_back(std::move(L));
  }
  part_.assign(base_.legs.size() * A, kNoScore);
  if (layers_.empty())
    base_.why = "无可实时的权重";
}

LivePortfolio::~LivePortfolio() = default;

std::shared_ptr<const LiveScore> LivePortfolio::eval(misc::exec::ForkJoin &ex) {
  const size_t A = base_.ids.size();
  bool changed = !last_;
  factor::cpu::stat::Scratch rs;
  rs.reserve(static_cast<int>(A));
  std::vector<uint16_t> r16(A);
  for (const std::unique_ptr<Layer> &lp : layers_) {
    Layer &L = *lp;
    const size_t r1 = bar_.closed(L.lvl);
    if (r1 == L.done && bar_.replays() == L.replays)
      continue;
    L.done = r1, L.replays = bar_.replays(), changed = true;
    L.load_today(bar_, r1);
    const size_t seg = static_cast<size_t>(L.seg), t = L.W * seg + r1 - 1; // 本层今日末收行; 尚无 = 前一交易日末行
    L.in.assign(L.x.size(), nullptr);
    for (size_t i = 0; i < L.x.size(); ++i)
      L.in[i] = &L.x[i];
    const uint8_t *g = L.gate.data() + t * A;
    factor::cpu::walk(ex, L.f.d, L.in, L.hp, L.sc, static_cast<int>((L.W + 1) * seg), static_cast<int>(A), L.seg, L.gate.data(), nullptr,
                      [&](int i, const auto &at, double) {
                        for (const int k : L.f.at[static_cast<size_t>(i)]) {
                          const factor::check::Plane &p = *at(i);
                          const factor::stat::Mode &m = L.f.r[static_cast<size_t>(k)].m;
                          factor::cpu::stat::rank_x_row({p.v.data() + t * A, p.m.data() + t * A, g}, m.f, m.d, static_cast<int>(A), r16.data(), rs);
                          for (size_t j = 0; j < L.legs.size(); ++j)
                            if (L.roots.of[j] == k) {
                              base_.legs[L.legs[j]].row = static_cast<int>(r1) - 1;
                              std::ranges::transform(r16, part_.begin() + static_cast<std::ptrdiff_t>(L.legs[j] * A), pct16);
                            }
                        }
                        return true;
                      });
  }
  if (!changed)
    return last_;
  auto s = std::make_shared<LiveScore>(base_);
  s->date = bar_.today(), s->rows = bar_.rows(), s->replays = bar_.replays();
  s->part = part_;
  s->score.assign(A, kNoScore);
  std::vector<uint8_t> ok(A, 0);
  for (size_t a = 0; a < A; ++a) {
    double sum = 0;
    int n = 0;
    for (size_t k = 0; k < s->legs.size(); ++k)
      if (const float p = part_[k * A + a]; !std::isnan(p))
        sum += p, ++n;
    if (n > 0)
      s->score[a] = static_cast<float>(sum / n), ok[a] = 1;
  }
  factor::cpu::stat::rank_row(factor::cpu::stat::KeyX{s->score.data(), ok.data(), ok.data()}, static_cast<int>(A), r16.data(), rs);
  s->rank.resize(A);
  std::ranges::transform(r16, s->rank.begin(), pct16);
  return last_ = std::move(s);
}

} // namespace GUI::Engine
