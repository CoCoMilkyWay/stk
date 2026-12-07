// LiveFactor — 见头文件. 因子契约头 (isfinite 入口 / 出口) 与 CPU 后端 / Stat 行核的消费者: CMake MATH_PRECISE 源.
#include "gui/engine/LiveFactor.hpp"

#include "gui/engine/Engine.hpp" // Roots / Forest / plant_forest
#include "gui/engine/Load.hpp"   // DiskDay / PlanAt / leaf_day / gate_day
#include "shared/Feature.hpp"
#include "shared/ReadRequest.hpp"
#include "worker/live/LiveBar.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <limits>
#include <span>
#include <tuple>
#include <utility>

namespace GUI::Engine {

namespace {

namespace st = factor::stat;

constexpr float kNoScore = std::numeric_limits<float>::quiet_NaN();

// 已定向 r16 → 分位; 无 → NaN
float pct16(uint16_t r) { return r == st::kRankNone ? kNoScore : static_cast<float>(r) / static_cast<float>(st::kRankMax); }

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

// 今日 = 日内特征库的内存张量 (与盘上日 DiskDay 同一日源契约): 源 si 读列表第 k 列 = 该层存储列 cs.io[k], 同轴
struct LiveDay {
  const LiveBar &bar;
  const ReadPlan &plan;
  const feature_storage_t *row(size_t si, size_t k, size_t r, bool prev) const {
    const Source &s = plan.srcs[si];
    return bar.col(s.level, r, s.cs.io[k], prev);
  }
  const uint32_t *ids(LibId) const { return nullptr; }
};

} // namespace

// 一层一张森林 (见头文件)
struct LivePool::Layer {
  size_t lvl = 0, A = 0, W = 0; // W = 尾窗日数
  size_t base = 0;              // 本层首根的池根号
  int seg = 0;
  Roots roots;
  Forest f;
  ReadPlan plan; // 平面列: [0, 叶) 叶 / 叶 = ts_valid / 叶 + 1 = cs_valid
  std::vector<Leaf> x;       // [叶] [(W + 1) · seg][A]
  std::vector<uint8_t> gate; // [(W + 1) · seg][A]
  std::vector<uint8_t> has;  // gate_day 的成交位累计 (今日逐拍接续)
  std::vector<const factor::check::Plane *> in;
  factor::cpu::HostPool hp;
  std::vector<factor::check::Arena> sc;
  size_t done = 0;               // 今日已装的本层行
  uint64_t replays = UINT64_MAX; // 今日段装的是哪一代重放 (未装 = UINT64_MAX)

  // 平面第 d 日的行 [t0, t1) ← 日源 day (盘上 DiskDay ⇄ 今日 LiveDay)
  template <class D>
  void fill(size_t d, size_t t0, size_t t1, const D &day) {
    const PlanAt pa(plan);
    const size_t off = d * static_cast<size_t>(seg) * A, nf = x.size();
    const auto view = [&](size_t c, size_t t) { return pa.view(day, c, t); };
    leaf_day(view, t0, t1, A, std::span<Leaf>(x), off);
    gate_day(view, nf, nf + 1, t0, t1, A, has, gate.data() + off);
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
    const LibMask bit = lib_bit(lib.id);
    const size_t n = lib.dates.size();
    for (size_t d = 0; d < W; ++d) {
      const size_t i = n - W + d;
      const ::Day day{lib.dates[i], i > 0 ? lib.dates[i - 1] : 0, bit, i > 0 ? bit : LibMask{0}};
      assert(FeatureRead::has_date(lib.id, day.date) && (!day.prev || FeatureRead::has_date(lib.id, day.prev)) && "实盘: 尾窗日未落盘");
      load_day(rd, plan, day, sl);
      assert(!reader.stale() && "实盘: 库判废 (先重算特征)");
      fill(d, 0, static_cast<size_t>(seg), DiskDay{rd, sl});
    }
  }

  // 今日段清零 (重放: 整日重装)
  void clear_today() {
    const size_t lo = W * static_cast<size_t>(seg) * A, n = static_cast<size_t>(seg) * A;
    for (Leaf &p : x) {
      std::fill_n(p.v.data() + lo, n, 0.f);
      std::fill_n(p.m.data() + lo, n, uint8_t{0});
    }
    std::fill_n(gate.data() + lo, n, uint8_t{0});
  }
};

size_t LiveScore::find(uint32_t id) const {
  const std::vector<uint32_t> &ids = at->ids;
  const auto it = std::ranges::lower_bound(ids, id);
  return it != ids.end() && *it == id ? static_cast<size_t>(it - ids.begin()) : ids.size();
}

float LiveScore::pct(size_t a) const { return pct16(rank[a]); }

float LiveScore::part(size_t leg, size_t a) const {
  const int r = legs[leg].root;
  return r < 0 ? kNoScore : pct16(at->r16[static_cast<size_t>(r)][a]);
}

std::string live_why(const std::vector<PortfolioEntry> &es) {
  if (es.empty())
    return "组合为空";
  for (const PortfolioEntry &e : es)
    if (e.pool != es.front().pool)
      return "组合跨池 (" + es.front().pool + " / " + e.pool + "): 实盘一组合只许一池";
  return {};
}

LivePool::LivePool(const Feature &feature, const LiveBar &bar, const std::vector<PortfolioItem> &items) : bar_(bar) {
  const FeatureLib &lib = bar.lib();
  const PoolId pool = lib.pool();
  const size_t A = lib.axis.size();
  for (FactorLevelId lv = 0; lv < kFactorLevelCount; ++lv) {
    const std::shared_ptr<const FeatureTable> ft = table_of(feature, lv);
    auto L = std::make_unique<Layer>();
    L->base = roots_;
    for (const PortfolioItem &it : items) {
      assert(it.e.pool == pool_def(pool).name && "实盘: 条目不是本池的");
      if (it.e.lv != lv || !it.missing.empty() || legs_.contains(it.e.key()))
        continue;
      if (std::string why = leaf_why(*ft, ft->reparse(it.e.expr)); !why.empty()) {
        legs_[it.e.key()] = {-1, std::move(why)};
        continue;
      }
      L->roots.add(*ft, it.e.expr, it.frame, it.ret);
      legs_[it.e.key()] = {static_cast<int>(L->base) + L->roots.of.back(), {}};
    }
    if (L->roots.r.empty())
      continue;
    roots_ += L->roots.r.size();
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
}

LivePool::~LivePool() = default;

LiveLeg LivePool::leg(const PortfolioItem &it) const {
  LiveLeg l{it};
  if (l.it.missing.empty())
    std::tie(l.root, l.it.missing) = legs_.at(it.e.key());
  return l;
}

std::shared_ptr<const LiveRanks> LivePool::eval(misc::exec::ForkJoin &ex) {
  if (last_ && last_->rows == bar_.rows() && last_->replays == bar_.replays())
    return last_;
  const size_t A = bar_.A();
  auto out = std::make_shared<LiveRanks>();
  if (last_)
    *out = *last_;
  else {
    out->ids = bar_.lib().axis.ids;
    out->r16.assign(roots_, std::vector<uint16_t>(A, st::kRankNone));
    out->row.assign(roots_, -1);
  }
  out->date = bar_.today(), out->rows = bar_.rows(), out->replays = bar_.replays();
  factor::cpu::stat::Scratch rs;
  rs.reserve(static_cast<int>(A));
  for (const std::unique_ptr<Layer> &lp : layers_) {
    Layer &L = *lp;
    const size_t r1 = bar_.closed(L.lvl);
    if (L.replays == bar_.replays() && L.done == r1)
      continue;
    if (L.replays != bar_.replays()) {
      L.clear_today();
      L.done = 0, L.replays = bar_.replays();
    }
    L.fill(L.W, L.done, r1, LiveDay{bar_, L.plan});
    L.done = r1;
    const size_t seg = static_cast<size_t>(L.seg), t = L.W * seg + r1 - 1; // 本层今日末收行; 尚无 = 前一交易日末行
    L.in.assign(L.x.size(), nullptr);
    for (size_t i = 0; i < L.x.size(); ++i)
      L.in[i] = &L.x[i];
    const uint8_t *g = L.gate.data() + t * A;
    factor::cpu::walk(ex, L.f.d, L.in, L.hp, L.sc, static_cast<int>((L.W + 1) * seg), static_cast<int>(A), L.seg, L.gate.data(), nullptr,
                      [&](int i, const auto &at, double) {
                        for (const int k : L.f.at[static_cast<size_t>(i)]) {
                          const factor::check::Plane &p = *at(i);
                          const st::Mode &m = L.f.r[static_cast<size_t>(k)].m;
                          const size_t root = L.base + static_cast<size_t>(k);
                          factor::cpu::stat::rank_x_row({p.v.data() + t * A, p.m.data() + t * A, g}, m.f, m.d, static_cast<int>(A), out->r16[root].data(), rs);
                          out->row[root] = static_cast<int>(r1) - 1;
                        }
                        return true;
                      });
  }
  bar_.tradable(out->eo);
  for (uint8_t &e : out->eo)
    e = st::eo_no_limit(e);
  return last_ = std::move(out);
}

std::shared_ptr<const LiveScore> live_score(std::string name, std::string pool, std::vector<LiveLeg> legs, std::shared_ptr<const LiveRanks> at) {
  auto s = std::make_shared<LiveScore>(LiveScore{.name = std::move(name), .pool = std::move(pool), .legs = std::move(legs), .at = std::move(at)});
  if (std::ranges::none_of(s->legs, [](const LiveLeg &l) { return l.root >= 0; })) {
    s->why = "无可实时的权重";
    return s;
  }
  const size_t A = s->A();
  s->score.assign(A, kNoScore);
  std::vector<uint8_t> ok(A, 0);
  for (size_t a = 0; a < A; ++a) {
    double sum = 0;
    int n = 0;
    for (size_t k = 0; k < s->legs.size(); ++k)
      if (const float p = s->part(k, a); !std::isnan(p))
        sum += p, ++n;
    if (n > 0)
      s->score[a] = static_cast<float>(sum / n), ok[a] = 1;
  }
  factor::cpu::stat::Scratch rs;
  rs.reserve(static_cast<int>(A));
  s->rank.resize(A);
  factor::cpu::stat::rank_row(factor::cpu::stat::KeyX{s->score.data(), ok.data(), ok.data()}, static_cast<int>(A), s->rank.data(), rs);
  return s;
}

int live_cap(const LiveScore &s, int m) {
  assert(s.why.empty() && m >= 0 && m < st::kBufRowN);
  const auto n = std::ranges::count_if(s.rank, [](uint16_t r) { return r != st::kRankNone; });
  return static_cast<int>(std::lround(st::buf_cap(st::kBufRatios[m], static_cast<float>(n) / st::kGroups)));
}

std::vector<uint8_t> live_book(const LiveScore &s, int m, int n, const std::vector<uint8_t> &held) {
  const size_t A = s.A();
  assert(held.size() == A && n >= 0 && n < st::kBufs);
  std::vector<uint32_t> cand;
  st::buf_cand(s.rank.data(), nullptr, static_cast<int>(A), cand);
  const double M = st::kBufRatios[m];
  std::vector<uint8_t> row(A, 0);
  st::buf_row(cand, s.rank.data(), s.at->eo.data(), held.data(), row.data(), uint8_t{1}, live_cap(s, m), st::buf_keep(M, n), st::buf_keep(M, 0),
              [](uint32_t) { return true; });
  return row;
}

} // namespace GUI::Engine
