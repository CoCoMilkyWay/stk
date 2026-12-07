// LiveFactor — 见头文件. 因子契约头 (isfinite 入口 / 出口) 与 CPU 后端的消费者: CMake MATH_PRECISE 源.
#include "gui/engine/LiveFactor.hpp"

#include "factor/Dag.hpp"
#include "factor/EvalCpu.hpp"
#include "features/MetaFlag.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "shared/Feature.hpp"
#include "shared/ReadRequest.hpp"
#include "worker/live/LiveBar.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <filesystem>
#include <limits>
#include <numeric>
#include <utility>

namespace GUI::Engine {

namespace {

constexpr float kNoScore = std::numeric_limits<float>::quiet_NaN();

// 沿 DAG 的最长回看 (行): 叶 0; 算子 = 输入之最 + 本窗 (ROLL d + 1 / EXPO kMaxD / EXPAND 一段 seg − 1; 逐点 / 截面 / 融合 0)
int look_rows(const factor::Dag &d, int seg) {
  std::vector<int> look(d.nodes.size(), 0);
  int out = 0;
  for (size_t i = 0; i < d.nodes.size(); ++i) {
    const factor::DagNode &n = d.nodes[i];
    if (n.op < 0)
      continue;
    int up = 0;
    for (int a = 0; a < n.n_in; ++a)
      up = std::max(up, look[static_cast<size_t>(n.in[a])]);
    int w = 0;
    if (n.fu.n == 0)
      switch (factor::expr::kOps[n.op].t) {
      case factor::T::POINT:
        break;
      case factor::T::ROLL:
        w = n.p.d + 1;
        break;
      case factor::T::EXPO:
        w = factor::kMaxD;
        break;
      case factor::T::EXPAND:
        w = seg - 1;
        break;
      }
    look[i] = up + w;
    out = std::max(out, look[i]);
  }
  return out;
}

// 池内精确并列均秩分位 (Stat 的 rank 口径 pct_of): ok 的格 → out, 其余 NaN
void pct_ranks(const float *v, const uint8_t *ok, size_t A, float *out, std::vector<uint32_t> &ix) {
  ix.clear();
  for (size_t a = 0; a < A; ++a) {
    out[a] = kNoScore;
    if (ok[a])
      ix.push_back(static_cast<uint32_t>(a));
  }
  std::ranges::sort(ix, {}, [&](uint32_t a) { return v[a]; });
  const int n = static_cast<int>(ix.size());
  for (int i = 0; i < n;) {
    int j = i;
    while (j < n && v[ix[static_cast<size_t>(j)]] == v[ix[static_cast<size_t>(i)]])
      ++j;
    const float p = factor::pct_of(i, j - i, n);
    for (int k = i; k < j; ++k)
      out[ix[static_cast<size_t>(k)]] = p;
    i = j;
  }
}

} // namespace

// 一层一张森林 (见头文件)
struct LivePortfolio::Layer {
  FactorLevelId lv = 0;
  size_t lvl = 0;
  int seg = 0;
  std::vector<size_t> legs; // 本层参与的权重 (legs 下标) = 森林各根序
  factor::Dag dag;
  ReadPlan plan;              // 平面列: [0, feats) 叶 / feats = ts_valid / feats + 1 = cs_valid
  size_t W = 0;               // 尾窗日数
  size_t A = 0;
  std::vector<factor::check::Plane> x; // [feats] [(W + 1) · seg][A]
  std::vector<uint8_t> gate;           // [(W + 1) · seg][A]
  factor::cpu::HostPool hp;
  std::vector<factor::check::Arena> sc;
  size_t done = SIZE_MAX; // 上次走过时今日已收的本层行数
  uint64_t replays = 0;
  int row = -1; // 上次取的本层今日行
};

namespace {

// 一行的视图: 值 v / 门控 g (同层 ts_valid; nullptr = 不门控) / 门控语义
struct View {
  const feature_storage_t *v = nullptr, *g = nullptr;
  L2::ValidType vt = L2::ValidType::ALL;
};

// 本层一日 (行 [r0, r1)) 的平面: view(c, t) = 平面列 c 第 t 行; 门控 = cs_valid ∧ 已有成交行 (has 跨 [0, r1) 累计)
template <class ViewFn>
void fill_day(LivePortfolio::Layer &L, size_t day, size_t r1, const ViewFn &view) {
  const size_t A = L.A, nf = L.dag.feats.size(), seg = static_cast<size_t>(L.seg);
  std::vector<uint8_t> has(A, 0);
  for (size_t t = 0; t < r1; ++t) {
    const View w = view(nf, t);
    for (size_t a = 0; a < A; ++a)
      has[a] |= w.v && fmeta::data_valid(static_cast<float>(w.v[a]));
  }
  for (size_t t = 0; t < seg; ++t) {
    const size_t row = (day * seg + t) * A;
    uint8_t *g = L.gate.data() + row;
    if (t >= r1) {
      std::fill_n(g, A, uint8_t{0});
      for (factor::check::Plane &p : L.x)
        std::fill_n(p.v.data() + row, A, 0.f), std::fill_n(p.m.data() + row, A, uint8_t{0});
      continue;
    }
    const View wc = view(nf + 1, t);
    for (size_t a = 0; a < A; ++a)
      g[a] = wc.v && fmeta::data_valid(static_cast<float>(wc.v[a])) && has[a];
    for (size_t i = 0; i < nf; ++i) {
      const View w = view(i, t);
      float *v = L.x[i].v.data() + row;
      uint8_t *m = L.x[i].m.data() + row;
      for (size_t a = 0; a < A; ++a) {
        const bool ok = w.v && fmeta::keep(w.g ? static_cast<float>(w.g[a]) : 1.f, w.vt, w.v[a]);
        v[a] = ok ? static_cast<float>(w.v[a]) : 0.f;
        m[a] = ok;
      }
    }
  }
}

// 平面列 c → (源, 源内值列)
std::vector<std::pair<uint32_t, uint32_t>> slots_of(const ReadPlan &plan) {
  std::vector<std::pair<uint32_t, uint32_t>> at(plan.n());
  for (size_t si = 0; si < plan.srcs.size(); ++si)
    for (size_t c = 0; c < plan.srcs[si].slot.size(); ++c)
      at[plan.srcs[si].slot[c]] = {static_cast<uint32_t>(si), static_cast<uint32_t>(c)};
  return at;
}

// 尾窗日 (盘上) 读进平面 [0, W)
void load_tail(LivePortfolio::Layer &L, const FeatureLib &lib) {
  const auto at = slots_of(L.plan);
  FeatureRead reader(lib);
  Readers rd;
  rd.rd[lib.id] = &reader;
  PerLib<size_t> sizes;
  sizes[lib.id] = L.A;
  IoSlot sl;
  sl.prepare(L.plan, sizes, L.plan.n());
  const LibMask bit = lib_bit(lib.id);
  const size_t n = lib.dates.size();
  for (size_t d = 0; d < L.W; ++d) {
    const size_t i = n - L.W + d;
    assert(i > 0 && FeatureRead::has_date(lib.id, lib.dates[i]) && FeatureRead::has_date(lib.id, lib.dates[i - 1]) && "实盘: 尾窗日未落盘");
    const ::Day day{lib.dates[i], lib.dates[i - 1], bit, bit};
    for (size_t si = 0; si < L.plan.srcs.size(); ++si)
      load_source(rd, L.plan.srcs[si], day, L.plan.srcs[si].cs.io, sl.src[si]);
    assert(!reader.stale() && "实盘: 库判废 (先重算特征)");
    fill_day(L, d, static_cast<size_t>(L.seg), [&](size_t c, size_t t) {
      const auto [si, ci] = at[c];
      const Source &s = L.plan.srcs[si];
      size_t r = 0;
      const FeatureRead::DayColumns *dc = source_row(s, sl.src[si], t, r);
      return View{col_row(dc, ci, r), s.cs.gated() ? col_row(dc, s.cs.n(), r) : nullptr, s.cs.vts[ci]};
    });
  }
}

// 今日 (LiveBar 已收的本层行 [0, r1)) 写进平面末日
void load_today(LivePortfolio::Layer &L, const LiveBar &bar, size_t r1) {
  const auto at = slots_of(L.plan);
  fill_day(L, L.W, r1, [&](size_t c, size_t t) {
    const auto [si, ci] = at[c];
    const Source &s = L.plan.srcs[si];
    const int32_t x = s.row[t];
    const bool prev = x < 0;
    const size_t r = prev ? level_valid_rows(s.level) - 1 : static_cast<size_t>(x);
    return View{bar.col(s.level, r, s.cs.io[ci], prev), s.cs.gated() ? bar.col(s.level, r, s.cs.gate(), prev) : nullptr, s.cs.vts[ci]};
  });
}

} // namespace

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
  for (const PortfolioEntry &e : es) {
    LiveLeg g;
    g.e = e;
    g.name = std::filesystem::path(e.file).stem().string();
    base_.legs.push_back(std::move(g));
  }

  std::vector<factor::expr::Expr> exprs(es.size());
  for (FactorLevelId lv = 0; lv < kFactorLevelCount; ++lv) {
    auto L = std::make_unique<Layer>();
    const std::shared_ptr<const FeatureTable> ft = table_of(feature, lv);
    for (size_t k = 0; k < es.size(); ++k) {
      LiveLeg &g = base_.legs[k];
      if (g.e.lv != lv)
        continue;
      factor::expr::Expr &e = exprs[k];
      if (!factor::expr::parse(g.e.expr, ft->lookup(), ft->seg, e, g.why)) {
        g.why = "规范串解析不成: " + g.why;
        continue;
      }
      if (e.is_template() || !factor::expr::root_frame(e, ft->seg, g.frame, g.why)) {
        g.why = g.why.empty() ? "含自由参数 (未定参)" : g.why;
        continue;
      }
      for (const factor::expr::Node &n : e.nodes)
        if (n.op >= 0 && factor::has_h(factor::expr::kOps[n.op].t, factor::expr::kOps[n.op].arity))
          g.why = std::string("N 元回归 ") + factor::expr::kOps[n.op].name + " 要标签, 盘中不可算";
        else if (n.op < 0 && ft->x.find(n.feat)->tier != TierId::Bar)
          g.why = "叶 " + n.feat + " 在 Lob 库 (实盘无逐笔)";
      if (g.why.empty())
        L->legs.push_back(k);
    }
    if (L->legs.empty())
      continue;
    L->lv = lv;
    L->lvl = factor_level(lv).lvl;
    L->seg = ft->seg;
    L->A = A;
    std::vector<const factor::expr::Expr *> roots;
    for (const size_t k : L->legs)
      roots.push_back(&exprs[k]);
    L->dag = factor::build_forest(roots, /*keep_roots=*/true);
    std::vector<ColRef> cols;
    for (const std::string &code : L->dag.feats)
      cols.push_back(ft->x.find(code)->ref(pool));
    cols.push_back(ft->y.ts.ref(pool));
    cols.push_back(ft->y.cs.ref(pool));
    L->plan = reader::read_plan(feature, L->lvl, reader::Rows::AsOf, /*carry=*/true, std::move(cols));
    for ([[maybe_unused]] const Source &s : L->plan.srcs)
      assert(s.lib == lib.id && "实盘: 叶 / 门控须都在池 Bar 库");
    const size_t seg = static_cast<size_t>(L->seg);
    L->W = std::min((static_cast<size_t>(look_rows(L->dag, L->seg)) + seg - 1) / seg + 1, lib.dates.size() - 1);
    const size_t n = (L->W + 1) * seg * A;
    L->x.resize(L->dag.feats.size());
    for (factor::check::Plane &p : L->x)
      p.resize(n);
    L->gate.assign(n, 0);
    load_tail(*L, lib);
    layers_.push_back(std::move(L));
  }
  value_.assign(es.size() * A, kNoScore);
  if (layers_.empty())
    base_.why = "无可实时的权重";
}

LivePortfolio::~LivePortfolio() = default;

std::shared_ptr<const LiveScore> LivePortfolio::eval(misc::exec::ForkJoin &ex, int sec) {
  const size_t A = base_.ids.size();
  bool changed = !last_;
  std::vector<uint32_t> ix;
  for (const std::unique_ptr<Layer> &lp : layers_) {
    Layer &L = *lp;
    const size_t r1 = bar_.closed(L.lvl);
    if (r1 == L.done && bar_.replays() == L.replays)
      continue;
    L.done = r1, L.replays = bar_.replays();
    load_today(L, bar_, r1);
    const int T = static_cast<int>((L.W + 1) * static_cast<size_t>(L.seg));
    std::vector<const factor::check::Plane *> in;
    for (const factor::check::Plane &p : L.x)
      in.push_back(&p);
    factor::cpu::walk(ex, L.dag, in, L.hp, L.sc, T, static_cast<int>(A), L.seg, L.gate.data(), nullptr, [](int, const auto &, double) { return true; });
    L.row = static_cast<int>(r1) - 1;
    const size_t t = L.W * static_cast<size_t>(L.seg) + r1 - 1; // 今日末收行; 尚无 = 前一交易日末行
    const uint8_t *g = L.gate.data() + t * A;
    for (size_t j = 0; j < L.legs.size(); ++j) {
      const size_t k = L.legs[j];
      const LiveLeg &leg = base_.legs[k];
      const factor::check::Plane &p = *factor::cpu::plane_at(L.dag, in, L.hp, L.dag.roots[j]);
      const float *v = p.v.data() + t * A;
      const uint8_t *m = p.m.data() + t * A;
      float *out = value_.data() + k * A;
      std::vector<uint8_t> ok(A);
      for (size_t a = 0; a < A; ++a)
        ok[a] = g[a] && m[a];
      if (leg.frame == factor::stat::Frame::CS)
        pct_ranks(v, ok.data(), A, out, ix);
      else
        for (size_t a = 0; a < A; ++a)
          out[a] = ok[a] ? std::clamp(v[a], 0.f, 1.f) : kNoScore;
      if (leg.e.sign < 0)
        for (size_t a = 0; a < A; ++a)
          out[a] = 1.f - out[a];
    }
    changed = true;
  }
  if (!changed) {
    if (last_->sec == sec)
      return last_;
    auto s = std::make_shared<LiveScore>(*last_);
    s->sec = sec;
    return last_ = std::move(s);
  }
  auto s = std::make_shared<LiveScore>(base_);
  s->date = bar_.today(), s->sec = sec, s->rows = bar_.rows(), s->replays = bar_.replays();
  for (const std::unique_ptr<Layer> &lp : layers_)
    for (const size_t k : lp->legs)
      s->legs[k].row = lp->row;
  s->part = value_;
  s->score.assign(A, kNoScore);
  std::vector<uint8_t> ok(A, 0);
  for (size_t a = 0; a < A; ++a) {
    double sum = 0;
    int n = 0;
    for (size_t k = 0; k < s->legs.size(); ++k)
      if (const float p = value_[k * A + a]; !std::isnan(p))
        sum += p, ++n;
    if (n > 0)
      s->score[a] = static_cast<float>(sum / n), ok[a] = 1;
  }
  s->rank.assign(A, kNoScore);
  pct_ranks(s->score.data(), ok.data(), A, s->rank.data(), ix);
  return last_ = std::move(s);
}

} // namespace GUI::Engine
