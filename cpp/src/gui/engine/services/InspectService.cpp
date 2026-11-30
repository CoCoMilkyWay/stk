// InspectService — 见头文件. include 因子 CPU 后端头 (EvalCpu → TS/CS Cpu.hpp, Stat/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "gui/engine/services/InspectService.hpp"

#include "define/Annual.hpp"
#include "factor/Stat/Cpu.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "features/TimeIndex.hpp"
#include "gui/engine/Engine.hpp"
#include "misc/date.hpp"
#include "misc/profiler.hpp"
#include "shared/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <numeric>
#include <string>
#include <vector>

namespace GUI::Engine {

namespace {

// 池内秩 ⇄ 不看池的秩, 各落 [rows_stat][A]
struct RxP : LandCellsP<uint16_t> {
  static constexpr uint8_t need = kNeedRx;
  void close(const Ctx &c, const RootView &v) {
    const factor::stat::Span s = c.s();
    std::copy(v.rx + static_cast<size_t>(s.t_lo) * s.A, v.rx + static_cast<size_t>(s.t_hi()) * s.A, at(c)); // rx 已定向
  }
};
struct RxAllP : LandCellsP<uint16_t> {
  static constexpr uint8_t need = kNeedMask | kNeedX;
  void close(const Ctx &c, const RootView &v) {
    const factor::stat::Span s = c.s();
    const size_t o = static_cast<size_t>(s.t_lo) * s.A;
    const factor::stat::Plane x{v.x.v + o, v.x.m + o};
    factor::cpu::stat::rank_x(c.ex, x, x.m, c.m, factor::stat::Span{s.t_hi() - s.t_lo, s.A, s.g}, at(c), *c.w);
  }
};

// 池等权逐行收益 → Realize 逐行期线 [hd][rows_stat] (块上标签的池基准 mk: 池内全部有标签的格各自做多的等权批收益; 与因子无关, 与 NavP 同一净值引擎)
struct PoolP : LinesP {
  static constexpr Bytes bytes(int H) { return {.row = static_cast<double>(sizeof(float)) * H}; }
  void init(const PassCtx &p) {
    lines(p, p.hd.n, 1, [&](int i) { return p.hd.k[i]; }, [](int) { return true; });
  }
  void close(const Ctx &c, const RootView &) {
    const factor::stat::Span s = c.s();
    const YPlanes &y = c.c.y;
    for (int hi = 0; hi < y.hd.n; ++hi) {
      const Hold hd = hold_on(y.hd.k[hi], s.g);
      const float *mk = y.labels[hi]->mk.data();
      for (int t = s.t_lo; t < s.t_hi(); ++t)
        if (hd.opens(t))
          add(hi, t, mk[t]);
    }
  }
};

using InspectProbes = EvalProbes<RxP, RxAllP, NavP, PoolP>;

// 做多端前 N 只的一段: 进 ⇄ 出两端同形 (t = 评估期行, rank = 名次; 出端 rank 0 = 出池 / 无值, 期末未平 = 末行的当前名次 ∈ [1, N])
struct End {
  int t = -1, rank = 0;
  float px = 0.f, adj = 0.f; // 行收盘价 (不复权) / 复权因子
};
struct Leg {
  uint32_t a = 0;
  End in, out;
};

// 逐行按池内秩取前 n 只 (并列按池轴序), 记进出成段; 期末未平的段 out.t = −1
std::vector<Leg> top_legs(const std::vector<uint16_t> &rx, int T, int A, int n) {
  using factor::stat::kRankNone;
  assert(n > 0 && rx.size() == static_cast<size_t>(T) * static_cast<size_t>(A));
  std::vector<Leg> legs;
  std::vector<int> open(static_cast<size_t>(A), -1);
  std::vector<uint8_t> in(static_cast<size_t>(A), 0);
  std::vector<uint32_t> cand;
  for (int t = 0; t < T; ++t) {
    const uint16_t *r = rx.data() + static_cast<size_t>(t) * static_cast<size_t>(A);
    const auto before = [r](uint32_t x, uint32_t y) { return r[x] > r[y] || (r[x] == r[y] && x < y); };
    cand.clear();
    for (uint32_t a = 0; a < static_cast<uint32_t>(A); ++a)
      if (r[a] != kRankNone)
        cand.push_back(a);
    if (cand.empty())
      continue;
    const size_t k = std::min(cand.size(), static_cast<size_t>(n));
    std::nth_element(cand.begin(), cand.begin() + static_cast<long>(k - 1), cand.end(), before);
    std::sort(cand.begin(), cand.begin() + static_cast<long>(k), before);
    for (size_t i = 0; i < k; ++i)
      in[cand[i]] = 1;
    for (uint32_t a = 0; a < static_cast<uint32_t>(A); ++a) { // 掉出: 收段
      int &o = open[a];
      if (o < 0 || in[a])
        continue;
      End &e = legs[static_cast<size_t>(o)].out;
      e.t = t;
      e.rank = r[a] == kRankNone ? 0 : 1 + static_cast<int>(std::count_if(cand.begin(), cand.end(), [&](uint32_t b) { return before(b, a); }));
      o = -1;
    }
    for (size_t i = 0; i < k; ++i) { // 在内: 续段 (刷新当前名次) / 开段
      const uint32_t a = cand[i];
      const int rank = static_cast<int>(i + 1);
      in[a] = 0;
      if (open[a] < 0) {
        open[a] = static_cast<int>(legs.size());
        legs.push_back({a, {t, rank}, {-1, rank}});
      }
      legs[static_cast<size_t>(open[a])].out.rank = rank;
    }
  }
  return legs;
}

// 各段两端的价: 行收盘价 (因子层) + 复权因子 (日层, 承接日那行); 两端按行排序, 一日读一遍. 库判废 → false
bool fill_px(const FeatureTable &ft, const InspectResult &res, std::vector<Leg> &legs) {
  const reader::ReadScope &rs = res.read_scope;
  const FeatureLib &lib = rs.lib();
  const size_t lvl = factor_level(ft.lv).lvl, A = rs.axis.size();
  const Col &px_col = ft.b.ohlc[3], &adj_col = ft.b.adj_factor;
  assert(px_col.level == lvl && adj_col.level == L_1day && lib.axis.size() == A);
  const std::vector<size_t> c_px{px_col.col}, c_adj{adj_col.col};
  FeatureRead reader(lib);
  FeatureRead::DayColumns px, adj;
  px.preallocate(A, lvl, 1);
  adj.preallocate(A, L_1day, 1);
  const LibMask main = lib_bit(rs.main);
  struct Ev {
    End *e;
    uint32_t a;
  };
  std::vector<Ev> ev;
  for (Leg &l : legs)
    ev.push_back({&l.in, l.a}), ev.push_back({&l.out, l.a});
  std::sort(ev.begin(), ev.end(), [](const Ev &x, const Ev &y) { return x.e->t < y.e->t; });
  const int S = ft.seg;
  for (size_t j = 0; j < ev.size();) {
    const int d = ev[j].e->t / S;
    const Day &dy = res.days[static_cast<size_t>(d)];
    assert(dy.has & main);
    reader.load_day_columns(dy.date, c_px, px);
    reader.load_day_columns(dy.prev != 0 && (dy.has_prev & main) ? dy.prev : dy.date, c_adj, adj);
    if (reader.stale())
      return false;
    for (; j < ev.size() && ev[j].e->t / S == d; ++j) {
      End &e = *ev[j].e;
      e.px = static_cast<float>(px.get(static_cast<size_t>(e.t % S), 0, ev[j].a));
      e.adj = static_cast<float>(adj.get(0, 0, ev[j].a));
    }
  }
  return true;
}

// 一段一行: 代码,名称 + 进端 (时刻,名次,价) + 出端 (同) + 复权收益 + 权重
void write_legs(const InspectSpec &sp, const std::vector<Leg> &legs, const InspectResult &res) {
  const factor::Geo g = factor_level(res.lv).geo();
  std::filesystem::create_directories(std::filesystem::path(sp.csv).parent_path());
  std::ofstream f(sp.csv);
  assert(f && "导出文件写不开");
  // 时刻 = 行末分钟的收 (调仓时点)
  const auto end_csv = [&](const End &e) {
    const ClockTime c = L_1min_to_Clock(static_cast<size_t>(g.minute(e.t % g.S)));
    const int m = c.hour * 60 + c.minute + 1;
    char b[64];
    std::snprintf(b, sizeof(b), "%s %02d:%02d,%d,%.3f", misc::dash(res.dates[static_cast<size_t>(e.t / g.S)]).c_str(), m / 60, m % 60, e.rank,
                  static_cast<double>(e.px));
    return std::string(b);
  };
  f << "code,name,in_time,in_rank,in_px,out_time,out_rank,out_px,px_ret,w\n";
  char b[64];
  for (const Leg &l : legs) {
    const uint32_t gid = res.read_scope.axis.global(l.a);
    assert(gid < sp.who.size() && "资产不在全局资产轴上");
    // px_ret = 行收盘价 × 复权因子的进出比 (价格参考; 评估口径的收益走标签: entry VWAP + 平仓顺延, 见 define/Label.hpp)
    std::snprintf(b, sizeof(b), "%.6f,%.6g", static_cast<double>(l.out.px) * l.out.adj / (static_cast<double>(l.in.px) * l.in.adj) - 1.0, 1.0 / sp.top_n);
    f << sp.who[gid] << ',' << end_csv(l.in) << ',' << end_csv(l.out) << ',' << b << '\n';
  }
  assert(f && "导出文件写入失败");
}

} // namespace

bool MakeInspectRequest(const SharedData &data, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, const InspectAsk &ask, bool gpu,
                        InspectRequest &req) {
  assert(inspectable(ask.row) && "Inspect 只接有效权重行");
  req = InspectRequest{};
  req.spec.f = factor_ref(ask.row);
  req.spec.row = ask.row.key;
  req.reload = ask.reload;
  if (!MakeFactorScope(data, std::move(ft), pool, years, gpu, req.scope))
    return false;
  if (ask.ex == InspectExport::None)
    return true;
  assert(ask.top_n >= 1);
  req.spec.ex = ask.ex;
  req.spec.top_n = ask.top_n;
  req.spec.csv = disk::path(disk::RunExportFile, {.pool = pool,
                                                  .level = factor_level(req.scope.lv).name,
                                                  .name = ask.row.name_en + "_w" + std::to_string(ask.row.widx) + "_top" + std::to_string(ask.top_n) +
                                                          (ask.ex == InspectExport::Log ? "_log" : "_snap")})
                     .string();
  for (const AssetItem &it : data.asset.items)
    req.spec.who.push_back(it.code_ex() + ',' + it.asset_name);
  return true;
}

Rc InspectFactor(const InspectRequest &req, FactorFlow &F, InspectResult &res) {
  TraceN("InspectEvaluate");
  const FactorScope &sc = req.scope;
  const FactorRef &f = req.spec.f;
  if (req.reload)
    F.S.clear();

  RootSet rs{.hd = sc.ft->y.holds};
  rs.add(*sc.ft, f.expr, {f.frame, f.dir, f.ret});
  ForestOut o;
  o.job.who = "Inspect";
  std::vector<InspectProbes> ps(1);
  InspectProbes &p = ps[0];
  p.at<RxP>().dst = &res.rx;
  p.at<RxAllP>().dst = &res.rx_all;
  p.at<IcPdfP>().dst = &res.ric; // 逐行 rIC 落地 (与小图同一份暂存)
  const Rc rc = with_backend(F, sc.gpu, [&](auto &eng) { return eval_forest(eng, F, sc, rs, std::span(ps), o, /*whole=*/true); });
  if (aborted(rc))
    return rc;

  res.key = inspect_key(sc.lv, sc.pool, sc.years, req.spec.row, f);
  res.row = req.spec.row;
  res.lv = sc.lv;
  res.frame = f.frame;
  if (rc != Rc::Ok) {
    res.error = o.why(0, rc);
    res.ric = {}, res.rx = {}, res.rx_all = {};
    return rc;
  }
  const Domain &dm = o.job.dm;
  res.days.assign(dm.days.begin() + static_cast<std::ptrdiff_t>(dm.warm), dm.days.end());
  res.dates = dm.stat_dates();
  res.read_scope = dm.rs;
  fill_eval(p, pass_ctx(o.job, F.S.ex), o.scope(sc), o.eval_ms(0), res);
  res.nav = std::move(p.at<NavP>().out);
  res.pool_line = std::move(p.at<PoolP>().out);
  std::copy_n(p.at<IcPdfP>().pdf, res.n_hold, res.ic_agg);
  res.alpha_dist = std::move(p.at<AlphaP>().d);
  for (int hi = 0; hi < res.n_hold; ++hi) {
    const float *v = res.pool_line.at(hi);
    res.pool_ann[hi] = static_cast<float>(per_year(std::accumulate(v, v + res.pool_line.P, 0.0), static_cast<double>(res.dates.size())));
  }
  return Rc::Ok;
}

Rc ExportTop(const InspectSpec &sp, const FeatureTable &ft, const InspectResult &res, FactorFlow &F, std::string &msg) {
  TraceN("InspectExport");
  assert(sp.ex != InspectExport::None && res.error.empty() && ft.lv == res.lv);
  const int T = res.scope.T;
  std::vector<Leg> legs = top_legs(res.rx, T, res.scope.A, sp.top_n);
  if (sp.ex == InspectExport::Snap) {
    std::erase_if(legs, [](const Leg &l) { return l.out.t >= 0; });
    std::sort(legs.begin(), legs.end(), [](const Leg &x, const Leg &y) { return x.out.rank < y.out.rank; });
  }
  for (Leg &l : legs)
    if (l.out.t < 0)
      l.out.t = T - 1; // 期末未平: 按末行估值
  if (!fill_px(ft, res, legs)) {
    F.S.clear();
    return Rc::Stale;
  }
  write_legs(sp, legs, res);
  msg = std::string(sp.ex == InspectExport::Log ? "导出进出 " : "导出名单 ") + std::to_string(legs.size()) + " 行 → " + sp.csv;
  return Rc::Ok;
}

bool InspectService::run(InspectRequest &req) {
  {
    std::lock_guard<std::mutex> lock(mutex);
    message.clear();
  }
  publish();
  FactorFlow F = flow();
  Lease l(F);
  if (!l)
    return false;
  const FactorScope &sc = req.scope;
  const InspectSpec &sp = req.spec;
  std::shared_ptr<const InspectResult> res = latest(*this);
  if (req.reload || !res || res->key != inspect_key(sc.lv, sc.pool, sc.years, sp.row, sp.f)) {
    auto fresh = std::make_shared<InspectResult>();
    if (!settle(InspectFactor(req, F, *fresh)))
      return false;
    fresh->gen = ++gen_;
    res = fresh;
    {
      std::lock_guard<std::mutex> lock(mutex);
      result = res;
    }
    publish();
  }
  if (sp.ex == InspectExport::None || !res->error.empty())
    return true;
  std::string msg;
  if (!settle(ExportTop(sp, *sc.ft, *res, F, msg)))
    return false;
  {
    std::lock_guard<std::mutex> lock(mutex);
    message = std::move(msg);
  }
  publish();
  return true;
}

} // namespace GUI::Engine
