// fund — 源扫描: 静态档案 + 网格表 + 事件表登记进同一个 fund::Scan → 全 D 轴网格 (GridScan) + per-A 事件链 (EventScan); 实盘承接 fill_live
// 注意: 本文件依赖 NaN 语义, 必须在 CMake MATH_PRECISE 列表里 (-fno-fast-math).
#include "features/engine/fund/Data.hpp"

#include "data/engine/fund/Derive.hpp"

#include <bit>
#include <numeric>

namespace features::fund::detail {

namespace pq = base::parquet;

// ============================================================================
// vd 日 → D 轴 row (网格 / 事件同一入口)
//   Exact: 须是交易日 (网格);  Floor: 落到 ≤ 它的最近交易日 (事件)
//   再按 cutoff 平移 (row = idx − cutoff), 越界 / 缺失 → -1. 行按日成块, 只在换日时查一次.
// ============================================================================
enum class Align { Exact,
                   Floor };

class RowOf {
public:
  RowOf(const Axes &axes, Align align, int cutoff) : axes_(axes), align_(align), cutoff_(cutoff) {}
  int operator()(Ymd d) {
    if (d != last_) {
      last_ = d;
      row_ = resolve(d);
    }
    return row_;
  }

private:
  int resolve(Ymd d) const {
    if (d <= 0)
      return -1;
    const int i = align_ == Align::Exact ? axes_.exact(d) : axes_.upper(d) - 1; // 不晚于 d 的末个交易日 (事件 visible → 上一交易日)
    const int r = i - cutoff_;
    return (i >= 0 && r >= 0 && r < axes_.n_d()) ? r : -1;
  }
  const Axes &axes_;
  Align align_;
  int cutoff_;
  Ymd last_ = -1;
  int row_ = -1;
};

// 网格一行 (一个资产) forward fill: finite 记 last; NaN 用 last 填; +inf 保留标记
void row_ffill(float *row, int n_d) {
  float last = kNaNF;
  for (int d = 0; d < n_d; ++d) {
    const float v = row[d];
    if (std::isfinite(v))
      last = v;
    else if (std::isnan(v) && std::isfinite(last))
      row[d] = last;
  }
}

void GridScan::add(data::fund::Scan &scan, Data &D) {
  const Axes &axes = D.axes;
  D.f.alloc(axes.n_a, 0, axes.n_d(), kNaNF);
  D.u.alloc(axes.n_a, 0, axes.n_d(), std::uint8_t{0});
  const auto tables = grid_tables();
  parts.resize(tables.size());
  for (std::size_t t = 0; t < tables.size(); ++t) {
    std::vector<std::size_t> fs, us; // 本表的浮点 / 字节列
    std::vector<std::string> cols;
    const auto need = [&](std::string_view c) {
      if (!c.empty() && std::find(cols.begin(), cols.end(), c) == cols.end())
        cols.emplace_back(c);
    };
    for (std::size_t c = 0; c < kFCount; ++c)
      if (kGridCols[c].table == tables[t].first)
        fs.push_back(c), need(kGridCols[c].col);
    for (std::size_t c = 0; c < kUCount; ++c)
      if (kByteCols[c].table == tables[t].first)
        us.push_back(c), need(kByteCols[c].c0), need(kByteCols[c].c1);
    scan.add(parts[t], data::fund::spec(tables[t].first), std::move(cols), Sink{}, [&axes, &D, fs, us](const Rows &r, Sink &) {
      const auto col = [&](std::string_view c) { return c.empty() ? pq::Col{} : r.col(c); };
      const auto i32 = [](const pq::Col &c, std::int64_t i) { return c.valid() ? c.i32(i, 0) : 0; };
      std::vector<pq::Col> fc, c0, c1;
      for (const std::size_t c : fs)
        fc.push_back(col(kGridCols[c].col));
      for (const std::size_t c : us)
        c0.push_back(col(kByteCols[c].c0)), c1.push_back(col(kByteCols[c].c1));
      const std::size_t n_d = sz(axes.n_d());
      RowOf row0(axes, Align::Exact, 0), row1(axes, Align::Exact, -1);
      r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
        const int rows[2] = {row0(d), row1(d)}; // 下标 = −cutoff
        const std::size_t base = a * n_d;
        for (std::size_t k = 0; k < fs.size(); ++k)
          if (const GridCol &g = kGridCols[fs[k]]; rows[-g.cutoff] >= 0)
            D.f.g[fs[k]][base + sz(rows[-g.cutoff])] = clean_cell(g.clean, fc[k].f32(i));
        for (std::size_t k = 0; k < us.size(); ++k)
          if (const ByteCol &b = kByteCols[us[k]]; rows[-b.cutoff] >= 0)
            D.u.g[us[k]][base + sz(rows[-b.cutoff])] = b.of(i32(c0[k], i), i32(c1[k], i));
      });
    });
  }
}

void GridScan::finish(base::exec::ForkJoin &pool, Data &D) const {
  pool.rows(D.axes.n_a, [&](int a0, int a1, int) {
    for (std::size_t c = 0; c < kFCount; ++c)
      if (kGridCols[c].ffill)
        for (int a = a0; a < a1; ++a)
          row_ffill(D.f.row(c, a), D.f.n_g);
  });
}

// 实盘面板的盘前格 (build_live; ffill 之后): 各盘前表 (cutoff=0) 本地末日之后的行承接前一行 —— 前收 = 前一交易日收盘 (同行收盘口),
//   涨跌停随前收同比平移, 复权因子 / 股本 已由 ffill 照抄, ST / 停牌照抄; 无前一行 (行 0) 不补
void fill_live(base::exec::ForkJoin &pool, const data::fund::Catalog &cat, Data &D) {
  const auto from = [&](std::string_view t) { // 表 t 盘前格缺的首行
    return std::max(1, D.axes.lower(data::fund::covered(data::fund::spec(t), cat, true) + 1));
  };
  const int n_d = D.axes.n_d(), r_bar = from(kGridCols[f_pre_close].table), r_lim = from(kGridCols[f_lim_up].table), r_st = from(kByteCols[u_st].table);
  pool.rows(D.axes.n_a, [&](int a0, int a1, int) {
    for (int a = a0; a < a1; ++a) {
      const float *close = D.f.row(f_close, a);
      float *pre = D.f.row(f_pre_close, a), *up = D.f.row(f_lim_up, a), *dn = D.f.row(f_lim_dn, a);
      for (int r = r_bar; r < n_d; ++r)
        if (std::isfinite(close[r]))
          pre[r] = close[r];
      for (int r = r_lim; r < n_d; ++r) {
        const float k = pre[r] / pre[r - 1];
        up[r] = up[r - 1] * k, dn[r] = dn[r - 1] * k;
      }
      for (const std::size_t c : {u_st, u_susp}) {
        std::uint8_t *u = D.u.row(c, a);
        for (int r = r_st; r < n_d; ++r)
          u[r] = u[r - 1];
      }
    }
  });
}

// 命中 → per-A 事件链 (v 升序; 同 v 保持段序)
template <class Ev>
Chains<Ev> to_chains(const Hits<Ev> &h, int n_a) {
  Chains<Ev> c;
  c.off.assign(sz(n_a) + 1, 0);
  for (const Hit<Ev> &x : h.v)
    ++c.off[x.a + 1];
  std::partial_sum(c.off.begin(), c.off.end(), c.off.begin());
  c.ev.resize(h.v.size());
  std::vector<std::size_t> at(c.off.begin(), c.off.end() - 1);
  for (const Hit<Ev> &x : h.v)
    c.ev[at[x.a]++] = x.ev;
  for (int a = 0; a < n_a; ++a) {
    const std::span<Ev> s = c[a];
    std::stable_sort(s.begin(), s.end(), [](const Ev &x, const Ev &y) { return x.v < y.v; });
  }
  return c;
}

// 事件表一行 → fn(i, a, d, row): row = 公告日 Floor 到交易日后按 CUTOFF=-1 平移, 越界行跳过
template <class Fn>
void each_event(const Rows &r, const Axes &axes, Fn &&fn) {
  RowOf row_of(axes, Align::Floor, -1);
  r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
    if (const int row = row_of(d); row >= 0)
      fn(i, a, d, row);
  });
}

template <class Ev, class Fold>
void add_event(data::fund::Scan &scan, Part<Hits<Ev>> &out, EvTable t, std::vector<std::string> cols, Fold fold) {
  scan.add(out, data::fund::spec(kEventTables[t]), std::move(cols), Hits<Ev>{}, fold);
}

// 三表一行 → StmtEv: 直取项照列, 分项进槽后 compose 出合成项
template <std::size_t N>
void add_stmt(data::fund::Scan &scan, Part<Hits<StmtEv<N>>> &out, const Axes &axes, const StmtSrc<N> &src) {
  static constexpr std::uint32_t kUnset = 0x7FDEAD00u; // 未写项的 NaN 记号 (每项须恰被写一次)
  std::vector<std::size_t> direct;                     // 直取项 (源列非空)
  for (std::size_t k = 0; k < N; ++k)
    if (!src.cols[k].empty())
      direct.push_back(k);
  std::vector<std::string> cols{"report_date"};
  for (const std::size_t k : direct)
    cols.emplace_back(src.cols[k]);
  for (const PartCol &c : src.parts)
    cols.emplace_back(c.col);
  add_event(scan, out, src.t, std::move(cols), [&axes, src, direct](const Rows &r, Hits<StmtEv<N>> &h) {
    const pq::Col rd = r.col("report_date");
    std::vector<pq::Col> dc, pc;
    for (const std::size_t k : direct)
      dc.push_back(r.col(src.cols[k]));
    for (const PartCol &c : src.parts)
      pc.push_back(r.col(c.col));
    std::vector<float> pv(pc.size());
    each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd d, int row) {
      const Ymd p = report_period(rd, i, d);
      if (!p)
        return;
      StmtEv<N> ev;
      ev.v = row;
      ev.report_date = p;
      std::fill_n(ev.x, N, std::bit_cast<float>(kUnset));
      for (std::size_t j = 0; j < dc.size(); ++j)
        ev.x[direct[j]] = dc[j].f32(i);
      for (std::size_t j = 0; j < pc.size(); ++j)
        pv[j] = pc[j].f32(i);
      src.compose(pv.data(), ev.x);
      assert(std::none_of(ev.x, ev.x + N, [](float v) { return std::bit_cast<std::uint32_t>(v) == kUnset; }) && "三表取值表漏项");
      h.push({a, ev});
    });
  });
}

void EventScan::add(data::fund::Scan &scan, const Axes &axes) {
  // ---- ttm_shift (主记录 = 一次公告的最新报告期, 配同一公告里去年同期 (报告期 − 1 年) 的经营现金流 TTM) ----
  add_event(scan, ttm, e_ttm,
            {"report_date", "total_operating_revenue_ttm", "net_profit_to_parent_shareholders_ttm", "net_profit_ttm", "net_cffoa_ttm"},
            [&axes](const Rows &r, Hits<FinancialTtmEv> &h) {
              const pq::Col rd = r.col("report_date");
              const pq::Col rev = r.col("total_operating_revenue_ttm");
              const pq::Col np = r.col("net_profit_to_parent_shareholders_ttm");
              const pq::Col npa = r.col("net_profit_ttm");
              const pq::Col cf = r.col("net_cffoa_ttm");
              const Announces an(r, rd);
              std::unordered_map<std::int64_t, float> ly_cf;
              ly_cf.reserve(static_cast<std::size_t>(r.size()) / 32 + 1);
              r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
                const std::int64_t k = Announces::key(d, a);
                if (const Ymd p = report_period(rd, i, d); p && p == an.latest(k) - 10000)
                  ly_cf[k] = cf.f32(i);
              });
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd d, int row) {
                const std::int64_t k = Announces::key(d, a);
                const Ymd p = report_period(rd, i, d);
                if (!p || p != an.latest(k))
                  return;
                const auto it = ly_cf.find(k);
                h.push({a, {row, p, rev.f32(i), np.f32(i), npa.f32(i), cf.f32(i), it != ly_cf.end() ? it->second : kNaNF}});
              });
            });

  // ---- 三表 (全报告期入; 利润表 / 现金流量表为 YTD 链, 利润表年报行兼作会计年度表 / 预亏终止) ----
  add_stmt(scan, balance, axes, kBalance);
  add_stmt(scan, income, axes, kIncome);
  add_stmt(scan, cashflow, axes, kCashflow);

  // ---- notes_shift (主记录 = 一次公告的最新报告期 R: 非经常性损益 TTM / 单季 (_mrq); 配同一公告里 ≤ R 的最近年报的年度值 (_lf = 年初至今)) ----
  //   事件与 ttm_shift 一一对齐, 无附注数据的事件该列为 null: 丢弃, 否则顶掉同报告期的有效值
  add_event(scan, nonrecur, e_nonrecur,
            {"report_date", "nonrecurring_income_to_owner_ttm", "nonrecurring_income_to_owner_mrq", "nonrecurring_income_to_owner_lf"},
            [&axes](const Rows &r, Hits<NonrecurEv> &h) {
              const pq::Col rd = r.col("report_date");
              const pq::Col nr_ttm = r.col("nonrecurring_income_to_owner_ttm"), nr_q = r.col("nonrecurring_income_to_owner_mrq");
              const pq::Col nr_ytd = r.col("nonrecurring_income_to_owner_lf");
              const Announces an(r, rd);
              const auto ann_of = [](Ymd p) { return p % 10000 == 1231 ? p : (year_of(p) - 1) * 10000 + 1231; };
              std::unordered_map<std::int64_t, float> lyr;
              lyr.reserve(static_cast<std::size_t>(r.size()) / 32 + 1);
              r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
                const std::int64_t k = Announces::key(d, a);
                if (const Ymd p = report_period(rd, i, d); p && p == ann_of(an.latest(k)) && !nr_ytd.null(i))
                  lyr[k] = nr_ytd.f32(i);
              });
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd d, int row) {
                const std::int64_t k = Announces::key(d, a);
                const Ymd p = report_period(rd, i, d);
                if (!p || p != an.latest(k) || nr_ttm.null(i))
                  return;
                const auto it = lyr.find(k);
                h.push({a, {row, p, nr_ttm.f32(i), nr_q.null(i) ? kNaNF : nr_q.f32(i), it != lyr.end() ? it->second : kNaNF}});
              });
            });

  // ---- dividend (v ← publish_date = vd): 税前每股现金 + 每股送转 + 除权除息日 ----
  add_event(scan, dividend, e_dividend, {"report_date", "cash_before_tax", "bonus_rate", "conversed_rate", "ex_date"},
            [&axes](const Rows &r, Hits<DividendEv> &h) {
              const pq::Col rd = r.col("report_date"), cash = r.col("cash_before_tax");
              const pq::Col bonus = r.col("bonus_rate"), conv = r.col("conversed_rate"), ex = r.col("ex_date");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                const float b = first_finite(bonus.f32(i), 0.0f) + first_finite(conv.f32(i), 0.0f);
                h.push({a, {row, rd.yyyymmdd(i), cash.f32(i), b, ex.yyyymmdd(i)}});
              });
            });

  // ---- capital (v ← max(公告日, 变更日): 两者都到才可知且已生效) ----
  add_event(scan, capital, e_capital, {"change_date", "total_shares", "shares_a_total", "shares_b_total", "float_a", "rest_total"},
            [&axes](const Rows &r, Hits<CapitalEv> &h) {
              const pq::Col cd = r.col("change_date"), ts = r.col("total_shares");
              const pq::Col sa = r.col("shares_a_total"), sb = r.col("shares_b_total");
              const pq::Col fa = r.col("float_a"), rest = r.col("rest_total");
              RowOf row_of(axes, Align::Floor, -1);
              r.each([&](std::int64_t i, std::uint32_t a, Ymd d) {
                const float f = ts.f32(i) - sa.f32(i) - first_finite(sb.f32(i), 0.0f);
                if (const int row = row_of(std::max(d, cd.yyyymmdd(i))); row >= 0)
                  h.push({a, {row, std::isfinite(f) ? std::max(f, 0.0f) : kNaNF, ts.f32(i), fa.f32(i), rest.f32(i)}});
              });
            });

  // ---- forecast (Tushare; vd = ann_date, 键 = ts_code, "YYYYMMDD" string 列): 全部预告, 年报首亏 / 续亏另标 loss ----
  add_event(scan, forecast, e_forecast, {"end_date", "type", "p_change_min", "p_change_max", "net_profit_min", "net_profit_max", "last_parent_net"},
            [&axes](const Rows &r, Hits<ForecastEv> &h) {
              const pq::Col ed = r.col("end_date"), type = r.col("type");
              const pq::Col lo = r.col("p_change_min"), hi = r.col("p_change_max");
              const pq::Col np_lo = r.col("net_profit_min"), np_hi = r.col("net_profit_max");
              const pq::Col lpn = r.col("last_parent_net");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                const std::string_view t = type.str(i);
                if (t.empty())
                  return;
                const float l = lo.f32(i), u = hi.f32(i);
                const float yoy = 0.005f * (first_finite(l, u) + first_finite(u, l)); // 上下限中值, % → ratio; 缺一取另一
                const float nl = np_lo.f32(i), nu = np_hi.f32(i);
                const float np = 5e3f * (first_finite(nl, nu) + first_finite(nu, nl)); // 上下限中值, 万元 → 元; 缺一取另一
                h.push({a, {row, ed.yyyymmdd(i), dir_of(t), t == "首亏" || t == "续亏", yoy, np, lpn.f32(i)}});
              });
            });

  // ---- express (Tushare; vd = ann_date, 键 = ts_code): 归母净利同比 = (本期 − 快报所列去年同期) / |去年同期|, 归母净利 [元], 摊薄 ROE [%] ----
  add_event(scan, express, e_express, {"n_income", "yoy_net_profit", "diluted_roe"},
            [&axes](const Rows &r, Hits<ExpressEv> &h) {
              const pq::Col np = r.col("n_income"), ly = r.col("yoy_net_profit"), roe = r.col("diluted_roe");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                const float n = np.f32(i), l = ly.f32(i);
                h.push({a, {row, l != 0.0f ? (n - l) / std::fabs(l) : kNaNF, n, roe.f32(i)}});
              });
            });

  // ---- disclosure (Tushare; vd = ann_date, 键 = ts_code, "YYYYMMDD" string 列): 报告期 → 预约披露日 ----
  add_event(scan, disclosure, e_disclosure, {"end_date", "pre_date"},
            [&axes](const Rows &r, Hits<DisclosureEv> &h) {
              const pq::Col ed = r.col("end_date"), pd = r.col("pre_date");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                if (const Ymd end = ed.yyyymmdd(i), pre = pd.yyyymmdd(i); end > 0 && pre > 0)
                  h.push({a, {row, end, pre}});
              });
            });

  // ---- industry component / change (sw2021 一级) ----
  add_event(scan, ind_comp, e_ind_comp, {"industry", "industry_level1_name"},
            [&axes](const Rows &r, Hits<IndustryEv> &h) {
              const pq::Col ind = r.col("industry"), l1 = r.col("industry_level1_name");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                if (ind.str(i) == data::fund::kSw2021)
                  h.push({a, {row, data::fund::sw2021_l1_name_to_id(l1.str(i))}});
              });
            });
  add_event(scan, ind_change, e_ind_change, {"industry", "industry_level", "change_flag", "industry_name"},
            [&axes](const Rows &r, Hits<IndustryEv> &h) {
              const pq::Col ind = r.col("industry"), level = r.col("industry_level");
              const pq::Col flag = r.col("change_flag"), name = r.col("industry_name");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                if (data::fund::sw2021_l1_enter(ind.str(i), level.i32(i, 0), flag.i32(i, -1)))
                  h.push({a, {row, data::fund::sw2021_l1_name_to_id(name.str(i))}});
              });
            });

  // ---- shareholder (v ← publish_date): 截止日 → 总户数 ----
  add_event(scan, holder, e_holder, {"end_date", "total_shareholder"},
            [&axes](const Rows &r, Hits<HolderEv> &h) {
              const pq::Col ed = r.col("end_date"), n = r.col("total_shareholder");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                if (const Ymd end = ed.yyyymmdd(i); end > 0 && pos(n.f32(i)) > 0.0f)
                  h.push({a, {row, end, n.f32(i)}});
              });
            });

  // ---- dragon_list (v ← date: T 盘后公布): 比率列为 %, 转 ratio ----
  add_event(scan, lhb, e_lhb, {"net_buy_ratio", "deal_amount_ratio"},
            [&axes](const Rows &r, Hits<LhbEv> &h) {
              const pq::Col net = r.col("net_buy_ratio"), deal = r.col("deal_amount_ratio");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                h.push({a, {row, 0.01f * net.f32(i), 0.01f * deal.f32(i)}});
              });
            });

  // ---- allotment (v ← publish_date): 每股配股比例 + 除权日 ----
  add_event(scan, allot, e_allot, {"allotment_rate", "exright_date"},
            [&axes](const Rows &r, Hits<AllotEv> &h) {
              const pq::Col rate = r.col("allotment_rate"), ex = r.col("exright_date");
              each_event(r, axes, [&](std::int64_t i, std::uint32_t a, Ymd, int row) {
                h.push({a, {row, rate.f32(i), ex.yyyymmdd(i)}});
              });
            });
}

// 各表互不相干: 一表一任务并行成链
Events EventScan::finish(base::exec::ForkJoin &pool, int n_a) && {
  Events e;
  Hits<IndustryEv> ind = std::move(ind_comp).take();
  ind.merge(std::move(ind_change).take());
  const std::function<void()> jobs[] = {
      [&] { e.ttm = to_chains(std::move(ttm).take(), n_a); },
      [&] { e.balance = to_chains(std::move(balance).take(), n_a); },
      [&] { e.income = to_chains(std::move(income).take(), n_a); },
      [&] { e.cashflow = to_chains(std::move(cashflow).take(), n_a); },
      [&] { e.nonrecur = to_chains(std::move(nonrecur).take(), n_a); },
      [&] { e.dividend = to_chains(std::move(dividend).take(), n_a); },
      [&] { e.capital = to_chains(std::move(capital).take(), n_a); },
      [&] { e.forecast = to_chains(std::move(forecast).take(), n_a); },
      [&] { e.disclosure = to_chains(std::move(disclosure).take(), n_a); },
      [&] { e.industry = to_chains(ind, n_a); },
      [&] { e.holder = to_chains(std::move(holder).take(), n_a); },
      [&] { e.lhb = to_chains(std::move(lhb).take(), n_a); },
      [&] { e.express = to_chains(std::move(express).take(), n_a); },
      [&] { e.allot = to_chains(std::move(allot).take(), n_a); },
  };
  pool.tasks(static_cast<int>(std::size(jobs)), [&](int i, int) { jobs[i](); });
  return e;
}

} // namespace features::fund::detail
