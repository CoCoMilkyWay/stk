// view_stock — 看个股: code / date / from / to / factor / exprs / rows → 一天 (当日 · 火花线 · 分段 · 逐行) / 多日 (火花线 · 逐日) → 版式; 展示的图见 ui/view_stock/ViewStock.cpp
#include "gui/task_agent/tools/view_stock/ViewStock.hpp"
#include "gui/task_agent/Config.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/Stream.hpp"

namespace GUI::Agent {

using namespace look;
using json = nlohmann::ordered_json;

namespace {

constexpr const char *kFacTail = "分位越高 / 组号越大 = 预期收益越高";

// 序列的 [最低, 最高]
std::pair<double, double> range_of(const std::vector<double> &v) {
  double lo = INFINITY, hi = -INFINITY;
  for (const double x : v)
    if (std::isfinite(x))
      lo = std::min(lo, x), hi = std::max(hi, x);
  return {lo, hi};
}
// 火花线表的一行: 线 | 字符线 | [最低, 最高]
std::vector<Cell> spark_row(const std::string &name, const std::vector<double> &v, std::string (*f)(double)) {
  const auto [lo, hi] = range_of(v);
  if (!(lo <= hi))
    return {name, "— (无值)", "—"};
  return {name, text::bars(v), "[" + f(lo) + ", " + f(hi) + "]"};
}
std::string p1(double x) { return fmt("%.1f", x); }
std::string p2(double x) { return text::f2(x); }
std::string rk0(double x) { return fmt("%.0f", x * 100.0); }
std::string vol_wan(double x) { return fmt("%.1f万", x / 1e4); }
std::string pct0(double x) { return text::chg1(x); }

std::string tensor_head(int days, int seg, const ViewEnv &env, const std::string &day_line, const std::string &row_tail, const std::string &who) {
  const int cells = days * seg;
  return "评估张量: 日 " + std::to_string(days) + " × 行 " + std::to_string(seg) + " × 只 1 = " + text::thou(cells) + " 格";
}
std::string rows_line(int seg, const ViewEnv &env) {
  return seg == 1 ? env.level + " 层, 每天 1 行 (收盘)" : env.level + " 层, 竞价 " + std::to_string(env.open) + " + 连续 " + std::to_string(seg - env.open);
}

void expr_part(Page &pg, bool has_fac, const FactorSpec &fac, const std::vector<FeatSpec> &feats) {
  if (!has_fac && feats.empty())
    return;
  std::vector<Item> v;
  if (has_fac)
    v.emplace_back(factor_line(fac, kFacTail));
  for (size_t i = 0; i < feats.size(); ++i) {
    const FeatSpec &f = feats[i];
    v.emplace_back("E" + str(i + 1) + " `" + f.raw + "`" + (!f.err.empty() ? " (没算成: " + f.err + ")" : f.e.nodes.size() == 1 ? " (叶)"
                                                                                                                                : " (子式)"));
  }
  pg.h3("表达式").bullets(std::move(v));
}

// 一天: 那一天逐行
ToolOut one_day(const Call &c, Bay &bay) {
  const ViewEnv &env = bay.env;
  Engine::FactorFlow &F = bay.flow;
  const int seg = env.fsc.ft->seg;
  if (seg == 1)
    return Fail("date: 日层每天只有一行, 不给 date (看多日)", "日层不看一天");
  std::string err, code;
  uint32_t asset_id = 0;
  if (!resolve_code(c.str("code"), env, code, asset_id, err))
    return Fail(err, "code " + c.str("code") + " 不在池轴里");
  if (!date_arg_ok(c, "date", err))
    return Fail(err, "date 写法不对");
  int rk0_ = 0, rk1_ = 0;
  if (!c.str("rows").empty() && !rows_in("rows", c.str("rows"), env.clock, kStockRows, rk0_, rk1_, err))
    return Fail(err, "rows 不成");
  FactorSpec fac;
  const bool has_fac = !c.str("factor").empty();
  if (has_fac && !resolve_factor(c.str("factor"), env, fac, err))
    return Fail(err, fac.why);
  std::vector<FeatSpec> feats;
  resolve_feats(c.strs("exprs"), env, feats);

  int target_d = -1;
  const size_t S = static_cast<size_t>(seg);
  std::vector<double> close(S, kNaN), high(S, kNaN), low(S, kNaN), vol(S, kNaN), amt(S, kNaN), ex(S, kNaN), rank(S, kNaN);
  std::vector<int> grp(S, -1);
  std::vector<std::vector<double>> fv(feats.size(), std::vector<double>(S, kNaN));
  double pre = kNaN, lim_up = kNaN, lim_dn = kNaN;
  int in = 0;
  std::vector<misc::Ymd> dates;
  Engine::Job job;
  StreamCfg cfg{.fac = has_fac ? &fac : nullptr, .feats = &feats, .bars = kAllBars};
  const Engine::Rc rc = run_stream(
      env, F, cfg, dates, job, err,
      [&](const std::vector<misc::Ymd> &ds, size_t &lo, size_t &hi, std::string &why) {
        target_d = day_index(ds, c.str("date"), why);
        if (target_d < 0) {
          why = "date: " + c.str("date") + " 不是评估期 (" + misc::dash(ds.front()) + " ~ " + misc::dash(ds.back()) + ") 里的交易日";
          return false;
        }
        lo = static_cast<size_t>(target_d), hi = lo + 1;
        return true;
      },
      [&](const ChunkView &cv) {
        const int u0 = target_d * seg;
        if (u0 < cv.u0 || u0 >= cv.u0 + (cv.t_hi - cv.t_lo))
          return;
        const int a = static_cast<int>(job.dm.rs.axis.sub_of(asset_id)), A = cv.blk.y.sh.A, t0 = cv.t_lo + (u0 - cv.u0);
        const Px px(cv.blk, cv.bm, cfg.bars, env.open);
        const Engine::LabelPlanes &lb = *cv.blk.y.labels[0];
        pre = px.pre(t0, a), lim_up = px(LimUp, t0, a), lim_dn = px(LimDn, t0, a);
        for (int k = 0; k < seg; ++k) {
          const int t = t0 + k;
          const size_t q = static_cast<size_t>(k), ck = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
          close[q] = px(Close, t, a), high[q] = px(High, t, a), low[q] = px(Low, t, a), vol[q] = px(Volume, t, a), amt[q] = px(Amount, t, a);
          if (!px.traded(t, a))
            high[q] = low[q] = kNaN;
          in += cv.blk.y.gate[ck];
          ex[q] = lb.m[ck] && opens(u0 + k, env) ? static_cast<double>(h2f(lb.lv[ck])) - mkt_of(cv, t) : kNaN;
          if (has_fac)
            rank[q] = rank_of_r16(cv.rx[ck]), grp[q] = grp_of_r16(cv.rx[ck]);
          for (size_t i = 0; i < feats.size(); ++i)
            if (cv.feat_pl[i] && cv.feat_pl[i]->m[ck])
              fv[i][q] = cv.feat_pl[i]->v[ck];
        }
      });
  if (rc != Engine::Rc::Ok)
    return Fail(err, text::head(err, 40));

  auto res = std::make_shared<StockRes>();
  StockRes &R = *res;
  const std::string date = misc::dash(dates[static_cast<size_t>(target_d)]);
  int first = -1;
  double hi = -INFINITY, lo = INFINITY, last = kNaN, vsum = 0.0, asum = 0.0;
  for (int k = 0; k < seg; ++k) {
    const size_t q = static_cast<size_t>(k);
    if (std::isfinite(high[q]))
      hi = std::max(hi, high[q]), lo = std::min(lo, low[q]), first = first < 0 ? k : first;
    vsum += std::isfinite(vol[q]) ? vol[q] : 0.0, asum += std::isfinite(amt[q]) ? amt[q] : 0.0;
    last = std::isfinite(close[q]) ? close[q] : last;
  }
  const auto vs = [&](double x) { return text::f2(x) + " (" + text::chg1(x / pre - 1.0) + ")"; };
  R.pg.lines({tensor_head(1, seg, env, "", "", code), "- 日 1: " + date, "- 行 " + std::to_string(seg) + ": " + rows_line(seg, env),
              "- 只 1: " + code + "; 当日在池 " + std::to_string(in) + " / " + std::to_string(seg) + " 行"});
  expr_part(R.pg, has_fac, fac, feats);
  R.pg.h3("走势").h4("当日").bullets({"口径: 涨跌对昨收; 开 = 首个有成交行的收盘"});
  R.pg.table({{"昨收", "开", "高", "低", "收", "涨停 / 跌停", "成交额 万", "在池行"},
              {{text::f2(pre), first < 0 ? std::string("当日无成交") : vs(close[static_cast<size_t>(first)]) + (first < env.open ? " @竞价" : " @" + env.clock[static_cast<size_t>(first)]),
                first < 0 ? "—" : vs(hi), first < 0 ? "—" : vs(lo), first < 0 ? "—" : vs(last), text::f2(lim_up) + " / " + text::f2(lim_dn), text::thou(asum / 1e4),
                std::to_string(in) + " / " + std::to_string(seg)}}});
  Tab sp{{"线", "火花线", "[最低, 最高]"}, {spark_row("收盘价", close, p1), spark_row("成交量", vol, vol_wan)}};
  if (has_fac)
    sp.rows.push_back(spark_row("因子分位", rank, rk0));
  for (size_t i = 0; i < fv.size(); ++i)
    sp.rows.push_back(spark_row("E" + str(i + 1), fv[i], p2));
  R.pg.h4("火花线").bullets({"口径: 竞价行 → 收盘行, 每行一字"}).table(std::move(sp)).plot(0);

  Tab pt{{"时段", "涨跌", "段内高", "段内低", "量占比"}, {}};
  if (has_fac)
    pt.head.insert(pt.head.end(), {"因子分位", "多 / 空行"});
  pt.head.push_back("持有期超额 bp");
  for (size_t i = 0; i < feats.size(); ++i)
    pt.head.push_back("E" + str(i + 1) + " 段末");
  for (const Slot &p : parts_of(seg, env.open, env.clock)) {
    double ph = -INFINITY, pl = INFINITY, pv = 0.0;
    std::vector<double> prk;
    int up = 0, dn = 0;
    for (int k = p.k0; k < p.k1; ++k) {
      const size_t q = static_cast<size_t>(k);
      if (std::isfinite(high[q]))
        ph = std::max(ph, high[q]), pl = std::min(pl, low[q]);
      pv += std::isfinite(vol[q]) ? vol[q] : 0.0;
      prk.push_back(rank[q]), up += grp[q] == kG20, dn += grp[q] == kG1;
    }
    const double from = p.k0 == 0 ? pre : close[static_cast<size_t>(p.k0 - 1)], end = close[static_cast<size_t>(p.k1 - 1)];
    const bool call = p.k0 == 0 && env.open > 0;
    std::vector<Cell> row{p.name, Cell(text::chg1(end / from - 1.0), end / from - 1.0), call ? Cell("—") : Cell(text::chg1(ph / from - 1.0), ph / from - 1.0),
                          call ? Cell("—") : Cell(text::chg1(pl / from - 1.0), pl / from - 1.0), vsum > 0.0 ? text::pct(pv / vsum) : "—"};
    if (has_fac)
      row.emplace_back(rk(mean_of(prk))), row.emplace_back(std::to_string(up) + " / " + std::to_string(dn));
    const double e = ex[static_cast<size_t>(p.k1 - 1)];
    row.emplace_back(text::bp1(e), e);
    for (const std::vector<double> &f : fv)
      row.emplace_back(text::f2(f[static_cast<size_t>(p.k1 - 1)]));
    pt.rows.push_back(std::move(row));
  }
  R.pg.h4("分段")
      .bullets({std::string("口径: 竞价段 + 每段约 30 分钟; 涨跌 = 段末对段首, 段内高 / 低 = 对段首; 量占比 = 段内量 / 全天") + (has_fac ? "; 多 / 空行 = 段内落在 G20 / G1 的行数" : "") +
                "; 持有期超额 = 段末行开仓到平仓的收益 − 同期池内均值"})
      .table(std::move(pt));
  if (!c.str("rows").empty()) {
    Tab rt{{"行末", "收", "涨跌", "当日", "量", "额 万"}, {}};
    if (has_fac)
      rt.head.insert(rt.head.end(), {"因子分位", "组"});
    rt.head.push_back("持有期超额 bp");
    for (size_t i = 0; i < feats.size(); ++i)
      rt.head.push_back("E" + str(i + 1));
    for (int k = rk0_; k < rk1_; ++k) {
      const size_t q = static_cast<size_t>(k);
      const double prev = k == 0 ? pre : close[q - 1];
      std::vector<Cell> row{env.clock[q], text::f2(close[q]), Cell(text::chg1(close[q] / prev - 1.0), close[q] / prev - 1.0), Cell(text::chg1(close[q] / pre - 1.0), close[q] / pre - 1.0),
                            std::isfinite(vol[q]) ? fmt("%.0f", vol[q]) : "—", std::isfinite(amt[q]) ? text::thou(amt[q] / 1e4) : "—"};
      if (has_fac)
        row.emplace_back(rk(rank[q])), row.emplace_back(grp[q] < 0 ? "—" : gname(grp[q]));
      row.emplace_back(text::bp1(ex[q]), ex[q]);
      for (const std::vector<double> &f : fv)
        row.emplace_back(text::f2(f[q]));
      rt.rows.push_back(std::move(row));
    }
    R.pg.h4("逐行").bullets({"口径: 时段 " + c.str("rows") + " 的各行 (行末时刻); 涨跌对上一行收盘, 当日对昨收; 额 万元"}).table(std::move(rt));
  }
  R.day = true, R.ticks = env.clock, R.close = close, R.high = high, R.low = low, R.vol = vol, R.fv = fv;
  if (has_fac)
    R.rank = rank;
  const bool near_dn = std::isfinite(lim_dn) && lo <= lim_dn * 1.005, near_up = std::isfinite(lim_up) && hi >= lim_up * 0.995;
  R.fold_lines.push_back(first < 0 ? std::string("当日: 无成交")
                                   : "当日: 收 " + vs(last) + " · 高 " + vs(hi).substr(0, vs(hi).size() - 1) + (near_up ? ", 近涨停)" : ")") + " · 低 " +
                                         vs(lo).substr(0, vs(lo).size() - 1) + (near_dn ? ", 近跌停)" : ")") + " · 成交额 " + text::thou(asum / 1e4) + " 万");
  if (has_fac) {
    const auto [a, b] = range_of(rank);
    const auto [e0, e1] = range_of(ex);
    int n20 = 0, n1 = 0;
    for (const int g : grp)
      n20 += g == kG20, n1 += g == kG1;
    R.fold_lines.push_back("因子: 分位 " + rk(a) + "~" + rk(b) + " · 落 G20 " + std::to_string(n20) + " 行 / G1 " + std::to_string(n1) + " 行 · 持有期超额 " + text::bp1(e0) + " ~ " + text::bp1(e1) + "bp");
  }
  R.gist = code + " · " + date + " · " + (first < 0 ? std::string("当日无成交") : "收 " + vs(last));
  return Done(std::move(res));
}

// 多日: 连续多日的日级走势
ToolOut many_days(const Call &c, Bay &bay) {
  const ViewEnv &env = bay.env;
  Engine::FactorFlow &F = bay.flow;
  std::string err, code;
  uint32_t asset_id = 0;
  if (!resolve_code(c.str("code"), env, code, asset_id, err))
    return Fail(err, "code " + c.str("code") + " 不在池轴里");
  if (!date_arg_ok(c, "from", err) || !date_arg_ok(c, "to", err))
    return Fail(err, "日期写法不对");
  FactorSpec fac;
  const bool has_fac = !c.str("factor").empty();
  if (has_fac && !resolve_factor(c.str("factor"), env, fac, err))
    return Fail(err, fac.why);
  std::vector<FeatSpec> feats;
  resolve_feats(c.strs("exprs"), env, feats);

  const int seg = env.fsc.ft->seg;
  int d0 = 0, d1 = 0, n_days = 0;
  struct DayRec {
    double close = kNaN, chg = kNaN, amp = kNaN, ex = kNaN, rank = kNaN, rank_close = kNaN, amt = 0.0;
    int in = 0, up = 0, dn = 0;
    std::vector<double> fv;
  };
  std::vector<DayRec> recs;
  std::vector<misc::Ymd> dates;
  Engine::Job job;
  StreamCfg cfg{.fac = has_fac ? &fac : nullptr, .feats = &feats, .bars = bit(Close) | bit(High) | bit(Low) | bit(Volume) | bit(Amount) | bit(PreClose), .extra = {.front = seg == 1 ? 1 : 0}};
  const Engine::Rc rc = run_stream(
      env, F, cfg, dates, job, err,
      [&](const std::vector<misc::Ymd> &ds, size_t &lo, size_t &hi, std::string &why) {
        const int D = static_cast<int>(ds.size());
        d1 = c.str("to").empty() ? D - 1 : day_index(ds, c.str("to"), why);
        if (d1 < 0) {
          why = "to: " + c.str("to") + " 不是评估期里的交易日";
          return false;
        }
        d0 = c.str("from").empty() ? std::max(0, d1 - 19) : day_index(ds, c.str("from"), why);
        if (d0 < 0) {
          why = "from: " + c.str("from") + " 不是评估期里的交易日";
          return false;
        }
        if (d0 > d1 || d1 - d0 + 1 > kStockDays) {
          why = "from / to: 须先后有序且至多 " + std::to_string(kStockDays) + " 个交易日 (这里是 " + std::to_string(d1 - d0 + 1) + " 个)";
          return false;
        }
        n_days = d1 - d0 + 1;
        recs.resize(static_cast<size_t>(n_days));
        lo = static_cast<size_t>(d0), hi = static_cast<size_t>(d1 + 1);
        return true;
      },
      [&](const ChunkView &cv) {
        const int a = static_cast<int>(job.dm.rs.axis.sub_of(asset_id)), A = cv.blk.y.sh.A, days_stat = (cv.t_hi - cv.t_lo) / seg, chunk_d0 = cv.u0 / seg;
        const Px px(cv.blk, cv.bm, cfg.bars, env.open);
        const Engine::LabelPlanes &lb = *cv.blk.y.labels[0];
        for (int cd = 0; cd < days_stat; ++cd) {
          const int d = chunk_d0 + cd;
          if (d < d0 || d > d1)
            continue;
          const int t0 = cv.t_lo + cd * seg, tl = t0 + seg - 1;
          DayRec &rec = recs[static_cast<size_t>(d - d0)];
          double hi = -INFINITY, lo = INFINITY;
          std::vector<double> rks;
          for (int t = t0; t <= tl; ++t) {
            const size_t ck = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
            if (px.traded(t, a))
              hi = std::fmax(hi, px(High, t, a)), lo = std::fmin(lo, px(Low, t, a));
            if (const double v = px(Amount, t, a); std::isfinite(v))
              rec.amt += v;
            if (const double x = px(Close, t, a); std::isfinite(x))
              rec.close = x;
            rec.in += cv.blk.y.gate[ck];
            if (has_fac) {
              rks.push_back(rank_of_r16(cv.rx[ck]));
              const int g = grp_of_r16(cv.rx[ck]);
              rec.up += g == kG20, rec.dn += g == kG1;
            }
          }
          const double pre = px.pre(t0, a);
          rec.chg = rec.close / pre - 1.0, rec.amp = hi > lo ? (hi - lo) / pre : kNaN;
          const size_t kl = static_cast<size_t>(tl) * static_cast<size_t>(A) + static_cast<size_t>(a);
          rec.ex = lb.m[kl] && opens(d * seg + seg - 1, env) ? static_cast<double>(h2f(lb.lv[kl])) - mkt_of(cv, tl) : kNaN;
          if (has_fac)
            rec.rank = mean_of(rks), rec.rank_close = rank_of_r16(cv.rx[kl]);
          for (size_t j = 0; j < feats.size(); ++j)
            rec.fv.push_back(cv.feat_pl[j] && cv.feat_pl[j]->m[kl] ? static_cast<double>(cv.feat_pl[j]->v[kl]) : kNaN);
        }
      });
  if (rc != Engine::Rc::Ok)
    return Fail(err, text::head(err, 40));

  auto res = std::make_shared<StockRes>();
  StockRes &R = *res;
  R.day = false;
  const std::string a0 = misc::dash(dates[static_cast<size_t>(d0)]), a1 = misc::dash(dates[static_cast<size_t>(d1)]);
  int in_days = 0;
  std::vector<double> sc, sg, sf;
  std::vector<std::vector<double>> se(feats.size());
  for (int i = 0; i < n_days; ++i) {
    const DayRec &r = recs[static_cast<size_t>(i)];
    in_days += r.in > 0;
    sc.push_back(r.close), sg.push_back(r.chg), sf.push_back(r.rank);
    R.ticks.push_back(misc::dash(dates[static_cast<size_t>(d0 + i)]).substr(5));
    for (size_t j = 0; j < feats.size(); ++j)
      se[j].push_back(j < r.fv.size() ? r.fv[j] : kNaN);
  }
  R.pg.lines({tensor_head(n_days, seg, env, "", "", code), "- 日 " + std::to_string(n_days) + ": " + a0 + " ~ " + a1, "- 行 " + std::to_string(seg) + ": " + rows_line(seg, env) + "; 下面按日汇总",
              "- 只 1: " + code + "; " + (in_days == n_days ? std::to_string(n_days) + " 日都在池" : "在池 " + std::to_string(in_days) + " / " + std::to_string(n_days) + " 日")});
  expr_part(R.pg, has_fac, fac, feats);
  Tab sp{{"线", "火花线", "[最低, 最高]"}, {spark_row("收盘价", sc, p1), spark_row("当日涨跌", sg, pct0)}};
  if (has_fac)
    sp.rows.push_back(spark_row("因子日均分位", sf, rk0));
  for (size_t j = 0; j < se.size(); ++j)
    sp.rows.push_back(spark_row("E" + str(j + 1) + " 收盘值", se[j], p2));
  R.pg.h3("走势").h4("火花线").bullets({"口径: 每日一字"}).table(std::move(sp)).plot(0);
  Tab t{{"日期", "涨跌", "振幅", "成交额 万", "在池行"}, {}};
  if (has_fac)
    t.head.insert(t.head.end(), {"因子日均分位", "收盘分位", "多 / 空行"});
  t.head.push_back("收盘开仓超额 bp");
  for (size_t j = 0; j < feats.size(); ++j)
    t.head.push_back("E" + str(j + 1) + " 收盘");
  for (int i = 0; i < n_days; ++i) {
    const DayRec &r = recs[static_cast<size_t>(i)];
    std::vector<Cell> row{misc::dash(dates[static_cast<size_t>(d0 + i)]), Cell(text::chg1(r.chg), r.chg), text::chg1(r.amp).substr(1), text::thou(r.amt / 1e4),
                          std::to_string(r.in) + " / " + std::to_string(seg)};
    if (has_fac)
      row.emplace_back(rk(r.rank)), row.emplace_back(rk(r.rank_close)), row.emplace_back(std::to_string(r.up) + " / " + std::to_string(r.dn));
    row.emplace_back(text::bp1(r.ex), r.ex);
    for (const std::vector<double> &f : se)
      row.emplace_back(text::f2(f[static_cast<size_t>(i)]));
    t.rows.push_back(std::move(row));
  }
  R.pg.h4("逐日")
      .bullets({std::string("口径: 涨跌对昨收, 振幅 = (高 − 低) / 昨收") + (has_fac ? "; 多 / 空行 = 当日落在 G20 / G1 的行数" : "") + "; 收盘开仓超额 = 收盘行开仓到平仓的收益 − 同期池内均值"})
      .table(std::move(t));
  R.close = sc, R.fv = se;
  if (has_fac)
    R.rank = sf;
  std::string f1 = "收盘 " + p1(sc.front()) + " → " + p1(sc.back());
  if (has_fac) {
    int n20 = 0;
    for (const DayRec &r : recs)
      n20 += r.up;
    f1 += " · 因子日均分位 " + rk(sf.front()) + " → " + rk(sf.back()) + " · 落 G20 共 " + std::to_string(n20) + " 行";
  }
  Mean exm;
  for (const DayRec &r : recs)
    exm.add(r.ex);
  R.fold_lines = {f1 + " · 收盘开仓超额均值 " + text::bp1(exm.mean()) + "bp"};
  R.gist = code + " · " + a0 + " ~ " + a1 + " · 收 " + p1(sc.front()) + " → " + p1(sc.back());
  return Done(std::move(res));
}

} // namespace

std::string StockRes::fold(const Call &c) const {
  std::string s = HeadOf(c);
  for (const std::string &l : fold_lines)
    s += "\n- " + l;
  return s;
}

ToolOut ViewStock(const Call &c, Bay &bay) {
  if (c.str("date").empty())
    return c.str("rows").empty() ? many_days(c, bay) : Fail("rows: 只在给了 date 时用 (看那一天的逐行)", "rows 只在一天模式用");
  return c.str("from").empty() && c.str("to").empty() ? one_day(c, bay) : Fail("date: 给了 date 看那一天, 不给 from / to (看多日不给 date)", "date 与 from / to 不同给");
}

std::string HeadViewStock(const Call &c) {
  if (!c.str("date").empty())
    return "view_stock 一天 " + c.pairs({"exprs", "rows"});
  std::string s = "view_stock 多日 code=" + c.str("code");
  if (!c.str("from").empty() || !c.str("to").empty())
    s += ", " + (c.str("from").empty() ? "…" : c.str("from")) + " ~ " + (c.str("to").empty() ? "…" : c.str("to"));
  return s + (c.str("factor").empty() ? "" : ", factor=" + c.str("factor"));
}

Draw SampleStockDay(Feed &p) {
  const Spot s = p.spot(false);
  json j = {{"code", s.code}, {"date", s.day}, {"factor", p.factor()}, {"exprs", p.leaves(1)}};
  if (p.ctx.seg > 1)
    j["rows"] = p.tod(4, s.clock);
  return {.tool = Tool::ViewStock, .args = std::move(j)};
}

Draw SampleStockDays(Feed &p) {
  const auto [a, b] = p.span(8, 12);
  return {.tool = Tool::ViewStock, .args = {{"code", p.code()}, {"from", a}, {"to", b}, {"factor", p.factor()}}};
}

Draw SampleStockFail(Feed &p) { return {.tool = Tool::ViewStock, .args = {{"code", "000000.SZ"}, {"date", p.day()}}}; }

} // namespace GUI::Agent
