// view_stock — 看个股: 输入 code / date / from / to / factor / exprs / rows → 给 date: StockDayRes (当日概况 + 逐行序列 + 分段表 + 逐行表); 不给: StockDaysRes (逐日一行 + 日级火花线) → 原文; 展示见 ui/look/ViewStock.cpp
#include "gui/task_agent/Config.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/look/Kernel.hpp"

namespace GUI::Agent {

using namespace look;
using json = nlohmann::ordered_json;

std::string StockDayRes::headline() const { return code + " · " + date + " · " + level + " (每天 " + std::to_string(seg) + " 行)"; }

std::vector<Sec> StockDayRes::secs() const {
  std::vector<Sec> out;
  Sec &x = out.emplace_back();
  const std::string open_str = first < 0 ? "当日无成交"
                                         : "首个有成交行 (" + clock[static_cast<size_t>(first)] + ") 收 " + num(close[static_cast<size_t>(first)]) + " (" +
                                               chg(close[static_cast<size_t>(first)] / pre - 1.0) + ")";
  x.lines = {"昨收 " + num(pre) + " · " + open_str + " · 高 " + num(hi) + " (" + chg(hi / pre - 1.0) + ") · 低 " + num(lo) + " (" + chg(lo / pre - 1.0) + ") · 收 " + num(last) +
                 " (" + chg(last / pre - 1.0) + ")",
             "涨停 " + num(lim_up) + " / 跌停 " + num(lim_dn) + " · 成交额 " + wan(amt_sum, amt_n) + " 万 · 在池 " + std::to_string(in) + " / " + std::to_string(seg) + " 行"};
  x.lines.insert(x.lines.end(), exprs.begin(), exprs.end());
  x.sparks = {"收盘价 " + spark(close), "成交量 " + spark(vol)};
  if (has_fac)
    x.sparks.push_back("因子 `" + fac + "` 分位 " + spark(rank, rk));
  for (size_t i = 0; i < fv.size(); ++i)
    x.sparks.push_back("E" + str(i + 1) + " " + spark(fv[i]));
  x.plot = 0;

  Sec &p = out.emplace_back();
  p.title = "分段";
  p.tab.head = {"时段", "涨跌", "段内高", "段内低", "量占比"};
  if (has_fac)
    p.tab.head.push_back("因子分位"), p.tab.head.push_back("多/空行");
  p.tab.head.push_back("后续超额 bp");
  for (size_t i = 0; i < fv.size(); ++i)
    p.tab.head.push_back("E" + str(i + 1) + " 段末");
  for (const Part &a : parts) {
    std::vector<Num> row{a.name, nchg(a.chg), nchg(a.hi), nchg(a.lo), pct(a.vol)};
    if (has_fac)
      row.push_back(rk(a.rank)), row.push_back(std::to_string(a.up) + "/" + std::to_string(a.dn));
    row.push_back(nbp(a.ex));
    for (const double v : a.end)
      row.push_back(num(v));
    p.tab.rows.push_back(std::move(row));
  }

  if (!rows.empty()) {
    Sec &r = out.emplace_back();
    r.title = "逐行 " + rows;
    r.tab.head = {"时刻", "收", "涨跌", "当日", "量", "额 万"};
    if (has_fac)
      r.tab.head.push_back("因子分位"), r.tab.head.push_back("组");
    r.tab.head.push_back("后续超额 bp");
    for (size_t i = 0; i < fv.size(); ++i)
      r.tab.head.push_back("E" + str(i + 1));
    for (int k = r0; k < r1; ++k) {
      const size_t q = static_cast<size_t>(k);
      const double prev = k == 0 ? pre : close[q - 1];
      std::vector<Num> row{clock[q], num(close[q]), nchg(close[q] / prev - 1.0), nchg(close[q] / pre - 1.0), std::isfinite(vol[q]) ? fmt("%.0f", vol[q]) : "—",
                           std::isfinite(amt[q]) ? fmt("%.1f", amt[q] / 1e4) : "—"};
      if (has_fac)
        row.push_back(rk(rank[q])), row.push_back(grp[q] < 0 ? "—" : gname(grp[q]));
      row.push_back(nbp(ex[q]));
      for (const std::vector<double> &f : fv)
        row.push_back(num(f[q]));
      r.tab.rows.push_back(std::move(row));
    }
  }
  return out;
}

std::string StockDayRes::title() const {
  return code + " · " + date + " · " + (first < 0 ? std::string("当日无成交") : "收 " + num(last) + " (" + chg(last / pre - 1.0) + ")") + " · 在池 " + std::to_string(in) + " / " +
         std::to_string(seg) + " 行";
}

std::string StockDaysRes::headline() const { return code + " · " + days.front().date + " ~ " + days.back().date + " (" + std::to_string(days.size()) + " 日) · " + level; }

std::vector<Sec> StockDaysRes::secs() const {
  Sec x{.lines = exprs, .plot = 0};
  std::vector<double> sc, sg, sf;
  std::vector<std::vector<double>> se(n_feats);
  for (const Day &d : days) {
    sc.push_back(d.close), sg.push_back(d.chg), sf.push_back(d.rank);
    for (size_t j = 0; j < n_feats; ++j)
      se[j].push_back(j < d.fv.size() ? d.fv[j] : kNaN);
  }
  x.sparks = {"收盘价 " + spark(sc), "当日涨跌 " + spark(sg, chg)};
  if (has_fac)
    x.sparks.push_back("因子 `" + fac + "` 日均分位 " + spark(sf, rk));
  for (size_t j = 0; j < n_feats; ++j)
    x.sparks.push_back("E" + str(j + 1) + " 收盘值 " + spark(se[j]));

  x.tab.head = {"日期", "涨跌", "振幅", "成交额 万", "在池行"};
  if (has_fac)
    x.tab.head.push_back("因子日均分位"), x.tab.head.push_back("收盘分位"), x.tab.head.push_back("多/空行");
  x.tab.head.push_back("收盘开仓超额 bp");
  for (size_t j = 0; j < n_feats; ++j)
    x.tab.head.push_back("E" + str(j + 1) + " 收盘");
  for (size_t i = 0; i < days.size(); ++i) {
    const Day &d = days[i];
    std::vector<Num> row{d.date, nchg(d.chg), pct(d.amp), std::isfinite(d.amt) ? fmt("%.0f", d.amt / 1e4) : "—", std::to_string(d.in)};
    if (has_fac)
      row.push_back(rk(d.rank)), row.push_back(rk(d.rank_close)), row.push_back(std::to_string(d.up) + "/" + std::to_string(d.dn));
    row.push_back(nbp(d.ex));
    for (size_t j = 0; j < n_feats; ++j)
      row.push_back(num(se[j][i]));
    x.tab.rows.push_back(std::move(row));
  }
  return {std::move(x)};
}

std::string StockDaysRes::title() const {
  return code + " · " + days.front().date + " ~ " + days.back().date + " (" + std::to_string(days.size()) + " 日) · 收 " + num(days.front().close) + " → " + num(days.back().close);
}

namespace {

// 给 date: 那一天逐行
ToolOut one_day(const Call &c, Bay &bay) {
  const ViewEnv &env = bay.env;
  Engine::FactorFlow &F = bay.flow;
  const int seg = env.fsc.ft->seg;
  if (seg == 1)
    return Fail("日层每天只有一行, 看个股不给 date (看多日)");
  std::string err, code;
  uint32_t asset_id = 0;
  if (!resolve_code(c.str("code"), env, code, asset_id, err) || !date_arg_ok(c, "date", err))
    return Fail(std::move(err));
  int rk0 = 0, rk1 = 0;
  if (!c.str("rows").empty() && !rows_in("rows", c.str("rows"), env.clock, kStockRows, rk0, rk1, err))
    return Fail(std::move(err));

  FactorSpec fac;
  const bool has_fac = !c.str("factor").empty();
  if (has_fac && !resolve_factor(c.str("factor"), env, fac, err))
    return Fail(std::move(err));
  std::vector<FeatSpec> feats;
  resolve_feats(c.strs("exprs"), env, feats);

  int target_d = -1;
  auto res = std::make_shared<StockDayRes>();
  StockDayRes &R = *res;
  std::vector<misc::Ymd> dates;
  Engine::Job job;
  StreamCfg cfg{.fac = has_fac ? &fac : nullptr, .feats = &feats, .bars = kAllBars};
  const Engine::Rc rc = run_stream(
      env, F, cfg, dates, job, err,
      [&](const std::vector<misc::Ymd> &ds, size_t &lo, size_t &hi, std::string &why) {
        target_d = day_index(ds, c.str("date"), why);
        if (target_d < 0)
          return false;
        lo = static_cast<size_t>(target_d), hi = lo + 1;
        return true;
      },
      [&](const ChunkView &cv) {
        const int u0 = target_d * seg;
        if (u0 < cv.u0 || u0 >= cv.u0 + (cv.t_hi - cv.t_lo))
          return;
        const size_t col_a = job.dm.rs.axis.sub_of(asset_id);
        assert(col_a < static_cast<size_t>(cv.blk.y.sh.A));
        const int a = static_cast<int>(col_a), A = cv.blk.y.sh.A, t0 = cv.t_lo + (u0 - cv.u0);
        const Px px(cv.blk, cv.bm, cfg.bars, env.open);
        const Engine::LabelPlanes &lb = *cv.blk.y.labels[0];
        const uint16_t *lv = lb.lv.data();
        const size_t S = static_cast<size_t>(seg);
        R.close.assign(S, kNaN), R.high.assign(S, kNaN), R.low.assign(S, kNaN), R.vol.assign(S, kNaN), R.amt.assign(S, kNaN), R.ex.assign(S, kNaN), R.rank.assign(S, kNaN);
        R.grp.assign(S, -1);
        R.fv.assign(feats.size(), std::vector<double>(S, kNaN));

        R.pre = px.pre(t0, a);
        double hi = -INFINITY, lo = INFINITY, vsum = 0.0, last = kNaN;
        for (int k = 0; k < seg; ++k) {
          const int t = t0 + k;
          const size_t q = static_cast<size_t>(k), cell_k = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
          R.close[q] = px(Close, t, a), R.high[q] = px(High, t, a), R.low[q] = px(Low, t, a), R.vol[q] = px(Volume, t, a), R.amt[q] = px(Amount, t, a);
          if (px.traded(t, a)) {
            hi = std::fmax(hi, R.high[q]), lo = std::fmin(lo, R.low[q]);
            R.first = R.first < 0 ? k : R.first;
          }
          vsum += std::isfinite(R.vol[q]) ? R.vol[q] : 0.0;
          if (std::isfinite(R.amt[q]))
            R.amt_sum += R.amt[q], ++R.amt_n;
          last = std::isfinite(R.close[q]) ? R.close[q] : last;
          R.in += cv.blk.y.gate[cell_k];
          const float mkt = mkt_of(cv, t);
          R.ex[q] = lb.m[cell_k] && opens(u0 + k, env) ? static_cast<double>(h2f(lv[cell_k])) - mkt : kNaN;
          if (has_fac)
            R.rank[q] = rank_of_r16(cv.rx[cell_k]), R.grp[q] = grp_of_r16(cv.rx[cell_k]);
          for (size_t i = 0; i < feats.size(); ++i)
            if (cv.feat_pl[i] && cv.feat_pl[i]->m[cell_k])
              R.fv[i][q] = cv.feat_pl[i]->v[cell_k];
        }
        R.hi = hi, R.lo = lo, R.last = last, R.lim_up = px(LimUp, t0, a), R.lim_dn = px(LimDn, t0, a);

        for (const Slot &p : parts_of(seg, env.open, env.clock)) {
          double ph = -INFINITY, pl = INFINITY, pv = 0.0;
          std::vector<double> prks, pexs;
          StockDayRes::Part &part = R.parts.emplace_back();
          part.name = p.name;
          for (int k = p.k0; k < p.k1; ++k) {
            const size_t q = static_cast<size_t>(k);
            if (px.traded(t0 + k, a))
              ph = std::fmax(ph, R.high[q]), pl = std::fmin(pl, R.low[q]);
            pv += std::isfinite(R.vol[q]) ? R.vol[q] : 0.0;
            pexs.push_back(R.ex[q]);
            if (has_fac) {
              prks.push_back(R.rank[q]);
              part.up += R.grp[q] == kG20, part.dn += R.grp[q] == kG1;
            }
          }
          const double pfrom = p.k0 == 0 ? R.pre : R.close[static_cast<size_t>(p.k0 - 1)];
          part.chg = R.close[static_cast<size_t>(p.k1 - 1)] / pfrom - 1.0, part.hi = ph / R.pre - 1.0, part.lo = pl / R.pre - 1.0;
          part.vol = vsum > 0.0 ? pv / vsum : kNaN;
          part.rank = mean_of(prks), part.ex = mean_of(pexs);
          for (size_t i = 0; i < feats.size(); ++i)
            part.end.push_back(R.fv[i][static_cast<size_t>(p.k1 - 1)]);
        }
      });

  if (rc != Engine::Rc::Ok)
    return Fail(std::move(err));
  R.period = period_note(dates, env), R.code = code, R.date = misc::dash(dates[static_cast<size_t>(target_d)]), R.level = env.level, R.seg = seg, R.clock = env.clock;
  for (size_t i = 0; i < feats.size(); ++i)
    R.exprs.push_back(expr_line(i, feats[i]));
  R.has_fac = has_fac, R.fac = fac.label;
  R.rows = c.str("rows"), R.r0 = rk0, R.r1 = rk1;
  return Done(std::move(res));
}

// 不给 date: 连续多日的日级概况
ToolOut many_days(const Call &c, Bay &bay) {
  const ViewEnv &env = bay.env;
  Engine::FactorFlow &F = bay.flow;
  std::string err, code;
  uint32_t asset_id = 0;
  if (!resolve_code(c.str("code"), env, code, asset_id, err) || !date_arg_ok(c, "from", err) || !date_arg_ok(c, "to", err))
    return Fail(std::move(err));

  FactorSpec fac;
  const bool has_fac = !c.str("factor").empty();
  if (has_fac && !resolve_factor(c.str("factor"), env, fac, err))
    return Fail(std::move(err));
  std::vector<FeatSpec> feats;
  resolve_feats(c.strs("exprs"), env, feats);

  const int seg = env.fsc.ft->seg;
  int d0 = 0, d1 = 0, n_days = 0;
  struct DayRec {
    double close = kNaN, chg_d = kNaN, amp = kNaN, close_ex = kNaN, fac_mean = kNaN, fac_close = kNaN;
    Mean amean;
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
        if (d1 < 0)
          return false;
        d0 = c.str("from").empty() ? std::max(0, d1 - 19) : day_index(ds, c.str("from"), why);
        if (d0 < 0)
          return false;
        if (d0 > d1 || d1 - d0 + 1 > kStockDays) {
          why = "from ~ to 须是先后有序且至多 " + std::to_string(kStockDays) + " 个交易日 (这里是 " + std::to_string(d1 - d0 + 1) + " 个)";
          return false;
        }
        n_days = d1 - d0 + 1;
        recs.resize(static_cast<size_t>(n_days));
        lo = static_cast<size_t>(d0), hi = static_cast<size_t>(d1 + 1);
        return true;
      },
      [&](const ChunkView &cv) {
        const size_t col_a = job.dm.rs.axis.sub_of(asset_id);
        assert(col_a < static_cast<size_t>(cv.blk.y.sh.A));
        const int a = static_cast<int>(col_a), A = cv.blk.y.sh.A, days_stat = (cv.t_hi - cv.t_lo) / seg, chunk_d0 = cv.u0 / seg;
        const Px px(cv.blk, cv.bm, cfg.bars, env.open);
        const Engine::LabelPlanes &lb = *cv.blk.y.labels[0];
        const uint16_t *lv = lb.lv.data();

        for (int cd = 0; cd < days_stat; ++cd) {
          const int d = chunk_d0 + cd;
          if (d < d0 || d > d1)
            continue;
          const int t0 = cv.t_lo + cd * seg, tl = t0 + seg - 1;
          DayRec &rec = recs[static_cast<size_t>(d - d0)];
          double hi = -INFINITY, lo = INFINITY;
          std::vector<double> rks;
          for (int t = t0; t <= tl; ++t) {
            const size_t cell_k = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
            if (px.traded(t, a))
              hi = std::fmax(hi, px(High, t, a)), lo = std::fmin(lo, px(Low, t, a));
            rec.amean.add(px(Amount, t, a));
            if (const double x = px(Close, t, a); std::isfinite(x))
              rec.close = x;
            rec.in += cv.blk.y.gate[cell_k];
            if (has_fac) {
              rks.push_back(rank_of_r16(cv.rx[cell_k]));
              const int g = grp_of_r16(cv.rx[cell_k]);
              rec.up += g == kG20, rec.dn += g == kG1;
            }
          }
          const double pre = px.pre(t0, a);
          rec.chg_d = rec.close / pre - 1.0;
          rec.amp = hi > lo ? (hi - lo) / pre : kNaN;
          const size_t kl = static_cast<size_t>(tl) * static_cast<size_t>(A) + static_cast<size_t>(a);
          const float mkt = mkt_of(cv, tl);
          rec.close_ex = lb.m[kl] && opens(d * seg + seg - 1, env) ? static_cast<double>(h2f(lv[kl])) - mkt : kNaN;
          if (has_fac)
            rec.fac_mean = mean_of(rks), rec.fac_close = rank_of_r16(cv.rx[kl]);
          for (size_t j = 0; j < feats.size(); ++j)
            rec.fv.push_back(cv.feat_pl[j] && cv.feat_pl[j]->m[kl] ? static_cast<double>(cv.feat_pl[j]->v[kl]) : kNaN);
        }
      });

  if (rc != Engine::Rc::Ok)
    return Fail(std::move(err));

  auto res = std::make_shared<StockDaysRes>();
  StockDaysRes &R = *res;
  R.period = period_note(dates, env), R.code = code, R.level = env.level, R.has_fac = has_fac, R.fac = fac.label, R.n_feats = feats.size();
  for (size_t i = 0; i < feats.size(); ++i)
    R.exprs.push_back(expr_line(i, feats[i]));
  for (int i = 0; i < n_days; ++i) {
    const DayRec &r = recs[static_cast<size_t>(i)];
    R.days.push_back({misc::dash(dates[static_cast<size_t>(d0 + i)]), r.close, r.chg_d, r.amp, r.amean.n ? r.amean.sum : kNaN, r.in, r.up, r.dn, r.fac_mean, r.fac_close,
                      r.close_ex, r.fv});
  }
  return Done(std::move(res));
}

} // namespace

ToolOut ViewStock(const Call &c, Bay &bay) {
  if (c.str("date").empty())
    return c.str("rows").empty() ? many_days(c, bay) : Fail("rows 只在给了 date 时用 (看那一天的逐行)");
  return c.str("from").empty() && c.str("to").empty() ? one_day(c, bay) : Fail("给了 date 看那一天, 不给 from / to (看多日不给 date)");
}

json SampleViewStock(Feed &p) {
  const Spot s = p.spot(false);
  json j = {{"code", s.code}, {"factor", p.coin(0.6) ? p.factor() : std::string()}, {"exprs", p.leaves(p.coin(0.4) ? 1 : 0)}};
  if (!s.clock.empty() && p.coin(0.6)) {
    j["date"] = s.day;
    if (p.coin(0.4))
      j["rows"] = p.tod(kStockRows / 2, s.clock);
  } else if (p.coin(0.5)) {
    j["to"] = s.day;
  }
  return j;
}

} // namespace GUI::Agent
