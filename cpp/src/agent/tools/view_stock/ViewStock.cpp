// view_stock — 看个股: code / date / from / to / factor / exprs / rows → 一天 (当日 · 火花线 · 分段 · 逐行) / 多日 (火花线 · 逐日) → 版式; 展示的图见 agent/gui/tools/ViewStock.cpp
#include "agent/app/tools/view_stock/ViewStock.hpp"
#include "agent/app/core/Config.hpp"
#include "agent/app/rig/Feed.hpp"
#include "agent/app/rig/Stream.hpp"

namespace agent::app {

using namespace stream;
using json = nlohmann::ordered_json;

namespace {

constexpr const char *kFactorTail = "分位越高 / 组号越大 = 预期收益越高";

std::string volume_wan(double x) { return fmt("%.1f万", x / 1e4); }

// 这只票在评估域池轴里 (评估期内进过池); 不在 = 没做成
bool in_domain(const alpha::factors::Job &job, uint32_t asset_id, const std::string &code, std::string &why) {
  if (job.dm.rs.axis.sub_of(asset_id) < job.dm.rs.axis.size())
    return true;
  why = "code: " + code + " 评估期内没进过池; 代码从 view 因子模式的 持仓 · 例图 里取";
  return false;
}

void expr_part(Page &pg, bool has_factor, const FactorSpec &factor, const std::vector<FeatureSpec> &features) {
  if (!has_factor && features.empty())
    return;
  std::vector<Item> v;
  if (has_factor)
    v.emplace_back(factor_line(factor, kFactorTail, true));
  for (size_t i = 0; i < features.size(); ++i) {
    const FeatureSpec &f = features[i];
    v.emplace_back("E" + str(i + 1) + " `" + f.raw + "`" + (!f.err.empty() ? " (没算成: " + f.err + ")" : f.e.nodes.size() == 1 ? " (叶)"
                                                                                                                                : " (子式)"));
  }
  pg.h3("表达式").bullets(std::move(v));
}

// 两种模式共用的输入: 票 (池轴上) + 叠加的因子与表达式; 一天 ⇄ 多日 两个模式
struct Stock {
  std::string code;
  uint32_t asset_id = 0;
  bool has_factor = false;
  FactorSpec factor;
  std::vector<FeatureSpec> features;
  ResPtr one_day(const Call &c, Bay &bay);
  ResPtr many_days(const Call &c, Bay &bay);
};

// 一天: 那一天逐行
ResPtr Stock::one_day(const Call &c, Bay &bay) {
  const ViewEnv &env = bay.env;
  const int seg = env.fsc.ft->seg;
  std::string err;
  int rk0_ = 0, rk1_ = 0;
  if (!c.str("rows").empty() && !rows_in("rows", c.str("rows"), env.ctx->clock, kStockRows, rk0_, rk1_, err))
    return fail(err, "rows 不成");

  int target_d = -1;
  const size_t S = static_cast<size_t>(seg);
  std::vector<double> close(S, kNaN), high(S, kNaN), low(S, kNaN), volume(S, kNaN), amount(S, kNaN), ex(S, kNaN), rank(S, kNaN);
  std::vector<int> group(S, -1);
  std::vector<std::vector<double>> fv(features.size(), std::vector<double>(S, kNaN));
  double pre = kNaN, lim_up = kNaN, lim_dn = kNaN;
  int in = 0;
  std::vector<base::Ymd> dates;
  alpha::factors::Job job;
  StreamCfg cfg{.factor = has_factor ? &factor : nullptr, .features = &features, .bars = kViewBars};
  alpha::factors::Lease F(bay.flow);
  if (!F)
    return {};
  const alpha::factors::Rc rc = run_stream(
      env, F, cfg, dates, job, err,
      [&](const alpha::factors::Job &j, const std::vector<base::Ymd> &ds, size_t &lo, size_t &hi, std::string &why) {
        if (!in_domain(j, asset_id, code, why))
          return false;
        if ((target_d = day_index(ds, "date", c.str("date"), why)) < 0)
          return false;
        lo = static_cast<size_t>(target_d), hi = lo + 1;
        return true;
      },
      [&](const ChunkView &cv) {
        const int u0 = target_d * seg;
        if (u0 < cv.u0 || u0 >= cv.u0 + (cv.t_hi - cv.t_lo))
          return;
        const int a = static_cast<int>(cv.job.dm.rs.axis.sub_of(asset_id)), A = cv.blk.s.A, t0 = cv.t_lo + (u0 - cv.u0);
        assert(a < A && "日段核定时已查过在池轴里");
        const Price price(cv.blk, cv.bm, cfg.bars, env.ctx->open);
        const factor::stat::LabelPlanes &lb = *cv.blk.y.labels[0];
        pre = price.pre(t0, a), lim_up = price(LimUp, t0, a), lim_dn = price(LimDn, t0, a);
        for (int k = 0; k < seg; ++k) {
          const int t = t0 + k;
          const size_t q = static_cast<size_t>(k), ck = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
          close[q] = price(Close, t, a), high[q] = price(High, t, a), low[q] = price(Low, t, a), volume[q] = price(Volume, t, a), amount[q] = price(Amount, t, a);
          if (!price.traded(t, a))
            high[q] = low[q] = kNaN;
          in += cv.blk.y.gate[ck];
          ex[q] = lb.m[ck] && opens(u0 + k, env) ? static_cast<double>(h2f(lb.lv[ck])) - market_of(cv, t) : kNaN;
          if (has_factor)
            rank[q] = rank_of_r16(cv.rx[ck]), group[q] = group_of_r16(cv.rx[ck]);
          for (size_t i = 0; i < features.size(); ++i)
            if (cv.feature_pl[i] && cv.feature_pl[i]->m[ck])
              fv[i][q] = cv.feature_pl[i]->v[ck];
        }
      });
  if (rc != alpha::factors::Rc::Ok)
    return fail(err);

  auto res = std::make_shared<StockRes>();
  StockRes &R = *res;
  R.mode = Mode::StockDay;
  const std::string date = base::dash(dates[static_cast<size_t>(target_d)]);
  int first = -1;
  double hi = -INFINITY, lo = INFINITY, last = kNaN, vsum = 0.0, asum = 0.0;
  for (int k = 0; k < seg; ++k) {
    const size_t q = static_cast<size_t>(k);
    if (std::isfinite(high[q]))
      hi = std::max(hi, high[q]), lo = std::min(lo, low[q]), first = first < 0 ? k : first;
    vsum += std::isfinite(volume[q]) ? volume[q] : 0.0, asum += std::isfinite(amount[q]) ? amount[q] : 0.0;
    last = std::isfinite(close[q]) ? close[q] : last;
  }
  const auto vs = [&](double x) { return text::f2(x) + " (" + text::chg1(x / pre - 1.0) + ")"; };
  R.pg.tensor("评估张量", {{"日", 1, date}, {"行", static_cast<double>(seg), rows_of(env.ctx->level, seg, env.ctx->open)}, {"只", 1, code + "; 当日在池 " + std::to_string(in) + " / " + std::to_string(seg) + " 行"}});
  expr_part(R.pg, has_factor, factor, features);
  R.pg.h3("走势").h4("当日").bullets({how_of({"涨跌对昨收", "开 = 首个有成交行的收盘"})});
  R.pg.table({{"昨收", "开", "高", "低", "收", "涨停 / 跌停", "成交额 万", "在池行"},
              {{text::f2(pre), first < 0 ? std::string("当日无成交") : vs(close[static_cast<size_t>(first)]) + (first < env.ctx->open ? " @竞价" : " @" + env.ctx->clock[static_cast<size_t>(first)]),
                first < 0 ? "—" : vs(hi), first < 0 ? "—" : vs(lo), first < 0 ? "—" : vs(last), text::f2(lim_up) + " / " + text::f2(lim_dn), base::thou(asum / 1e4),
                std::to_string(in) + " / " + std::to_string(seg)}}});
  Tab sp{{"线", "火花线", "[最低, 最高]"}, {spark_row("收盘价", close, text::f1), spark_row("成交量", volume, volume_wan)}};
  if (has_factor)
    sp.rows.push_back(spark_row("因子分位", rank, rk));
  for (size_t i = 0; i < fv.size(); ++i)
    sp.rows.push_back(spark_row("E" + str(i + 1), fv[i], text::num));
  R.pg.h4("火花线").bullets({how_of({"竞价行 → 收盘行, 每行一字"})}).table(std::move(sp)).plot(0);

  Tab pt{{"时段", "涨跌", "段内高", "段内低", "量占比"}, {}};
  if (has_factor)
    pt.head.insert(pt.head.end(), {"因子分位", "多 / 空行"});
  pt.head.push_back("持有期超额 bp");
  for (size_t i = 0; i < features.size(); ++i)
    pt.head.push_back("E" + str(i + 1) + " 段末");
  for (const Slot &p : parts_of(seg, env.ctx->open, env.ctx->clock)) {
    double ph = -INFINITY, pl = INFINITY, pv = 0.0;
    std::vector<double> prk;
    int up = 0, dn = 0;
    for (int k = p.k0; k < p.k1; ++k) {
      const size_t q = static_cast<size_t>(k);
      if (std::isfinite(high[q]))
        ph = std::max(ph, high[q]), pl = std::min(pl, low[q]);
      pv += std::isfinite(volume[q]) ? volume[q] : 0.0;
      prk.push_back(rank[q]), up += group[q] == kG20, dn += group[q] == kG1;
    }
    const double from = p.k0 == 0 ? pre : close[static_cast<size_t>(p.k0 - 1)], end = close[static_cast<size_t>(p.k1 - 1)];
    const bool call = p.k0 == 0 && env.ctx->open > 0;
    std::vector<Cell> row{p.name, Cell(text::chg1(end / from - 1.0), end / from - 1.0), call ? Cell("—") : Cell(text::chg1(ph / from - 1.0), ph / from - 1.0),
                          call ? Cell("—") : Cell(text::chg1(pl / from - 1.0), pl / from - 1.0), vsum > 0.0 ? text::pct(pv / vsum) : "—"};
    if (has_factor)
      row.emplace_back(rk(math::mean(prk))), row.emplace_back(std::to_string(up) + " / " + std::to_string(dn));
    const double e = ex[static_cast<size_t>(p.k1 - 1)];
    row.emplace_back(text::bp(e), e);
    for (const std::vector<double> &f : fv)
      row.emplace_back(text::num(f[static_cast<size_t>(p.k1 - 1)]));
    pt.rows.push_back(std::move(row));
  }
  std::vector<Item> part_how{"竞价段 + 每段约 30 分钟", "涨跌 = 段末对段首, 段内高 / 低 = 对段首; 量占比 = 段内量 / 全天"};
  if (has_factor)
    part_how.emplace_back("多 / 空行 = 段内落在 G20 / G1 的行数");
  part_how.emplace_back("持有期超额 = 段末行开仓到平仓的收益 − 同期池内均值");
  R.pg.h4("分段").bullets({how_of(std::move(part_how))}).table(std::move(pt));
  if (!c.str("rows").empty()) {
    Tab rt{{"行末", "收", "涨跌", "当日", "量", "额 万"}, {}};
    if (has_factor)
      rt.head.insert(rt.head.end(), {"因子分位", "组"});
    rt.head.push_back("持有期超额 bp");
    for (size_t i = 0; i < features.size(); ++i)
      rt.head.push_back("E" + str(i + 1));
    for (int k = rk0_; k < rk1_; ++k) {
      const size_t q = static_cast<size_t>(k);
      const double prev = k == 0 ? pre : close[q - 1];
      std::vector<Cell> row{env.ctx->clock[q], text::f2(close[q]), Cell(text::chg1(close[q] / prev - 1.0), close[q] / prev - 1.0), Cell(text::chg1(close[q] / pre - 1.0), close[q] / pre - 1.0),
                            std::isfinite(volume[q]) ? fmt("%.0f", volume[q]) : "—", std::isfinite(amount[q]) ? base::thou(amount[q] / 1e4) : "—"};
      if (has_factor)
        row.emplace_back(rk(rank[q])), row.emplace_back(group[q] < 0 ? "—" : gname(group[q]));
      row.emplace_back(text::bp(ex[q]), ex[q]);
      for (const std::vector<double> &f : fv)
        row.emplace_back(text::num(f[q]));
      rt.rows.push_back(std::move(row));
    }
    R.pg.h4("逐行").bullets({how_of({"各行按行末时刻", "涨跌对上一行收盘, 当日对昨收; 额 万元"}), "时段 " + c.str("rows")}).table(std::move(rt));
  }
  R.ticks = env.ctx->clock, R.close = close, R.high = high, R.low = low, R.volume = volume, R.fv = fv;
  if (has_factor)
    R.rank = rank;
  // 折叠: 当日收与成交额, 近涨跌停的那一端另写; 因子分位与落组, 持有期超额按上午 / 午后
  const bool near_dn = std::isfinite(lim_dn) && lo <= lim_dn * 1.005, near_up = std::isfinite(lim_up) && hi >= lim_up * 0.995;
  const auto edge = [&](const char *name, double x, const char *tag) { return std::string(" · ") + name + " " + text::f2(x) + " (" + text::chg1(x / pre - 1.0) + ", " + tag + ")"; };
  R.keys.push_back(first < 0 ? std::string("当日: 无成交")
                             : "当日: 收 " + vs(last) + (near_up ? edge("高", hi, "近涨停") : "") + (near_dn ? edge("低", lo, "近跌停") : "") + " · 成交额 " + base::thou(asum / 1e4) + " 万");
  if (has_factor) {
    const auto [a, b] = text::range(rank);
    int n20 = 0, n1 = 0;
    for (const int g : group)
      n20 += g == kG20, n1 += g == kG1;
    std::vector<double> am, pm;
    for (int k = 0; k < seg; ++k)
      (env.ctx->clock[static_cast<size_t>(k)] <= "11:30" ? am : pm).push_back(ex[static_cast<size_t>(k)]);
    const auto span = [](const std::vector<double> &v) {
      const auto [e0, e1] = text::range(v);
      return e0 <= e1 ? text::bp(e0) + " ~ " + text::bp(e1) + "bp" : std::string("—");
    };
    R.keys.push_back("因子: 分位 " + rk(a) + "~" + rk(b) + " · 落 G20 " + std::to_string(n20) + " 行 / G1 " + std::to_string(n1) + " 行 · 持有期超额 上午 " + span(am) + ", 午后 " + span(pm));
  }
  R.title = code + " · " + date + " · " + (first < 0 ? std::string("当日无成交") : "收 " + vs(last));
  return res;
}

// 多日: 连续多日的日级走势
ResPtr Stock::many_days(const Call &c, Bay &bay) {
  const ViewEnv &env = bay.env;
  const int seg = env.fsc.ft->seg;
  std::string err;
  int d0 = 0, d1 = 0, n_days = 0;
  struct DayRec {
    double close = kNaN, chg = kNaN, amp = kNaN, ex = kNaN, rank = kNaN, rank_close = kNaN, amount = 0.0;
    int in = 0, up = 0, dn = 0;
    std::vector<double> fv;
  };
  std::vector<DayRec> recs;
  std::vector<base::Ymd> dates;
  alpha::factors::Job job;
  StreamCfg cfg{.factor = has_factor ? &factor : nullptr, .features = &features, .bars = bit(Close) | bit(High) | bit(Low) | bit(Volume) | bit(Amount) | bit(PreClose), .front = seg == 1 ? 1 : 0};
  alpha::factors::Lease F(bay.flow);
  if (!F)
    return {};
  const alpha::factors::Rc rc = run_stream(
      env, F, cfg, dates, job, err,
      [&](const alpha::factors::Job &j, const std::vector<base::Ymd> &ds, size_t &lo, size_t &hi, std::string &why) {
        if (!in_domain(j, asset_id, code, why))
          return false;
        if ((d0 = day_index(ds, "from", c.str("from"), why)) < 0 || (d1 = day_index(ds, "to", c.str("to"), why)) < 0)
          return false;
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
        const int a = static_cast<int>(cv.job.dm.rs.axis.sub_of(asset_id)), A = cv.blk.s.A, days_stat = (cv.t_hi - cv.t_lo) / seg, chunk_d0 = cv.u0 / seg;
        assert(a < A && "日段核定时已查过在池轴里");
        const Price price(cv.blk, cv.bm, cfg.bars, env.ctx->open);
        const alpha::factors::LabelPlanes &lb = *cv.blk.y.labels[0];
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
            if (price.traded(t, a))
              hi = std::fmax(hi, price(High, t, a)), lo = std::fmin(lo, price(Low, t, a));
            if (const double v = price(Amount, t, a); std::isfinite(v))
              rec.amount += v;
            if (const double x = price(Close, t, a); std::isfinite(x))
              rec.close = x;
            rec.in += cv.blk.y.gate[ck];
            if (has_factor) {
              rks.push_back(rank_of_r16(cv.rx[ck]));
              const int g = group_of_r16(cv.rx[ck]);
              rec.up += g == kG20, rec.dn += g == kG1;
            }
          }
          const double pre = price.pre(t0, a);
          rec.chg = rec.close / pre - 1.0, rec.amp = hi > lo ? (hi - lo) / pre : kNaN;
          const size_t kl = static_cast<size_t>(tl) * static_cast<size_t>(A) + static_cast<size_t>(a);
          rec.ex = lb.m[kl] && opens(d * seg + seg - 1, env) ? static_cast<double>(h2f(lb.lv[kl])) - market_of(cv, tl) : kNaN;
          if (has_factor)
            rec.rank = math::mean(rks), rec.rank_close = rank_of_r16(cv.rx[kl]);
          for (size_t j = 0; j < features.size(); ++j)
            rec.fv.push_back(cv.feature_pl[j] && cv.feature_pl[j]->m[kl] ? static_cast<double>(cv.feature_pl[j]->v[kl]) : kNaN);
        }
      });
  if (rc != alpha::factors::Rc::Ok)
    return fail(err);

  auto res = std::make_shared<StockRes>();
  StockRes &R = *res;
  R.mode = Mode::StockDays;
  const std::string a0 = base::dash(dates[static_cast<size_t>(d0)]), a1 = base::dash(dates[static_cast<size_t>(d1)]);
  int in_days = 0;
  std::vector<double> sc, sg, sf;
  std::vector<std::vector<double>> se(features.size());
  for (int i = 0; i < n_days; ++i) {
    const DayRec &r = recs[static_cast<size_t>(i)];
    in_days += r.in > 0;
    sc.push_back(r.close), sg.push_back(r.chg), sf.push_back(r.rank);
    R.ticks.push_back(base::dash(dates[static_cast<size_t>(d0 + i)]).substr(5));
    for (size_t j = 0; j < features.size(); ++j)
      se[j].push_back(j < r.fv.size() ? r.fv[j] : kNaN);
  }
  R.pg.tensor("评估张量", {{"日", static_cast<double>(n_days), a0 + " ~ " + a1},
                           {"行", static_cast<double>(seg), rows_of(env.ctx->level, seg, env.ctx->open) + "; 下面按日汇总"},
                           {"只", 1, code + "; " + (in_days == n_days ? std::to_string(n_days) + " 日都在池" : "在池 " + std::to_string(in_days) + " / " + std::to_string(n_days) + " 日")}});
  expr_part(R.pg, has_factor, factor, features);
  Tab sp{{"线", "火花线", "[最低, 最高]"}, {spark_row("收盘价", sc, text::f1), spark_row("当日涨跌", sg, text::chg1)}};
  if (has_factor)
    sp.rows.push_back(spark_row(seg > 1 ? "因子日均分位" : "因子分位", sf, rk));
  for (size_t j = 0; j < se.size(); ++j)
    sp.rows.push_back(spark_row("E" + str(j + 1) + " 收盘值", se[j], text::num));
  R.pg.h3("走势").h4("火花线").bullets({how_of({"每日一字"})}).table(std::move(sp)).plot(0);
  Tab t{{"日期", "涨跌", "振幅", "成交额 万", "在池行"}, {}};
  if (has_factor) { // 日层每天一行, 日均分位即收盘分位, 只列一列
    t.head.push_back(seg > 1 ? "因子日均分位" : "因子分位");
    if (seg > 1)
      t.head.push_back("收盘分位");
    t.head.push_back("多 / 空行");
  }
  t.head.push_back("收盘开仓超额 bp");
  for (size_t j = 0; j < features.size(); ++j)
    t.head.push_back("E" + str(j + 1) + " 收盘");
  for (int i = 0; i < n_days; ++i) {
    const DayRec &r = recs[static_cast<size_t>(i)];
    std::vector<Cell> row{base::dash(dates[static_cast<size_t>(d0 + i)]), Cell(text::chg1(r.chg), r.chg), text::pct1(r.amp), base::thou(r.amount / 1e4),
                          std::to_string(r.in) + " / " + std::to_string(seg)};
    if (has_factor) {
      row.emplace_back(rk(r.rank));
      if (seg > 1)
        row.emplace_back(rk(r.rank_close));
      row.emplace_back(std::to_string(r.up) + " / " + std::to_string(r.dn));
    }
    row.emplace_back(text::bp(r.ex), r.ex);
    for (const std::vector<double> &f : se)
      row.emplace_back(text::num(f[static_cast<size_t>(i)]));
    t.rows.push_back(std::move(row));
  }
  std::vector<Item> day_how{"涨跌对昨收, 振幅 = (高 − 低) / 昨收"};
  if (has_factor)
    day_how.emplace_back("多 / 空行 = 当日落在 G20 / G1 的行数");
  day_how.emplace_back("收盘开仓超额 = 收盘行开仓到平仓的收益 − 同期池内均值");
  R.pg.h4("逐日").bullets({how_of(std::move(day_how))}).table(std::move(t));
  R.close = sc, R.fv = se;
  if (has_factor)
    R.rank = sf;
  // 折叠: 收盘首末; 因子日均分位首末 + 落 G20 最多的一日; 收盘开仓超额均值 + 最高的一日
  const auto top = [&](auto key) {
    int k = 0;
    for (int i = 1; i < n_days; ++i)
      if (key(recs[static_cast<size_t>(i)]) > key(recs[static_cast<size_t>(k)]))
        k = i;
    return k;
  };
  std::string f1 = "收盘 " + text::f1(sc.front()) + " → " + text::f1(sc.back());
  if (has_factor) {
    const int k = top([](const DayRec &r) { return r.up; });
    f1 += " · 因子日均分位 " + rk(sf.front()) + " → " + rk(sf.back()) +
          (recs[static_cast<size_t>(k)].up > 0 ? ", " + R.ticks[static_cast<size_t>(k)] + " 当日 " + std::to_string(recs[static_cast<size_t>(k)].up) + " 行落 G20" : std::string());
  }
  math::MeanSd exm;
  for (const DayRec &r : recs)
    exm.add(r.ex);
  const int kx = top([](const DayRec &r) { return std::isfinite(r.ex) ? r.ex : -INFINITY; });
  R.keys = {f1 + " · 收盘开仓超额均值 " + text::bp(exm.mean()) + "bp" +
            (std::isfinite(recs[static_cast<size_t>(kx)].ex) ? " (最高 " + R.ticks[static_cast<size_t>(kx)] + " " + text::bp(recs[static_cast<size_t>(kx)].ex) + "bp)" : std::string())};
  R.title = code + " · " + a0 + " ~ " + a1 + " · 收 " + text::f1(sc.front()) + " → " + text::f1(sc.back());
  return res;
}

} // namespace

// 先定模式 (给不给 date) 并查它的参数, 再取两种模式共用的输入, 最后分派
ResPtr run_view_stock(const Call &c, Bay &bay) {
  const bool day = !c.str("date").empty();
  if (day && !(c.str("from").empty() && c.str("to").empty()))
    return fail("date: 给了 date 看那一天, 不给 from / to (看多日不给 date)", "date 与 from / to 不同给");
  if (day && bay.env.fsc.ft->seg == 1)
    return fail("date: 日层每天只有一行, 不给 date (看多日)", "日层不看一天");
  if (!day && !c.str("rows").empty())
    return fail("rows: 只在给了 date 时用 (看那一天的逐行)", "rows 只在一天模式用");
  if (!day && (c.str("from").empty() || c.str("to").empty()))
    return fail("from / to: 多日模式 (不给 date) 须同给 from 与 to; 看一天给 date", "多日没给全 from / to");
  std::string err;
  if (day ? !date_arg_ok(c, "date", err) : !date_arg_ok(c, "from", err) || !date_arg_ok(c, "to", err))
    return fail(err, "日期写法不对");
  Stock st;
  if (!resolve_code(c.str("code"), bay.env, st.code, st.asset_id, err))
    return fail(err, "code " + c.str("code") + " 不在池轴里");
  st.has_factor = !c.str("factor").empty();
  if (st.has_factor && !resolve_factor(c.str("factor"), bay.env, st.factor, err))
    return fail(err, st.factor.why);
  resolve_features(c.strs("exprs"), bay.env, st.features);
  return day ? st.one_day(c, bay) : st.many_days(c, bay);
}

template <>
Draw sample<Mode::StockDay>(Feed &p) {
  const Spot s = p.spot(false);
  json j = {{"code", s.code}, {"date", s.day}, {"factor", p.factor()}, {"exprs", p.leaves(1)}};
  if (p.ctx.seg > 1)
    j["rows"] = p.tod(4, s.clock);
  return {.tool = Tool::ViewStock, .args = std::move(j)};
}

template <>
Draw sample<Mode::StockDays>(Feed &p) {
  const auto [a, b] = p.span(8, 12);
  return {.tool = Tool::ViewStock, .args = {{"code", p.code()}, {"from", a}, {"to", b}, {"factor", p.factor()}}};
}

template <>
Draw sample<Mode::StockFail>(Feed &p) { return {.tool = Tool::ViewStock, .args = {{"code", "000000.SZ"}, {"date", p.day()}}}; }

} // namespace agent::app
