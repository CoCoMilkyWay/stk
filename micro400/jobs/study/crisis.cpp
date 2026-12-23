#include "model/model.hpp"
#include "signal/pressure.hpp"
#include <array>

namespace crisis {
using lab::Ridge;
using Vec = Ridge::Vec;
constexpr int crash = -100;
constexpr const char *models[] = {"price", "bid", "sell", "pressure", "combined", "interaction"};
constexpr int P = std::size(models);

// Ratios are measured against the previous 20 usable days at this minute.
// Scale inputs to comparable sizes without fitting on the prediction month.
Vec features(const Point &r, int model) {
  auto z = [&](Metric k, double scale) { return std::clamp(std::asinh((r.x[k] - r.normal[k]) / scale), -4., 4.); };
  auto logratio = [&](Metric k) { return std::clamp(std::log(std::max(.01, r.rel(k))), -2., 2.) * 2; };
  double b = logratio(Bid), s = logratio(Sell5), stress = logratio(Stress);
  double weak = z(Joint, .03), drop = z(Ret5, 35), fall = z(Falling, .03), resist = z(Resilient, .03);
  Vec v = {1., double(r.m < 15), double(r.m >= 120)};
  if (model == 0 || model >= 4)
    v.insert(v.end(), {z(DayRet, 100), z(Ret1, 12), drop, z(Ret15, 55), z(Down, .16), z(Vol, 8),
                       std::abs(z(DayRet, 100)), std::abs(drop), std::abs(z(Ret15, 55))});
  if (model == 1 || model >= 3)
    v.insert(v.end(), {b, logratio(Front), logratio(BidCap), z(Empty, .01), z(Loss, .05), logratio(Pull), r.bidChange});
  if (model == 2 || model >= 3)
    v.insert(v.end(), {logratio(Sell), s, logratio(Sell15), r.sellChange});
  if (model >= 3)
    v.insert(v.end(), {stress, logratio(Through), logratio(PriorStress), z(Share, .07), z(Sweep, .05), weak, fall,
                       resist, r.stressChange, r.persistent / 2.});
  if (model == 5) {
    double hot = std::max(0., s), thin = std::max(0., -b);
    v.insert(v.end(), {hot * thin, hot * fall, hot * resist, drop * thin, drop * stress, drop * weak,
                       z(Vol, 8) * stress, z(Down, .16) * fall, z(Loss, .05) * hot});
  }
  for (double x : v)
    assert(std::isfinite(x));
  return v;
}

struct Prediction {
  const Point *point;
  int d;
  std::array<double, P> pred{}, risk{};
};
using Rows = std::vector<Prediction>;

Rows walk(const std::vector<Session> &days) {
  Rows rows;
  for (int d = 0; d < int(days.size()); ++d)
    for (auto &r : days[d])
      if (r.tradable())
        rows.push_back({&r, d});
  assert(!rows.empty());
#pragma omp parallel for num_threads(P)
  for (int k = 0; k < P; ++k) {
    int width = features(*rows[0].point, k).size();
    Ridge ridge(width), tail(width);
    for (size_t lo = 0, hi; lo < rows.size(); lo = hi) {
      int ym = rows[lo].point->date / 100;
      hi = lo + 1;
      while (hi < rows.size() && rows[hi].point->date / 100 == ym)
        ++hi;
      Vec beta, gamma;
      if (ym >= 202401) {
        beta = ridge.fit();
        gamma = tail.fit();
      }
      for (size_t j = lo; j < hi; ++j) {
        auto &r = *rows[j].point;
        auto v = features(r, k);
        rows[j].pred[k] = beta.empty() ? NAN : std::inner_product(beta.begin(), beta.end(), v.begin(), 0.);
        rows[j].risk[k] = gamma.empty() ? NAN : std::inner_product(gamma.begin(), gamma.end(), v.begin(), 0.);
        ridge.add(v, r.y[0].target);
        tail.add(v, 100. * (r.y[0].target <= crash));
      }
    }
  }
  return rows;
}

struct Scores {
  lab::Moment m;
  std::vector<lab::Moment> days;
  double mse{};
  explicit Scores(int n) : days(n) {}
  void add(int d, double x, double y) {
    m.add(x, y);
    days[d].add(x, y);
    mse += (x - y) * (x - y);
  }
  // Daily influence of the correlation, including both variance terms.
  double influence(int i) const {
    auto &a = days[i];
    double x = m.x / m.n, y = m.y / m.n, xx = m.xx - x * m.x, yy = m.yy - y * m.y;
    double xy = a.xy - x * a.y - y * a.x + x * y * a.n;
    return xy / std::sqrt(xx * yy) -
           .5 * m.ic() * ((a.xx - 2 * x * a.x + a.n * x * x) / xx + (a.yy - 2 * y * a.y + a.n * y * y) / yy);
  }
  double paired(const Scores &b) const {
    double var = 0;
    for (int d = 0; d < int(days.size()); ++d) {
      double diff = influence(d) - b.influence(d);
      var += diff * diff;
    }
    return var > 0 ? (m.ic() - b.m.ic()) / std::sqrt(var) : 0;
  }
};

// Rank a future loss of at least 100 bp against other windows. Both sides
// of a tied pair receive half credit. Cluster the paired AUC difference by day.
struct TailScore {
  struct Item {
    double score;
    int d;
    bool bad;
  };
  std::vector<Item> items;
  Vec influence;
  int positives{}, negatives{};
  double auc{};
  void compute(int ndays) {
    influence.resize(ndays);
    std::ranges::sort(items, {}, &Item::score);
    for (auto &a : items)
      positives += a.bad;
    negatives = int(items.size()) - positives;
    if (!positives || !negatives) {
      auc = NAN;
      return;
    }
    int pos = 0, neg = 0;
    Vec counts(ndays);
    for (size_t i = 0, end; i < items.size(); i = end) {
      int p = 0, n = 0;
      end = i;
      while (end < items.size() && items[end].score == items[i].score) {
        (items[end].bad ? p : n)++;
        ++end;
      }
      double win = (neg + .5 * n) / negatives;
      double safe = 1 - (pos + .5 * p) / positives;
      auc += win * p / positives;
      for (size_t j = i; j < end; ++j) {
        auto &a = items[j];
        double w = a.bad ? 1. / positives : 1. / negatives;
        influence[a.d] += w * (a.bad ? win : safe);
        counts[a.d] += w;
      }
      pos += p;
      neg += n;
    }
    for (int d = 0; d < ndays; ++d)
      influence[d] -= auc * counts[d];
  }
  double paired(const TailScore &b) const {
    double var = 0;
    for (size_t d = 0; d < influence.size(); ++d) {
      double v = influence[d] - b.influence[d];
      var += v * v;
    }
    return var > 0 ? (auc - b.auc) / std::sqrt(var) : 0;
  }
};

struct Events {
  int last = -1, samples{}, bad{}, up{}, hits{}, pre{}, days{};
  double y{}, day{}, slow{}, stressNet{};
  lab::Summary trades, longs;
  void add(const Prediction &v) {
    auto &r = *v.point;
    ++samples;
    y += r.y[0].target;
    bad += r.y[0].target <= crash;
    up += r.y[0].target >= -crash;
    if (last == v.d)
      return;
    last = v.d;
    ++days;
    hits += r.y[0].target <= crash;
    pre += r.x[Ret5] > -50;
    day += r.y[0].target;
    lab::Sample a{r.date, r.m, {r.y[0], r.y[1]}};
    auto t = lab::trade(a, -1, 0);
    trades.add(t);
    longs.add(lab::trade(a, 1, 0));
    slow += lab::trade(a, -1, 0, 2).net();
    stressNet += t.net() - 1000 * t.stuck;
  }
  void print(std::ostream &out, int yr, const std::string &name) const {
    if (!samples)
      return;
    auto &u = trades;
    out << yr << ',' << name << ',' << samples << ',' << y / samples << ',' << double(bad) / samples << ','
        << double(up) / samples << ',' << days << ',' << hits << ',' << pre << ',' << day / days << ','
        << u.avg(u.gross) << ',' << u.avg(u.net) << ',' << u.t() << ',' << u.avg(u.wins) << ',' << slow / days << ','
        << stressNet / days << ',' << u.avg(u.stuck) << ',' << u.worst << ',' << longs.avg(longs.net) << ','
        << longs.t() << ',' << longs.avg(longs.stuck) << '\n';
  }
};

void summarize(const Rows &rows, int ndays, const fs::path &out) {
  std::ofstream stats(out / "models.csv"), alerts(out / "alarms.csv");
  stats << "year,model,n,ic,delta_price,paired_t,rmse_bp,drops,drop_auc,delta_auc,paired_auc_t\n";
  alerts << "year,alarm,minutes,mean_bp,p_drop100,p_rise100,days,first_drop100,first_prior5_gt_minus50,first_mean_bp,"
            "short_gross,net,net_t,win,lag2_net,blocked_stress,blocked,worst,long_net,long_t,long_blocked\n";
  for (int year = 2024; year <= rows.back().point->date / 10000 + 1; ++year) {
    const int key = year <= rows.back().point->date / 10000 ? year : 0;
    std::vector<Scores> all(P, Scores(ndays));
    std::array<TailScore, P> tails;
    std::array<Events, P> fitted, positive;
    Events base, thin, heavy, both, hot, absorb, collapse, early, late, normal, quiet, persistent, recovery, spiral;
    for (auto &v : rows) {
      const auto &r = *v.point;
      if (r.date < 20240101 || (key && r.date / 10000 != key))
        continue;
      for (int k = 0; k < P; ++k) {
        all[k].add(v.d, v.pred[k], r.y[0].target);
        tails[k].items.push_back({v.risk[k], v.d, r.y[0].target <= crash});
        if (v.pred[k] <= -30)
          fitted[k].add(v);
        if (v.pred[k] >= 30)
          positive[k].add(v);
      }
      base.add(v);
      bool weak = r.rel(Bid) < .7, sell = r.rel(Sell5) > 2;
      if (weak)
        thin.add(v);
      if (sell)
        heavy.add(v);
      if (weak && sell)
        both.add(v);
      if (r.rel(Stress) > 3) {
        hot.add(v);
        if (r.x[Ret5] > -50)
          early.add(v);
        else
          late.add(v);
        if (r.x[Loss] < 0)
          absorb.add(v);
        else
          collapse.add(v);
        if (r.x[DayRet] > -100 && r.x[Ret5] > -50 && r.m >= start(r.m) + 5)
          quiet.add(v);
        if (r.persistent >= 4)
          persistent.add(v);
        if (r.bidChange < 0 && r.sellChange > 0)
          spiral.add(v);
      }
      if (r.m >= start(r.m) + 5 && r.rel(Stress) < 2 && r.rel(Stress) > 3 * std::exp(r.stressChange) &&
          r.sellChange < 0 && r.bidChange > 0)
        recovery.add(v);
      if (r.rel(Stress) > .8 && r.rel(Stress) < 1.2)
        normal.add(v);
    }
    if (!base.samples)
      continue;
    for (int k = 0; k < P; ++k) {
      auto &a = all[k];
      auto &t = tails[k];
      t.compute(ndays);
      stats << key << ',' << models[k] << ',' << a.m.n << ',' << a.m.ic() << ',' << a.m.ic() - all[0].m.ic() << ','
            << a.paired(all[0]) << ',' << std::sqrt(a.mse / a.m.n) << ',' << t.positives << ',' << t.auc << ','
            << t.auc - tails[0].auc << ',' << t.paired(tails[0]) << '\n';
      fitted[k].print(alerts, key, std::string(models[k]) + "_below_minus30");
      positive[k].print(alerts, key, std::string(models[k]) + "_above_30");
    }
    base.print(alerts, key, "all");
    normal.print(alerts, key, "normal");
    thin.print(alerts, key, "thin_bid");
    heavy.print(alerts, key, "heavy_sell");
    both.print(alerts, key, "thin_and_heavy");
    hot.print(alerts, key, "pressure_3x");
    early.print(alerts, key, "pressure_3x_before");
    late.print(alerts, key, "pressure_3x_after");
    absorb.print(alerts, key, "pressure_3x_bid_growing");
    collapse.print(alerts, key, "pressure_3x_bid_fading");
    quiet.print(alerts, key, "pressure_3x_no_drawdown");
    persistent.print(alerts, key, "persistent");
    spiral.print(alerts, key, "spiral");
    recovery.print(alerts, key, "recovery");
  }
  stats.close();
  alerts.close();
  assert(stats.good() && alerts.good());
}

void export_rows(const std::vector<Session> &days, const Rows &rows, const fs::path &dir) {
  std::ofstream minutes(dir / "minutes.csv"), events(dir / "episodes.csv"), coverageOut(dir / "coverage.csv");
  std::ofstream firstHit(dir / "first_pressure.csv");
  const char *header = "date,time,observed,quoted,no_bid,day_bp,ret5_bp,bid_x,sell5_x,pressure_x,sell5_over_bid,"
                       "sell5_over_start_bid,sweep_share,thin_heavy_share,heavy_fade,heavy_resilient,bid_loss,"
                       "bid_cap_bp,pull_x,fwd30_bp,short_net_bp";
  minutes << header;
  firstHit << header << '\n';
  for (auto name : models)
    minutes << ',' << name;
  for (auto name : models)
    minutes << ",risk_" << name;
  minutes << '\n';
  events << "offset_min," << header << '\n';
  coverageOut << "date,min_obs,max_obs,min_quoted,max_no_bid,usable_minutes\n";
  auto emit = [](std::ostream &o, const Point &r) {
    auto &x = r.x;
    o << r.date << ',' << hhmm(r.m) << ',' << r.obs << ',' << r.quoted << ',' << r.empty << ',' << x[DayRet] << ','
      << x[Ret5] << ',' << r.rel(Bid) << ',' << r.rel(Sell5) << ',' << r.rel(Stress) << ',' << x[Stress] << ','
      << x[PriorStress] << ',' << x[Sweep] << ',' << x[Joint] << ',' << x[Falling] << ',' << x[Resilient] << ','
      << x[Loss] << ',' << x[BidCap] << ',' << r.rel(Pull) << ',';
    if (r.tradable())
      o << r.y[0].target << ',' << -r.y[0].gross - 30 * r.y[0].filled;
    else
      o << ',';
  };
  size_t cursor = 0;
  for (auto &day : days) {
    int lo = N, hi = 0, q = N, empty = 0, n = 0;
    const Point *worst = nullptr;
    bool triggered = false;
    for (auto &r : day) {
      lo = std::min(lo, r.obs);
      hi = std::max(hi, r.obs);
      q = std::min(q, r.quoted);
      empty = std::max(empty, r.empty);
      if (!r.ready)
        continue;
      emit(minutes, r);
      if (r.tradable()) {
        if (!triggered && r.rel(Stress) > 3) {
          emit(firstHit, r);
          firstHit << '\n';
          triggered = true;
        }
        ++n;
        assert(cursor < rows.size() && rows[cursor].point == &r);
        for (double x : rows[cursor].pred)
          minutes << ',' << x;
        for (double x : rows[cursor++].risk)
          minutes << ',' << x;
        if (!worst || r.y[0].target < worst->y[0].target)
          worst = &r;
      } else
        for (int k = 0; k < 2 * P; ++k)
          minutes << ',';
      minutes << '\n';
    }
    coverageOut << day[0].date << ',' << lo << ',' << hi << ',' << q << ',' << empty << ',' << n << '\n';
    // Ex-post event alignment is descriptive only, never an entry filter.
    if (!worst || worst->y[0].target > crash)
      continue;
    for (int offset : {-30, -15, -10, -5, 0, 5, 10, 15, 30}) {
      int m = worst->m + offset;
      if (m < 0 || m >= M || start(m) != start(worst->m) || !day[m].ready)
        continue;
      events << offset << ',';
      emit(events, day[m]);
      events << '\n';
    }
  }
  assert(cursor == rows.size());
  minutes.close();
  events.close();
  coverageOut.close();
  firstHit.close();
  assert(minutes.good() && events.good() && coverageOut.good() && firstHit.good());
}
} // namespace crisis

int main(int argc, char **argv) {
  assert(argc == 2 && "crisis LAST");
  int last = std::stoi(argv[1]);
  assert(last >= 20240101);
  auto path = fs::path("results") / ("crisis_" + std::to_string(last));
  fs::create_directories(path);
  auto days = crisis::load(last);
  auto rows = crisis::walk(days);
  crisis::summarize(rows, days.size(), path);
  crisis::export_rows(days, rows, path);
  std::cout << days.size() << " days " << rows.size() << " eligible minutes " << path << '\n';
}
