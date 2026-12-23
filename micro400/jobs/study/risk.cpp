#include "signal/cohorts.hpp"
#include "data/daily.hpp"
#include "model/model.hpp"
#include "signal/pressure.hpp"
#include <deque>

namespace risk {
using namespace crisis;
using lab::Ridge;
using Vec = Ridge::Vec;
constexpr int windows[] = {5, 20, 60};
constexpr int sources[] = {0, 1, 2, 4, 8, 16, 1 | 2 | 4, 1 | 2 | 4 | 8 | 16};
constexpr const char *names[] = {"price", "cost", "diffusion", "selling", "book", "asymmetry", "cross", "full"};
constexpr int models = std::size(sources);
struct Context {
  double ret[3]{}, vol[3]{}, breadth[3]{}, draw[3]{};
};
struct Observation {
  const Point *r;
  Context prev;
  double open{}, high{}, low{}, rv{}, absMean{};
  cohorts::Features x;
};
struct Forecast {
  double ret{}, drop{}, jump{};
};
struct Record {
  int d;
  Observation state;
  std::array<Forecast, models> estimates{};
};
using Rows = std::vector<Record>;

Rows collect(const Schema &schema, const fs::path &bar, const std::vector<Session> &days) {
  auto begin = std::ranges::lower_bound(schema.days, days.front()[0].date) - schema.days.begin();
  assert(begin >= 61);
  std::vector<std::vector<float>> adj(days.size() + 60);
#pragma omp parallel for schedule(dynamic)
  for (int d = 0; d < int(adj.size()); ++d) {
    auto date = std::to_string(schema.days[begin - 61 + d]);
    Daily col(schema, bar / date.substr(0, 4) / date.substr(4, 2) / date.substr(6) / "features_L_1day.bin");
    auto close = col("close_adj_day");
    adj[d].resize(schema.ids.back() + 1);
    for (size_t i = 0; i < close.size(); ++i)
      adj[d][schema.ids[i]] = close[i];
  }
  Rows rows;
  auto tape = std::make_unique<Tape>();
  for (int d = 0; d < int(days.size()); ++d) {
    auto &day = days[d];
    int date = day[0].date;
    assert(date == schema.days[begin + d]);
    if (!std::ranges::any_of(day, &Point::tradable))
      continue;
    cohorts::Frame cross;
    std::ifstream in(cohorts::path(date), std::ios::binary), t(cache(date), std::ios::binary);
    read_at(in, 0, &cross, sizeof cross);
    read_at(t, 0, tape.get(), sizeof(Tape));
    assert(tape->stamp == cross.stamp && date == tape->stamp.date && schema.days[begin + d - 1] == tape->stamp.prev);
    Context context;
    // Reconstruct the current basket's past returns, not the realized
    // constituents of a future rebalanced basket.
    for (int w = 0; w < 3; ++w) {
      int n = 0;
      for (auto &s : tape->stocks) {
        auto id = s.id;
        int end = d + 60;
        double a = adj[end - windows[w]][id], b = adj[end][id], peak = b;
        if (!(a > 0 && b > 0))
          continue;
        double rv = 0;
        int valid = 0;
        for (int j = end - windows[w] + 1; j <= end; ++j) {
          double p = adj[j][id], last = adj[j - 1][id];
          if (!(p > 0 && last > 0))
            continue;
          peak = std::max(peak, p);
          rv += std::pow(p / last - 1, 2);
          ++valid;
        }
        if (valid < windows[w] / 2)
          continue;
        ++n;
        context.ret[w] += b / a - 1;
        context.vol[w] += std::sqrt(rv / valid);
        context.breadth[w] += b > a;
        context.draw[w] += b / std::max(peak, a) - 1;
      }
      assert(n >= 300);
      context.ret[w] /= n;
      context.vol[w] /= n;
      context.breadth[w] /= n;
      context.draw[w] /= n;
    }
    double high = -1e6, low = 1e6, rv = 0, abs = 0;
    int n = 0;
    for (auto &r : day) {
      if (!r.valid)
        continue;
      high = std::max(high, r.x[DayRet]);
      low = std::min(low, r.x[DayRet]);
      if (r.m > 0) {
        rv += std::pow(r.x[Ret1], 2);
        abs += std::abs(r.x[Ret1]);
        ++n;
      }
      if (r.tradable())
        rows.push_back({d,
                        {&r, context, day[0].valid ? day[0].x[DayRet] : 0., high, low, std::sqrt(rv / std::max(1, n)),
                         abs / std::max(1, n), cross.x[r.m]}});
    }
  }
  return rows;
}
Vec features(const Observation &a, int mask) {
  auto &r = *a.r;
  auto &x = r.x;
  double day = x[DayRet], ret = x[Ret5], r15 = x[Ret15], vol = x[Vol];
  int age = r.m - start(r.m);
  Vec v = {1.,
           double(r.m < 5),
           double(r.m < 15),
           double(r.m < 30),
           double(r.m >= 120),
           double(r.m >= 120 && age < 10),
           std::log1p(age),
           day / 120,
           ret / 30,
           x[Ret1] / 12,
           r15 / 55,
           (x[Down] - .5) / .15,
           vol / 15,
           std::abs(day) / 120,
           std::abs(ret) / 30,
           std::abs(r15) / 55,
           std::abs(x[Ret1]) / 12,
           a.open / 100,
           std::abs(a.open) / 100,
           (day - a.open) / 100,
           (a.high - day) / 60,
           (day - a.low) / 60,
           (a.high - a.low) / 120,
           a.rv / 12,
           a.absMean / 8,
           std::max(0., -day - 100) / 120,
           std::max(0., day - 100) / 120,
           vol / std::max(1., r.normal[Vol])};
  for (int j = 0; j < 3; ++j) {
    auto &p = a.prev;
    v.insert(v.end(), {10 * p.ret[j], 10 * std::abs(p.ret[j]), 30 * p.vol[j], (p.breadth[j] - .5) * 3, p.draw[j] * 10,
                       std::abs(p.breadth[j] - .5) * 3});
  }
  auto q = a.x.data(), c = q + cohorts::D, f = c + cohorts::C;
  if (mask & 1)
    v.insert(v.end(),
             {c[0] * 3, c[1] * 3, c[2] * 3, c[3] * 3, c[4] * 8, c[5] * 10, c[6] * 10, c[7] * 3, c[8] * 4, c[9] * 3,
              c[10] * 3, c[11] * 3, c[14] * 3, c[15] * 3, c[18] * 8, c[19] * 8, c[21] * 6, c[22] * 6});
  if (mask & 2)
    v.insert(v.end(), {q[0] * 4, q[1] * 3, q[6] * 6, q[7] * 12, q[8] * 15, q[9] * 15, q[10] * 20, q[14] * 10, q[15] * 6,
                       q[16] * 6, q[17] * 6, q[18] * 8, q[19] * 20, q[20] * 3, q[22] * 6, q[25] * 12, q[27] * 12});
  if (mask & 4)
    v.insert(v.end(), {f[6] * 12, f[7] * 12, f[8] * 10, f[9] * 10, f[12] * 5, f[13] * 5, f[16] * 20, f[17] * 20,
                       f[21] * 10, f[22] * 10, f[25] * 6, f[28] * 12, f[29] * 12, f[31] * 12, f[37] * 12, f[38] * 12});
  if (mask & 8)
    v.insert(v.end(), {std::log(r.rel(Bid)) * 2, std::log(std::max(.01, r.rel(Sell5))) * 2,
                       std::log(std::max(.01, r.rel(Stress))) * 2, x[Sweep] * 3, x[Loss] * 10, x[Joint] * 10,
                       x[Empty] * 50, x[Resilient] * 12, r.bidChange * 3, r.sellChange * 3, r.persistent * .5});
  if (mask & 16) {
    double gap = c[0] - .5;
    v.insert(v.end(), {gap * gap * 8, gap * ret / 12, gap * day / 70, gap * q[6] * 12, q[6] * f[6] * 60,
                       q[6] * c[3] * 12, q[6] * c[0] * 12, q[18] * c[3] * 15, q[18] * c[0] * 15, q[10] * gap * 50,
                       c[3] * r.stressChange * 4, c[0] * r.stressChange * 4});
  }
  for (double &z : v) {
    assert(std::isfinite(z));
    z = std::clamp(z, -5., 5.);
  }
  return v;
}
void fit(Rows &rows, int k) {
  auto first = features(rows.front().state, sources[k]);
  Ridge model(first.size());
  Vec neg(model.p), pos(model.p);
  for (size_t i = 0, end; i < rows.size(); i = end) {
    int month = rows[i].state.r->date / 100;
    end = i + 1;
    while (end < rows.size() && rows[end].state.r->date / 100 == month)
      ++end;
    Vec ret, down, up;
    if (month >= 202307) {
      ret = model.fit();
      model.rhs.swap(neg);
      down = model.fit();
      model.rhs.swap(neg);
      model.rhs.swap(pos);
      up = model.fit();
      model.rhs.swap(pos);
    }
    for (size_t j = i; j < end; ++j) {
      auto &r = rows[j];
      auto v = features(r.state, sources[k]);
      auto pred = [&](const Vec &a) { return std::inner_product(v.begin(), v.end(), a.begin(), 0.); };
      if (!ret.empty())
        r.estimates[k] = {pred(ret), pred(down), pred(up)};
      double y = r.state.r->y[0].target;
      model.add(v, y);
      if (std::abs(y) >= 100) {
        auto &rhs = y < 0 ? neg : pos;
        for (int t = 0; t < model.p; ++t)
          rhs[t] += 100 * v[t];
      }
    }
  }
}
void save(const Rows &rows, const fs::path &path) {
  std::ofstream out(path);
  out << "date,time,target,day,ret5,ret15,vol,rv,prior5,prior20,dd20,prior_vol,profit,profit_skew,crowd,panic_hit,"
         "pressure";
  for (auto name : names)
    out << ",ret_" << name << ",down_" << name << ",up_" << name;
  out << '\n';
  for (auto &v : rows) {
    auto &a = v.state;
    auto &r = *a.r;
    if (r.date < 20230701)
      continue;
    out << r.date << ',' << hhmm(r.m) << ',' << r.y[0].target << ',' << r.x[DayRet] << ',' << r.x[Ret5] << ','
        << r.x[Ret15] << ',' << r.x[Vol] << ',' << a.rv << ',' << a.prev.ret[0] << ',' << a.prev.ret[1] << ','
        << a.prev.draw[1] << ',' << a.prev.vol[1] << ',' << a.x[cohorts::D] << ',' << a.x[cohorts::D + cohorts::C + 6]
        << ',' << a.x[6] << ',' << a.x[cohorts::D + cohorts::C + 22] << ',' << r.rel(Stress);
    for (auto &p : v.estimates)
      out << ',' << p.ret << ',' << p.drop << ',' << p.jump;
    out << '\n';
  }
  out.close();
  assert(out.good());
}
} // namespace risk
int main(int argc, char **argv) {
  assert(argc == 4 && "risk BAR AXIS LAST");
  int last = std::stoi(argv[3]);
  auto days = crisis::load(last);
  auto rows = risk::collect(Schema(argv[1], argv[2]), argv[1], days);
#pragma omp parallel for schedule(dynamic)
  for (int k = 0; k < risk::models; ++k)
    risk::fit(rows, k);
  risk::save(rows, "results/risk_" + std::to_string(last) + ".csv");
}
