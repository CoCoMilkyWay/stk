#include "model/icpanel.hpp"

namespace timing {
struct Book {
  lab::Summary trades;
  double slow{}, target{}, peak{}, drawdown{};
  std::vector<double> daily;
  int minutes{};
  double allTarget{};
  double hac() const {
    double mu = trades.net / daily.size(), v = 0;
    for (int lag = 0; lag <= 5; ++lag)
      for (int j = lag; j < int(daily.size()); ++j)
        v += (lag ? 2 * (1. - lag / 6.) : 1) * (daily[j] - mu) * (daily[j - lag] - mu);
    return v > 0 ? trades.net / std::sqrt(v) : 0;
  }
  void add(const lab::Sample &row, double score) {
    auto t = lab::trade(row, -1, score);
    trades.add(t);
    target += t.target;
    slow += lab::trade(row, -1, score, 2).net();
    peak = std::max(peak, trades.net);
    drawdown = std::max(drawdown, peak - trades.net);
    daily.back() = t.net();
  }
};
void report(const fs::path &dir) {
  assert(fs::exists(dir / "frozen.csv") && fs::exists(dir / "rank_ic.csv"));
  Panel p(dir / "signals.csv");
  std::ofstream summary(dir / "short.csv"), trades(dir / "trades.csv"), groups(dir / "groups.csv");
  groups << "model,period,group,minutes,mean_target,down_100,up_100\n";
  trades << "model,tail,date,signal,entry,exit,score,target,gross,fee,net,lag2,fill,blocked\n";
  summary << "model,period,tail,days,minutes,all_target,trades,first_target,gross,fee,net,hac_t,win,lag2,net40,blocked,"
             "stress,fill,worst,drawdown,total\n";
  for (int k = 0; k < int(p.names.size()); ++k) {
    auto &key = p.names[k];
    auto &x = p.scores[k];
    auto run = [&](const char *period, int start, int stop) {
      constexpr double cuts[] = {.05, .025, .01, .0025};
      std::array<Book, 4> books;
      struct Bucket {
        int n{}, down{}, up{};
        double y{};
      };
      std::array<Bucket, 20> buckets{};
      for (int d = 0; d + 1 < int(p.days.size()); ++d) {
        int date = p.rows[p.days[d]].date;
        if (date < start || date >= stop)
          continue;
        bool used[4]{};
        for (auto &a : books)
          a.daily.push_back(0.);
        for (int i = p.days[d]; i < p.days[d + 1]; ++i) {
          if (!std::isfinite(x[i]))
            continue;
          auto &s = p.rows[i];
          double y = s.y[0].target;
          auto &b = buckets[std::min(19, int(x[i] * 20.))];
          b.n++;
          b.down += y <= -100;
          b.up += y >= 100;
          b.y += y;
          for (int j = 0; j < 4; ++j)
            if (x[i] < cuts[j]) {
              auto &a = books[j];
              ++a.minutes;
              a.allTarget += y;
              if (used[j])
                continue;
              used[j] = true;
              a.add(s, x[i]);
              if (!start) {
                auto t = lab::trade(s, -1, x[i]);
                trades << key << ',' << cuts[j] << ',' << s.date << ',' << hhmm(s.m) << ',' << hhmm(s.m + 1) << ','
                       << hhmm(s.m + 1 + hold) << ',' << x[i] << ',' << y << ',' << t.gross << ',' << 30 * t.fill << ','
                       << t.net() << ',' << lab::trade(s, -1, x[i], 2).net() << ',' << t.fill << ',' << t.stuck << '\n';
              }
            }
        }
      }
      for (int j = 0; j < 20; ++j) {
        auto &b = buckets[j];
        if (b.n)
          groups << key << ',' << period << ',' << j + 1 << ',' << b.n << ',' << b.y / b.n << ','
                 << double(b.down) / b.n << ',' << double(b.up) / b.n << '\n';
      }
      for (int j = 0; j < 4; ++j) {
        auto &a = books[j];
        auto &s = a.trades;
        if (!s.n)
          continue;
        summary << key << ',' << period << ',' << cuts[j] << ',' << a.daily.size() << ',' << a.minutes << ','
                << a.allTarget / a.minutes << ',' << s.n << ',' << s.avg(a.target) << ',' << s.avg(s.gross) << ','
                << s.avg(30 * s.fill) << ',' << s.avg(s.net) << ',' << a.hac() << ',' << s.avg(s.wins) << ','
                << s.avg(a.slow) << ',' << s.avg(s.net - 10 * s.fill) << ',' << s.avg(s.stuck) << ','
                << s.avg(s.net - 1000 * s.stuck) << ',' << s.avg(s.fill) << ',' << s.worst << ',' << a.drawdown << ','
                << s.net << '\n';
      }
    };
    run("2024", 20240101, 20250101);
    run("2025", 20250101, 20260101);
    run("2026", 20260101, 20270101);
    run("validation", 20240101, 20260101);
    run("all", 0, 20270101);
  }
  summary.close();
  groups.close();
  trades.close();
  assert(summary.good() && groups.good() && trades.good());
}
} // namespace timing

int main(int argc, char **argv) {
  assert(argc == 2 && "shorttail CHECKPOINT");
  timing::report(argv[1]);
}
