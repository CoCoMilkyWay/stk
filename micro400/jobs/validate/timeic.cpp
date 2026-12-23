#include "model/icpanel.hpp"

namespace timing {
constexpr int periods = 12;
constexpr const char *baskets[] = {"price", "liquidity", "joint"};
int category(const std::string &model) {
  if (model.starts_with("price_"))
    return 0;
  if (model.starts_with("combined_") || model.starts_with("all_") || model == "rank_joint")
    return 2;
  return 1;
}
int slot(int m) { return m < 120 ? m / 15 : 6 + (m - 120) / 15; }
int begin(int k) { return k < 6 ? 15 * k : 120 + 15 * (k - 6); }
struct History {
  int n{}, total{}, valid{}, positive{};
  double sum{}, ss{};
  double mean() const { return n ? sum / n : 0; }
  double se() const { return n > 1 ? std::sqrt(std::max(0., ss - sum * sum / n) / n / (n - 1)) : 0; }
  double score(int months) const {
    if (n < 6 || n * 10 < months * 9 || valid * 10 < total * 9)
      return -1e9;
    return mean() - se();
  }
  void add(std::vector<double> &x, std::vector<double> &y, int rows) {
    total += rows;
    valid += x.size();
    if (10 * int(x.size()) < 8 * rows)
      return;
    double rho = spearman(x, y);
    if (!std::isfinite(rho))
      return;
    ++n;
    sum += rho;
    ss += rho * rho;
    positive += rho > 0;
  }
};
struct Candidate {
  int model = -1, k = -1;
  double score = -1e9;
};
void run(const fs::path &dir) {
  Panel p(dir / "signals.csv");
  auto out = dir / "timed";
  fs::create_directories(out);
  std::ofstream summary(out / "rank_ic.csv"), fixed(out / "frozen.csv"), signals(out / "signals.csv");
  summary << "model,first,last,segment,months,minutes,coverage,mean_ric,se,positive,score\n";
  fixed << "month,basket,model,first,last,train_months,train_mean_ric,score\n";
  signals << "date,time,price,liquidity,joint\n" << std::setprecision(9);
  std::vector<std::array<History, periods>> train(p.names.size()), test(p.names.size());
  std::array<Candidate, 3> best{};
  int cutoff = 0;
  for (int mo = 0; mo + 1 < int(p.months.size()); ++mo) {
    int lo = p.months[mo], hi = p.months[mo + 1];
    int month = p.rows[lo].date / 100;
    // Re-pick from completed months only; the 2026 clock/model choice
    // stays fixed at the one made before the first session of January.
    if (lo <= p.validation) {
      best = {};
      cutoff = mo;
      for (int j = 0; j < int(p.names.size()); ++j) {
        auto &winner = best[category(p.names[j])];
        for (int k = 0; k < periods; ++k) {
          double score = train[j][k].score(mo);
          if (score > winner.score)
            winner = {j, k, score};
        }
      }
    }
    for (int c = 0; c < 3; ++c) {
      auto &v = best[c];
      if (v.model < 0)
        continue;
      auto &h = train[v.model][v.k];
      fixed << month << ',' << baskets[c] << ',' << p.names[v.model] << ',' << hhmm(begin(v.k)) << ','
            << hhmm(std::min(begin(v.k) + 14, v.k < 6 ? 86 : 203)) << ',' << h.n << ',' << h.mean() << ',' << v.score
            << '\n';
    }
    std::array<std::vector<int>, periods> slots;
    for (int i = lo; i < hi; ++i) {
      auto &s = p.rows[i];
      int k = slot(s.m);
      assert(k >= 0 && k < periods);
      slots[k].push_back(i);
      signals << s.date << ',' << hhmm(s.m);
      for (auto &v : best)
        signals << ',' << (v.k == k ? p.scores[v.model][i] : NAN);
      signals << '\n';
    }
    for (int j = 0; j < int(p.names.size()); ++j)
      for (int k = 0; k < periods; ++k) {
        std::vector<double> x, y;
        for (int i : slots[k])
          if (std::isfinite(p.scores[j][i])) {
            x.push_back(p.scores[j][i]);
            y.push_back(p.rows[i].y[0].target);
          }
        auto &h = (lo < p.validation ? train : test)[j][k];
        h.add(x, y, slots[k].size());
      }
  }
  for (int j = 0; j < int(p.names.size()); ++j)
    for (int k = 0; k < periods; ++k) {
      auto dump = [&](const History &h, const char *segment, int months) {
        if (!h.n)
          return;
        summary << p.names[j] << ',' << hhmm(begin(k)) << ',' << hhmm(std::min(begin(k) + 14, k < 6 ? 86 : 203)) << ','
                << segment << ',' << h.n << ',' << h.valid << ',' << double(h.valid) / h.total << ',' << h.mean() << ','
                << h.se() << ',' << double(h.positive) / h.n << ',' << h.score(months) << '\n';
      };
      dump(train[j][k], "validation", cutoff);
      dump(test[j][k], "2026", int(p.months.size()) - 1 - cutoff);
    }
  summary.close();
  signals.close();
  fixed.close();
  assert(summary.good() && signals.good() && fixed.good());
}
} // namespace timing
int main(int argc, char **argv) {
  assert(argc == 2 && "timeic CHECKPOINT");
  timing::run(argv[1]);
}
