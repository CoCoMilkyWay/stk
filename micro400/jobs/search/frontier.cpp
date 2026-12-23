#include "model/bank.hpp"
#include <chrono>
#include <random>
#include <omp.h>

namespace sweep {
constexpr int reps = 32;
using Flips = std::array<float, reps>;
struct Pair {
  uint16_t a, b;
  auto operator<=>(const Pair &) const = default;
};
// A permutation of unordered pairs, without replacement across search budgets.
struct Generator {
  int n;
  int64_t index = 1729, step = 104729, size;
  explicit Generator(int n) : n(n), size(int64_t(n) * (n - 1) / 2) {
    assert(n < 65536);
    while (std::gcd(size, step) != 1)
      ++step;
  }
  Pair next() {
    index = (index + step) % size;
    int b = (1 + std::sqrt(1 + 8. * index)) * .5;
    int a = index - int64_t(b) * (b - 1) / 2;
    assert(a >= 0 && a < b && b < n);
    return {uint16_t(a), uint16_t(b)};
  }
};

struct Fit {
  int n{};
  double gross{}, capped{}, fee{}, ss{};
  void add(double r, double cost) {
    double v = std::clamp(r, -200., 200.);
    ++n;
    gross += r;
    capped += v;
    fee += cost;
    ss += v * v;
  }
  double score(double sum) const { return (std::abs(sum) - fee) / std::sqrt(std::max(1., ss - sum * sum / n)); }
};
struct Pick {
  Pair pair{};
  int side{}, n{};
  double score = -1e9, net{};
  void keep(const Pick &x) {
    if (x.score > score || (x.score == score && x.pair < pair))
      *this = x;
  }
};
struct Board {
  std::vector<std::array<Pick, count>> monthly;
  std::array<double, reps> null{};
  Pick peak;
  int valid{};
  explicit Board(size_t size) : monthly(size) { null.fill(-1e9); }
  void merge(const Board &b) {
    for (size_t i = 0; i < monthly.size(); ++i)
      for (int j = 0; j < count; ++j)
        monthly[i][j].keep(b.monthly[i][j]);
    peak.keep(b.peak);
    valid += b.valid;
    for (int i = 0; i < reps; ++i)
      null[i] = std::max(null[i], b.null[i]);
  }
};
struct Search {
  const Bank &data;
  std::vector<Flips> signs;
  std::vector<std::array<float, 2>> y;
  std::vector<int> group;
  int first{};
  explicit Search(const Bank &b) : data(b), signs(b.days()) {
    std::mt19937 random(8431);
    for (auto &day : signs)
      for (auto &v : day)
        v = random() % 2 ? 1 : -1;
    for (auto &s : b.samples)
      y.push_back({float(s.y[0].gross), float(30 * s.y[0].filled)});
    for (auto &s : b.specs)
      for ([[maybe_unused]] auto c : cuts)
        group.push_back(s.root);
    while (b.dates[b.months[first]] < 20240101)
      ++first;
  }
  uint64_t evaluate(Pair p, Board &board) const {
    Fit fit;
    Flips null{};
    auto a = data.mask(p.a), b = data.mask(p.b);
    int root = (p.a + p.b) % 2 ? group[p.a] : group[p.b];
    uint64_t hash = 1469598103934665603ULL;
    for (int m = 0; m + 1 < int(data.months.size()); ++m) {
      for (int d = data.months[m]; d < data.months[m + 1]; ++d) {
        int pos = a[d].first(b[d]);
        if (pos < 0)
          continue;
        hash = (hash ^ uint64_t(192 * d + pos + 1)) * 1099511628211ULL;
        auto [r, cost] = y[data.offsets[d] + pos];
        fit.add(r, cost);
        auto v = std::clamp(r, -200.f, 200.f);
        for (int k = 0; k < reps; ++k)
          null[k] += v * signs[d][k];
      }
      // Selection for month m+1 is locked before its first return is read.
      if (m + 1 < first || fit.n < std::max(32, data.months[m + 1] / 12))
        continue;
      int side = fit.capped > 0 ? 1 : -1;
      board.monthly[m + 1][root].keep({p, side, fit.n, fit.score(fit.capped), (side * fit.gross - fit.fee) / fit.n});
    }
    if (fit.n < std::max(32, data.days() / 12))
      return 0;
    ++board.valid;
    for (int k = 0; k < reps; ++k)
      board.null[k] = std::max(board.null[k], fit.score(null[k]));
    double best = (std::abs(fit.gross) - fit.fee) / fit.n;
    board.peak.keep({p, fit.gross > 0 ? 1 : -1, fit.n, best, best});
    return hash;
  }
};

struct Performance {
  lab::Summary s;
  double slow{}, peak{}, dd{};
  int longCount{};
  std::vector<double> daily;
  explicit Performance(int n) : daily(n) {}
  void add(int d, const lab::Sample &row, int side) {
    auto t = lab::trade(row, side, 0);
    s.add(t);
    slow += lab::trade(row, side, 0, 2).net();
    peak = std::max(peak, s.net);
    dd = std::max(dd, peak - s.net);
    daily[d] = t.net();
    longCount += side > 0;
  }
  double hac(int lo, int hi) const {
    double var = 0, mu = s.net / (hi - lo);
    for (int lag = 0; lag <= 5; ++lag)
      for (int i = lo + lag; i < hi; ++i)
        var += (lag ? 2 * (1 - lag / 6.) : 1) * (daily[i] - mu) * (daily[i - lag] - mu);
    return var > 0 ? s.net / std::sqrt(var) : 0;
  }
};

struct Reports {
  std::ofstream peaks, stats, picks, trades;
  explicit Reports(const fs::path &path)
      : peaks(path / "peaks.csv"), stats(path / "forward.csv"), picks(path / "selected.csv"),
        trades(path / "trades.csv") {
    peaks << "budget,eligible,unique_paths,peak_mean_net,peak_n,peak_side,peak_a,peak_b,best_score,best_n,best_net,"
             "null_median,null_max,null_p,best_side,best_a,best_b\n";
    stats << "budget,policy,year,days,n,long,win,gross,fee,net,net40,lag2_net,stress_net,total,hac_t,worst,dd\n";
    picks << "budget,month,rank,train_n,score,train_net,side,a,b\n";
    trades << "budget,policy,date,signal,entry,exit,side,target,gross,net,lag2_net,blocked\n";
  }
  void finish() {
    peaks.close();
    stats.close();
    picks.close();
    trades.close();
    assert(peaks.good() && stats.good() && picks.good() && trades.good());
  }
  void write(const Search &search, const Board &board, int budget, size_t unique) {
    auto &b = search.data;
    auto null = board.null;
    std::ranges::sort(null);
    Pick winner;
    for (auto &p : board.monthly.back())
      winner.keep(p);
    auto &peak = board.peak;
    double pvalue = (1 + std::ranges::count_if(null, [&](double v) { return v >= winner.score; })) / (reps + 1.);
    peaks << budget << ',' << board.valid << ',' << unique << ',' << peak.net << ',' << peak.n << ',' << peak.side
          << ',' << b.name(peak.pair.a) << ',' << b.name(peak.pair.b) << ',' << winner.score << ',' << winner.n << ','
          << winner.net << ',' << null[reps / 2] << ',' << null.back() << ',' << pvalue << ',' << winner.side << ','
          << b.name(winner.pair.a) << ',' << b.name(winner.pair.b) << '\n';
    constexpr int policies = 3;
    constexpr const char *policy[] = {"top", "vote", "positive_only"};
    std::vector<std::array<int, policies>> decisions(b.days());
    for (int m = search.first; m + 1 < int(b.months.size()); ++m) {
      auto top = board.monthly[m];
      std::ranges::sort(top, [](auto &x, auto &y) { return x.score == y.score ? x.pair < y.pair : x.score > y.score; });
      int n = 0;
      while (n < 12 && top[n].n) {
        auto &p = top[n++];
        picks << budget << ',' << b.dates[b.months[m]] / 100 << ',' << n << ',' << p.n << ',' << p.score << ',' << p.net
              << ',' << p.side << ',' << b.name(p.pair.a) << ',' << b.name(p.pair.b) << '\n';
      }
      for (int d = b.months[m]; d < b.months[m + 1]; ++d) {
        int votes[192]{};
        for (int j = 0; j < n; ++j) {
          auto p = top[j];
          auto a = b.mask(p.pair.a)[d], c = b.mask(p.pair.b)[d];
          int pos = a.first(c);
          if (pos < 0)
            continue;
          if (!j) {
            decisions[d][0] = p.side * (pos + 1);
            if (p.score > 0)
              decisions[d][2] = decisions[d][0];
          }
          for (int k = 0; k < 3; ++k)
            for (uint64_t u = a.w[k] & c.w[k]; u; u &= u - 1)
              votes[64 * k + std::countr_zero(u)] += p.side;
        }
        for (int i = 0; i < 192; ++i)
          if (std::abs(votes[i]) >= 3) {
            decisions[d][1] = votes[i] > 0 ? i + 1 : -i - 1;
            break;
          }
      }
    }
    for (int j = 0; j < policies; ++j) {
      int begin = b.months[search.first];
      for (int lo = begin, hi;; lo = hi) {
        int year = lo == b.days() ? 0 : b.dates[lo] / 10000;
        if (!year) {
          lo = begin;
          hi = b.days();
        } else {
          hi = lo + 1;
          while (hi < b.days() && b.dates[hi] / 10000 == year)
            ++hi;
        }
        Performance perf(b.days());
        for (int d = lo; d < hi; ++d) {
          int v = decisions[d][j];
          if (!v)
            continue;
          auto &row = b.samples[b.offsets[d] + std::abs(v) - 1];
          assert(row.date == b.dates[d]);
          int side = v > 0 ? 1 : -1;
          perf.add(d, row, side);
          if (!year) {
            auto t = lab::trade(row, side, 0);
            trades << budget << ',' << policy[j] << ',' << row.date << ',' << hhmm(row.m) << ',' << hhmm(row.m + 1)
                   << ',' << hhmm(row.m + 1 + hold) << ',' << side << ',' << t.target << ',' << t.gross << ','
                   << t.net() << ',' << lab::trade(row, side, 0, 2).net() << ',' << t.stuck << '\n';
          }
        }
        auto &s = perf.s;
        stats << budget << ',' << policy[j] << ',' << year << ',' << hi - lo << ',' << s.n << ',' << perf.longCount
              << ',' << s.avg(s.wins) << ',' << s.avg(s.gross) << ',' << s.avg(30 * s.fill) << ',' << s.avg(s.net)
              << ',' << s.avg(s.net - 10 * s.fill) << ',' << s.avg(perf.slow) << ',' << s.avg(s.net - 1000 * s.stuck)
              << ',' << s.net << ',' << perf.hac(lo, hi) << ',' << s.worst << ',' << perf.dd << '\n';
        if (!year)
          break;
      }
    }
    peaks.flush();
    stats.flush();
  }
};

void run(const Bank &bank, int limit, const fs::path &dir, std::string_view family) {
  Search search(bank);
  int split = std::ranges::lower_bound(search.group, priceBegin) - search.group.begin();
  int begin = family == "price" ? split : 0;
  int end = family == "flow" ? split : int(search.group.size());
  Generator gen(end - begin);
  int64_t available = 0;
  for (int i = begin; i < end; ++i)
    if (family == "price" || search.group[i] < priceBegin)
      available += search.group.begin() + end -
                   std::upper_bound(search.group.begin() + i, search.group.begin() + end, search.group[i]);
  assert(limit <= available);
  Board board(bank.months.size());
  Reports out(dir);
  std::vector<uint64_t> hashes;
  int processed = 0;
  for (int budget = 4096;; budget = std::min(limit, budget * 16)) {
    auto start = std::chrono::steady_clock::now();
    std::vector<Board> lanes(omp_get_max_threads(), Board(bank.months.size()));
    while (processed < budget) {
      int n = std::min(262144, budget - processed);
      std::vector<Pair> pairs;
      while (int(pairs.size()) < n) {
        auto p = gen.next();
        p.a += begin;
        p.b += begin;
        if (search.group[p.a] != search.group[p.b] && (family == "price" || search.group[p.a] < priceBegin))
          pairs.push_back(p);
      }
      std::ranges::sort(pairs);
      hashes.resize(processed + n);
#pragma omp parallel for schedule(dynamic, 256)
      for (int i = 0; i < n; ++i)
        hashes[processed + i] = search.evaluate(pairs[i], lanes[omp_get_thread_num()]);
      processed += n;
    }
    for (auto &lane : lanes)
      board.merge(lane);
    auto sorted = hashes;
    std::ranges::sort(sorted);
    auto distinct = std::unique(sorted.begin(), sorted.end()) - sorted.begin() - (sorted.front() == 0);
    out.write(search, board, budget, distinct);
    std::cerr << budget << " pairs, " << distinct << " distinct eligible histories, "
              << std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count() << "s\n";
    if (budget == limit)
      break;
  }
  out.finish();
}
} // namespace sweep

int main(int argc, char **argv) {
  assert((argc == 3 || argc == 4) && "frontier LAST PAIRS [flow|price|mixed]");
  std::string family = argc == 4 ? argv[3] : "mixed";
  assert(family == "flow" || family == "price" || family == "mixed");
  int last = std::stoi(argv[1]), limit = std::stoi(argv[2]);
  assert(limit >= 4096 && limit <= 67108864);
  auto dir = fs::path("results") / ("frontier_" + std::to_string(last) + "_" + std::to_string(limit) +
                                    (family == "mixed" ? "" : "_" + family));
  fs::create_directories(dir);
  sweep::Bank bank(last);
  std::cerr << bank.days() << " days, " << bank.samples.size() << " minutes, " << bank.specs.size() << " features\n";
  sweep::run(bank, limit, dir, family);
}
