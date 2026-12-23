#include "model/bank.hpp"
#include <chrono>
#include <ctime>
#include <omp.h>
#include <random>

namespace ic {
using namespace sweep;
using Clock = std::chrono::steady_clock;
constexpr int rootsN = count + cohorts::D + cohorts::C + cohorts::P;
constexpr int MaxMonths = 60, missing = -2048, limit = 480;
enum Family { Price, Flow, Diffusion, Inventory, Selling, Liquidity, Combined, All, Families };
constexpr const char *family[] = {"price", "book", "diffusion", "inventory", "selling", "liquidity", "combined", "all"};
constexpr const char *opNames[] = {"one",       "add",   "subtract", "min",        "max",           "x2plus",
                                   "x2minus",   "lower", "upper",    "abs_weight", "signed_weight", "sum3",
                                   "contrast3", "min3",  "max3",     "switch",     "strength",      "abs_spread"};
struct Formula {
  int a{}, b{}, c{}, op{};
  auto operator<=>(const Formula &) const = default;
  std::string name(const Bank &data) const {
    auto key = [&](int k) { return data.specs[k].name(); };
    auto v = key(a);
    if (!op)
      return v;
    v = std::string(opNames[op]) + "(" + v + ";" + key(b);
    if (op >= 11)
      v += ";" + key(c);
    return v + ")";
  }
};
struct View {
  const int8_t *a, *b, *c;
  int op;
  View(const Bank &data, Formula f) : a(data.z[f.a].data()), b(data.z[f.b].data()), c(data.z[f.c].data()), op(f.op) {}
  template <int O> int value(int i) const {
    int x = a[i], y = b[i], z = c[i];
    if (x == -128 || (O && y == -128) || (O >= 11 && z == -128))
      return missing;
    if constexpr (O == 0)
      return x;
    if constexpr (O == 1)
      return x + y;
    if constexpr (O == 2)
      return x - y;
    if constexpr (O == 3)
      return std::min(x, y);
    if constexpr (O == 4)
      return std::max(x, y);
    if constexpr (O == 5)
      return 2 * x + y;
    if constexpr (O == 6)
      return 2 * x - y;
    if constexpr (O == 7)
      return x + std::min(y, 0);
    if constexpr (O == 8)
      return x + std::max(y, 0);
    if constexpr (O == 9)
      return x * (24 + std::min(72, std::abs(y))) / 24;
    if constexpr (O == 10)
      return x * std::clamp(y, -96, 96) / 24;
    if constexpr (O == 11)
      return x + y + z;
    if constexpr (O == 12)
      return x + y - z;
    if constexpr (O == 13)
      return std::min({x, y, z});
    if constexpr (O == 14)
      return std::max({x, y, z});
    if constexpr (O == 15)
      return z > 0 ? x : y;
    if constexpr (O == 16)
      return (x - y) * (24 + std::min(24, std::abs(z))) / 24;
    if constexpr (O == 17)
      return x + std::abs(y - z);
  }
  template <int O = 0, class F> void visit(F &&f) const {
    if (op == O)
      f([&](int i) { return value<O>(i); });
    else if constexpr (O + 1 < int(std::size(opNames)))
      visit<O + 1>(f);
    else
      assert(false);
  }
};
struct Pick {
  Formula f;
  double score = -1, mean{};
  int n{};
  bool better(const Pick &p) const { return score > p.score || (score == p.score && f < p.f); }
  void merge(const Pick &p) {
    if (p.better(*this))
      *this = p;
  }
};
struct Track {
  std::array<Pick, rootsN> best{};
};
struct Board {
  std::vector<Track> picks;
  long long valid{};
  explicit Board(int months) : picks((months + 1) * Families) {}
  Track &at(int m, int f) { return picks[m * Families + f]; }
  void merge(const Board &b) {
    for (size_t i = 0; i < picks.size(); ++i)
      for (int j = 0; j < rootsN; ++j)
        picks[i].best[j].merge(b.picks[i].best[j]);
    valid += b.valid;
  }
};
int category(int root) {
  if (root < priceBegin)
    return Flow;
  if (root < count)
    return Price;
  if (root < count + cohorts::D)
    return Diffusion;
  if (root < count + cohorts::D + cohorts::C)
    return Inventory;
  return Selling;
}
struct Engine {
  Bank b;
  int months, first{};
  std::vector<int> offset, rankY;
  std::array<std::vector<int>, 5> universe;
  explicit Engine(int last) : b(last, true), months(b.months.size() - 1), rankY(b.samples.size()) {
    assert(months < MaxMonths);
    while (b.dates[b.months[first]] < 20240101)
      ++first;
    for (int m : b.months)
      offset.push_back(b.offsets[m]);
    for (int k = 0; k < int(b.specs.size()); ++k)
      universe[category(b.specs[k].root)].push_back(k);
    // Twice the average rank, centered. Only absolute 30-minute returns
    // enter label ranks. No trade, execution filter, fee or P&L here.
    for (int m = 0; m < months; ++m) {
      int n = offset[m + 1] - offset[m];
      std::vector<int> idx(n);
      std::iota(idx.begin(), idx.end(), offset[m]);
      auto y = [&](int i) { return b.samples[i].y[0].target; };
      std::ranges::sort(idx, {}, y);
      for (int lo = 0, hi; lo < n; lo = hi) {
        hi = lo + 1;
        while (hi < n && y(idx[hi]) == y(idx[lo]))
          ++hi;
        for (int j = lo; j < hi; ++j)
          rankY[idx[j]] = lo + hi - n;
      }
    }
  }
  Formula generate(std::mt19937 &rng, int focus) const {
    auto draw = [&](int k) {
      auto &u = universe[k];
      return u[rng() % u.size()];
    };
    int g = focus < 5 ? focus : 1 + rng() % 4, h = g, j = g;
    if (focus == Liquidity) {
      h = 1 + (g + rng() % 3) % 4;
      j = 1 + rng() % 4;
    }
    if (focus == Combined) {
      h = Price;
      j = rng() % 5;
    }
    int op = 1 + rng() % (std::size(opNames) - 1);
    int a = draw(g), b1 = draw(h), c = op >= 11 ? draw(j) : a;
    while (b1 == a)
      b1 = draw(h);
    if (op >= 11)
      while (c == a || c == b1)
        c = draw(j);
    if ((op == 1 || op == 3 || op == 4 || op == 11 || op == 12 || op == 13 || op == 14) && a > b1)
      std::swap(a, b1);
    if (op == 11 || op == 13 || op == 14) {
      if (c < b1)
        std::swap(c, b1);
      if (a > b1)
        std::swap(a, b1);
    }
    return {a, b1, c, op};
  }
  // Rank the factor on its available minutes with a counting sort. The
  // target rank is fixed on all eligible minutes of the calendar month.
  template <class F> double ic(int m, F value) const {
    struct Bin {
      int n{}, sum{};
    };
    Bin hist[2 * limit + 1]{};
    int n = 0;
    int64_t yy = 0, sy = 0;
    for (int i = offset[m]; i < offset[m + 1]; ++i) {
      int x = value(i);
      if (x == missing)
        continue;
      auto &h = hist[limit + x];
      int y = rankY[i];
      ++h.n;
      h.sum += y;
      sy += y;
      yy += int64_t(y) * y;
      ++n;
    }
    if (n * 5 < 3 * (offset[m + 1] - offset[m]))
      return NAN;
    int64_t xx = 0, xy = 0;
    int start = -n;
    for (auto h : hist)
      if (h.n) {
        int64_t r = start + h.n;
        xx += h.n * r * r;
        xy += h.sum * r;
        start += 2 * h.n;
      }
    double vy = yy - double(sy) * sy / n;
    if (!xx || vy <= 0)
      return NAN;
    return xy / std::sqrt(xx * vy);
  }
  void evaluate(Formula f, int group, Board &out) const {
    int root = b.specs[f.a].root;
    if (group == Combined && category(root) == Price)
      root = b.specs[f.b].root;
    if (group == Combined && category(root) == Price)
      root = b.specs[f.c].root;
    double sum = 0, ss = 0;
    int n = 0;
    View(b, f).visit([&](auto value) {
      for (int m = 0; m < months; ++m) {
        double rho = ic(m, value);
        if (std::isfinite(rho)) {
          ++n;
          sum += rho;
          ss += rho * rho;
        }
        if (m + 1 < first || n < 6 || n * 5 < 4 * (m + 1))
          continue;
        double mean = sum / n;
        // Conservative single-IC objective: penalize month-to-month noise.
        double score = std::abs(mean) - std::sqrt(std::max(0., ss / n - mean * mean) / (n - 1));
        Pick p{f, score, mean, n};
        out.at(m + 1, group).best[root].merge(p);
        out.at(m + 1, All).best[root].merge(p);
        if (m + 1 == months)
          ++out.valid;
      }
    });
  }
  void batch(Board &board, int cycle, int size) const {
    std::vector<Board> lanes(omp_get_max_threads(), Board(months));
#pragma omp parallel for schedule(dynamic, 16)
    for (int i = 0; i < size; ++i) {
      auto &lane = lanes[omp_get_thread_num()];
      if (cycle == 0)
        evaluate({i, i, i, 0}, category(b.specs[i].root), lane);
      else {
        std::mt19937 rng(12013u + uint32_t(cycle) * 1000003u + i);
        int group = i % All;
        evaluate(generate(rng, group), group, lane);
      }
    }
    for (auto &v : lanes)
      board.merge(v);
  }
  // Re-score the previous 60 days with the coefficients frozen at month
  // start. Only those past feature values calibrate tradable percentiles.
  void snapshot(Board &board, const fs::path &dir, int cycle) const {
    auto path = dir / std::to_string(cycle);
    fs::create_directories(path);
    std::ofstream picks(path / "picks.csv"), scores(path / "scores.csv");
    picks << "month,family,rank,formula,history,mean_ric,objective\n";
    scores << "date,time";
    for (auto g : family)
      scores << ',' << g << "_one," << g << "_blend";
    scores << '\n';
    for (int m = first; m <= months; ++m) {
      int month = m == months ? 0 : b.dates[b.months[m]] / 100;
      int start = offset[m], end = m == months ? start : offset[m + 1];
      int past = b.offsets[std::max(0, b.months[m] - 60)];
      std::vector<std::array<double, 2 * Families>> result(end - start);
      for (auto &row : result)
        row.fill(NAN);
      for (int g = 0; g < Families; ++g) {
        auto best = board.at(m, g).best;
        std::ranges::sort(best, [](const Pick &a, const Pick &b) { return a.better(b); });
        std::vector<double> sums(end - past), weight(end - past);
        int used = 0;
        for (auto &p : best) {
          if (used >= 12 || !p.n)
            break;
          ++used;
          picks << month << ',' << family[g] << ',' << used << ',' << p.f.name(b) << ',' << p.n << ',' << p.mean << ','
                << p.score << '\n';
          if (!month)
            continue;
          View(b, p.f).visit([&](auto value) {
            int sign = p.mean < 0 ? -1 : 1;
            int hist[2 * limit + 1]{}, n = 0;
            for (int i = past; i < start; ++i) {
              int v = value(i);
              if (v != missing) {
                ++hist[limit + sign * v];
                ++n;
              }
            }
            if (!n)
              return;
            double pct[2 * limit + 1];
            int before = 0;
            for (int i = 0; i <= 2 * limit; ++i) {
              pct[i] = (before + .5 * hist[i]) / n;
              before += hist[i];
            }
            for (int i = past; i < end; ++i) {
              int v = value(i);
              double rank = v == missing ? NAN : pct[limit + sign * v];
              if (used == 1 && i >= start)
                result[i - start][2 * g] = rank;
              if (std::isfinite(rank)) {
                sums[i - past] += std::abs(p.mean) * rank;
                weight[i - past] += std::abs(p.mean);
              }
            }
          });
        }
        if (!month)
          continue;
        std::vector<double> history;
        for (int i = 0; i < start - past; ++i)
          if (weight[i])
            history.push_back(sums[i] / weight[i]);
        std::ranges::sort(history);
        for (int i = start; i < end; ++i) {
          auto &v = result[i - start][2 * g + 1];
          if (!used)
            result[i - start][2 * g] = NAN;
          v = NAN;
          if (!weight[i - past] || history.empty())
            continue;
          auto z = std::ranges::equal_range(history, sums[i - past] / weight[i - past]);
          v = ((z.begin() - history.begin()) + .5 * z.size()) / history.size();
        }
      }
      for (int i = start; i < end; ++i) {
        auto &s = b.samples[i];
        scores << s.date << ',' << hhmm(s.m);
        for (double x : result[i - start])
          scores << ',' << std::setprecision(9) << x;
        scores << '\n';
      }
    }
    scores.close();
    picks.close();
    assert(scores.good() && picks.good());
  }
};
} // namespace ic

int main(int argc, char **argv) {
  using namespace ic;
  assert(argc == 5 && "icsearch LAST MIN_SECONDS BATCH RUN_NAME");
  int last = std::stoi(argv[1]), seconds = std::stoi(argv[2]), batch = std::stoi(argv[3]);
  auto dir = fs::path("results") / argv[4];
  assert(!fs::exists(dir) && seconds >= 0 && batch > 0);
  Engine e(last);
  Board all(e.months);
  fs::create_directories(dir);
  std::ofstream log(dir / "progress.csv");
  log << "cycle,epoch,seconds,expressions,eligible\n";
  auto start = Clock::now();
  log << -1 << ',' << std::time(nullptr) << ",0,0,0" << std::endl;
  long long total = 0;
  for (int cycle = 0;; ++cycle) {
    int size = cycle ? batch : e.b.specs.size();
    e.batch(all, cycle, size);
    total += size;
    double elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    bool done = elapsed >= seconds;
    if (done || (cycle & (cycle - 1)) == 0) {
      e.snapshot(all, dir, cycle);
      std::cerr << cycle << " " << total << " expressions " << elapsed << "s\n";
    }
    log << cycle << ',' << std::time(nullptr) << ',' << std::fixed << std::setprecision(3) << elapsed << ',' << total
        << ',' << all.valid << std::endl;
    assert(log.good());
    if (done)
      break;
  }
}
