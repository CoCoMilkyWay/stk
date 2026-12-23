#include "model/bank.hpp"
#include <chrono>
#include <ctime>
#include <omp.h>
#include <random>

namespace trial {
using namespace sweep;
using Clock = std::chrono::steady_clock;
constexpr int firstYear = 2024;
constexpr int tiers = 4;
enum Source { Price, Book, Spread, Cost, Realized, Groups };
constexpr const char *names[] = {
    "price",           "book_price",          "diffusion",          "inventory",          "realized",
    "diffusion_price", "inventory_price",     "realized_price",     "diffusion_book",     "inventory_book",
    "realized_book",   "diffusion_inventory", "diffusion_realized", "inventory_realized", "joint",
    "matched"};
constexpr Source inputs[][3] = {
    {Price, Price, Price},          {Book, Price, Book},    {Spread, Spread, Spread},  {Cost, Cost, Cost},
    {Realized, Realized, Realized}, {Spread, Price, Price}, {Cost, Price, Price},      {Realized, Price, Price},
    {Spread, Book, Book},           {Cost, Book, Book},     {Realized, Book, Book},    {Spread, Cost, Spread},
    {Spread, Realized, Spread},     {Cost, Realized, Cost}, {Spread, Realized, Price}, {Cost, Book, Price}};
constexpr int families = std::size(inputs);
static_assert(std::size(names) == families);
Source source(int root) {
  if (root < priceBegin)
    return Book;
  if (root < count)
    return Price;
  if (root < count + cohorts::D)
    return Spread;
  if (root < count + cohorts::D + cohorts::C)
    return Cost;
  return Realized;
}
struct Rule {
  int a, b, c;
  auto operator<=>(const Rule &) const = default;
};
struct Pick {
  double score = -1e9;
  Rule rule{};
  int side{}, n{};
  void merge(const Pick &p) {
    if (p.score > score || (p.score == score && p.rule < rule))
      *this = p;
  }
};
struct Board {
  static constexpr int maxMonths = 60;
  std::array<Pick, maxMonths> pick{};
  long long valid{};
  void merge(const Board &b) {
    for (int i = 0; i < maxMonths; ++i)
      pick[i].merge(b.pick[i]);
    valid += b.valid;
  }
};
struct Slice {
  int n{};
  double gross{}, fee{}, ss{};
  void add(double v, double cost) {
    ++n;
    gross += v;
    fee += cost;
    ss += v * v;
  }
  Slice operator-(const Slice &b) const { return {n - b.n, gross - b.gross, fee - b.fee, ss - b.ss}; }
  double t(int side) const { return (side * gross - fee) / std::sqrt(std::max(1., ss - gross * gross / n)); }
};
struct Config {
  int legs, window, period, score;
};
constexpr const char *sessions[] = {"all", "open", "late_am", "pm"};
struct Masked {
  const Bits *a, *b, *c;
  int first(int d, const Bits &mask) const {
    for (int k = 0; k < 3; ++k) {
      uint64_t v = mask.w[k] & a[d].w[k] & b[d].w[k];
      if (c)
        v &= c[d].w[k];
      if (v)
        return 64 * k + std::countr_zero(v);
    }
    return -1;
  }
};

struct Experiment {
  Bank b;
  std::array<std::vector<int>, Groups> gates;
  std::array<std::vector<Bits>, 4> slots;
  std::vector<float> y, fee;
  int first = 0, months;
  explicit Experiment(int last) : b(last, true), months(b.months.size() - 1) {
    assert(months < Board::maxMonths);
    while (b.dates[b.months[first]] < firstYear * 10000)
      ++first;
    for (int k = 0; k < int(b.specs.size()); ++k)
      for (int t = 0; t < tails; ++t)
        gates[source(b.specs[k].root)].push_back(k * tails + t);
    for (auto &v : slots)
      v.resize(b.days());
    for (int d = 0; d < b.days(); ++d) {
      for (int i = b.offsets[d]; i < b.offsets[d + 1]; ++i) {
        auto &s = b.samples[i];
        int pos = i - b.offsets[d];
        slots[0][d].set(pos);
        slots[s.m < 20 ? 1 : s.m < 120 ? 2 : 3][d].set(pos);
        y.push_back(std::clamp(s.y[0].gross, -180., 180.));
        fee.push_back(30 * s.y[0].filled);
      }
    }
  }
  Masked mask(Rule r) const { return {b.mask(r.a), b.mask(r.b), r.c < 0 ? nullptr : b.mask(r.c)}; }
  Rule draw(int family, int legs, std::mt19937 &rng) const {
    auto gate = [&](int leg) {
      auto &g = gates[inputs[family][leg]];
      return g[rng() % g.size()];
    };
    auto root = [&](int i) { return b.specs[i / tails].root; };
    Rule r{gate(0), gate(1), -1};
    while (root(r.a) == root(r.b))
      r.b = gate(1);
    if (legs == 3) {
      do
        r.c = gate(2);
      while (root(r.c) == root(r.b) || root(r.c) == root(r.a));
    }
    return r;
  }
  void test(Rule r, Config config, Board &board) const {
    auto flags = mask(r);
    auto &mask = slots[config.period];
    Slice prefix[Board::maxMonths]{};
    bool valid = false;
    for (int m = 0; m < months - 1; ++m) {
      auto &v = prefix[m + 1];
      v = prefix[m];
      for (int d = b.months[m]; d < b.months[m + 1]; ++d) {
        int pos = flags.first(d, mask[d]);
        if (pos < 0)
          continue;
        int i = b.offsets[d] + pos;
        v.add(y[i], fee[i]);
      }
      int next = m + 1;
      if (next < first)
        continue;
      int begin = config.window ? std::max(0, next - config.window) : 0;
      auto fit = v - prefix[begin];
      if (fit.n < std::max(24, (b.months[next] - b.months[begin]) / 14))
        continue;
      int side = fit.gross > 0 ? 1 : -1;
      double score = fit.t(side);
      if (config.score) {
        auto &mid = prefix[(begin + next) / 2];
        auto x = mid - prefix[begin], z = v - mid;
        if (x.n < 8 || z.n < 8)
          continue;
        score = std::min(x.t(side), z.t(side));
      }
      board.pick[next].merge({score, r, side, fit.n});
      valid = true;
    }
    board.valid += valid;
  }
  Board run(int f, Config c, int samples, int seed) const {
    int blocks = (samples + 255) / 256;
    std::vector<Board> lanes(omp_get_max_threads());
#pragma omp parallel for schedule(dynamic, 1)
    for (int k = 0; k < blocks; ++k) {
      std::mt19937 rng(uint32_t(seed) * 16777619u + uint32_t(k));
      auto &lane = lanes[omp_get_thread_num()];
      for (int j = k * 256; j < std::min(samples, k * 256 + 256); ++j)
        test(draw(f, c.legs, rng), c, lane);
    }
    Board board;
    for (auto &lane : lanes)
      board.merge(lane);
    return board;
  }
};
struct Result {
  lab::Summary s;
  double lag{}, stress{};
  int longs{};
  void add(const lab::Sample &row, int side) {
    auto t = lab::trade(row, side, 0);
    s.add(t);
    lag += lab::trade(row, side, 0, 2).net();
    stress += t.net() - 1000 * t.stuck;
    longs += side > 0;
  }
};
struct Output {
  std::ofstream metrics, positions, log;
  explicit Output(const fs::path &dir)
      : metrics(dir / "metrics.csv"), positions(dir / "positions.csv"), log(dir / "progress.csv") {
    metrics << "round,family,legs,lookback,session,split_score,seed,trials,eligible,year,n,long,win,gross,net,lag2,"
               "stress,net40,worst,total\n";
    positions << "round,family,date,minute,side,net,slow,train_score,train_n,a,b,c\n";
    log << "round,end_epoch,elapsed_seconds,tests\n";
  }
  void report(const Experiment &e, int round, int f, Config c, int seed, int samples, const Board &board) {
    auto &b = e.b;
    std::array<Result, tiers> years{};
    for (int m = e.first; m < e.months; ++m) {
      auto &p = board.pick[m];
      if (!p.n)
        continue;
      auto flags = e.mask(p.rule);
      for (int d = b.months[m]; d < b.months[m + 1]; ++d) {
        int pos = flags.first(d, e.slots[c.period][d]);
        if (pos < 0)
          continue;
        auto &s = b.samples[b.offsets[d] + pos];
        int year = s.date / 10000 - firstYear + 1;
        assert(year > 0 && year < tiers && s.date == b.dates[d]);
        years[year].add(s, p.side);
        years[0].add(s, p.side);
        positions << round << ',' << names[f] << ',' << s.date << ',' << hhmm(s.m) << ',' << p.side << ','
                  << lab::trade(s, p.side, 0).net() << ',' << lab::trade(s, p.side, 0, 2).net() << ',' << p.score << ','
                  << p.n << ',' << p.rule.a << ',' << p.rule.b << ',' << p.rule.c << '\n';
      }
    }
    for (int i = 0; i < tiers; ++i) {
      auto &v = years[i];
      auto &s = v.s;
      metrics << round << ',' << names[f] << ',' << c.legs << ',' << c.window << ',' << sessions[c.period] << ','
              << c.score << ',' << seed << ',' << samples << ',' << board.valid << ',' << (i ? firstYear + i - 1 : 0)
              << ',' << s.n << ',' << v.longs << ',' << s.avg(s.wins) << ',' << s.avg(s.gross) << ',' << s.avg(s.net)
              << ',' << s.avg(v.lag) << ',' << s.avg(v.stress) << ',' << s.avg(s.net - s.fill * 10) << ',' << s.worst
              << ',' << s.net << '\n';
    }
  }
  void flush(int round, double seconds, long long tests) {
    metrics.flush();
    positions.flush();
    log << round << ',' << std::time(nullptr) << ',' << std::fixed << std::setprecision(3) << seconds << ',' << tests
        << std::endl;
    assert(metrics.good() && positions.good() && log.good());
  }
};
} // namespace trial

int main(int argc, char **argv) {
  using namespace trial;
  assert(argc == 5 && "marathon LAST MIN_SECONDS TRIALS_PER_FAMILY RUN_NAME");
  int last = std::stoi(argv[1]), seconds = std::stoi(argv[2]), samples = std::stoi(argv[3]);
  assert(last >= 20250101 && last <= 20261231 && seconds >= 0 && samples >= 4096);
  fs::path dir = fs::path("results") / argv[4];
  assert(!fs::exists(dir));
  Experiment e(last);
  fs::create_directories(dir);
  std::ofstream keys(dir / "gates.csv");
  keys << "gate,expression\n";
  for (int j = 0; j < int(e.b.specs.size()) * tails; ++j)
    keys << j << ',' << e.b.name(j) << '\n';
  keys.close();
  assert(keys.good());
  Output out(dir);
  auto start = Clock::now();
  std::cerr << "start " << std::time(nullptr) << " features=" << e.b.specs.size() << " days=" << e.b.days() << '\n';
  out.flush(0, 0, 0);
  long long tests = 0;
  for (int r = 0;; ++r) {
    constexpr int windows[] = {0, 12, 24};
    Config c{2 + (r % 2), windows[(r / 8) % 3], (r / 2) % 4, (r / 24) % 2};
    int seed = 12013 + r;
    for (int f = 0; f < families; ++f) {
      if (c.legs == 2 && f >= families - 2)
        continue;
      auto board = e.run(f, c, samples, seed);
      out.report(e, r + 1, f, c, seed, samples, board);
      tests += samples;
    }
    double elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    out.flush(r + 1, elapsed, tests);
    if (r % 24 == 0 || elapsed >= seconds)
      std::cerr << r + 1 << " rounds " << elapsed << " seconds " << tests << " trials\n";
    if (elapsed >= seconds)
      break;
  }
}
