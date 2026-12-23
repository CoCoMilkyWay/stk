#include "model/bank.hpp"
#include "model/model.hpp"
#include <random>

namespace outlook {
using namespace sweep;
using lab::Column;
using lab::Ridge;
constexpr int price = 1, book = 2, spread = 4, chips = 8, selling = 16;
struct Family {
  const char *name;
  int sources;
};
constexpr Family groups[] = {{"price", price},
                             {"price_book", price | book},
                             {"spread", spread},
                             {"chips", chips},
                             {"selling", selling},
                             {"price_spread", price | spread},
                             {"price_chips", price | chips},
                             {"price_selling", price | selling},
                             {"cross", spread | chips | selling},
                             {"price_cross", price | spread | chips | selling},
                             {"all", price | book | spread | chips | selling}};

int group(int r) {
  if (r < priceBegin)
    return book;
  if (r < count)
    return price;
  if (r < count + cohorts::D)
    return spread;
  if (r < count + cohorts::D + cohorts::C)
    return chips;
  return selling;
}
struct Matrix {
  const Bank &bank;
  std::vector<const int8_t *> x;
  explicit Matrix(const Bank &b, int sources) : bank(b) {
    for (int k = 0; k < int(b.specs.size()); ++k) {
      auto &s = b.specs[k];
      if (s.history != 20 || !(group(s.root) & sources))
        continue;
      if ((s.width == 1 && s.op == 'm') || (s.width == 5 && s.op == 'd'))
        x.push_back(b.z[k].data());
    }
  }
  double value(int i, int k) const {
    int z = x[k][i];
    return z == -128 ? 0. : z / 24.;
  }
  double target(int i) const { return bank.samples[i].y[0].target; }
  Ridge::Vec row(int i) const {
    Ridge::Vec v(x.size() + 3);
    v[0] = 1;
    v[1] = bank.samples[i].m < 20;
    v[2] = bank.samples[i].m >= 120;
    for (int j = 0; j < int(x.size()); ++j)
      v[3 + j] = value(i, j);
    return v;
  }
};
struct Prediction {
  Column mean, tail;
  explicit Prediction(int n) : mean(n, NAN), tail(n, NAN) {}
};
void ridge(const Matrix &m, Prediction &out) {
  Ridge fit(m.x.size() + 3);
  Ridge::Vec crash(fit.p, 0.);
  auto &b = m.bank;
  for (int mo = 0; mo + 1 < int(b.months.size()); ++mo) {
    int begin = b.offsets[b.months[mo]], end = b.offsets[b.months[mo + 1]];
    Ridge::Vec a, c;
    if (b.samples[begin].date >= 20240101) {
      a = fit.fit();
      fit.rhs.swap(crash);
      c = fit.fit();
      fit.rhs.swap(crash);
    }
    for (int i = begin; i < end; ++i) {
      auto v = m.row(i);
      if (!a.empty()) {
        out.mean[i] = std::inner_product(a.begin(), a.end(), v.begin(), 0.);
        out.tail[i] = std::inner_product(c.begin(), c.end(), v.begin(), 0.);
      }
      fit.add(v, m.target(i));
      if (m.target(i) <= -100)
        for (int j = 0; j < fit.p; ++j)
          crash[j] += 100 * v[j];
    }
  }
}

// Draw complete days, then stagger the minute subsample so adjacent training
// examples never share a 30-minute holding period within a tree.
struct Leaf {
  int n{};
  double y{}, bad{};
  void add(double r) {
    ++n;
    y += std::clamp(r, -180., 180.);
    bad += r <= -100;
  }
  double score() const { return (y * y + 22500 * bad * bad) / (n + 25.); }
  Leaf operator-(Leaf b) const { return {n - b.n, y - b.y, bad - b.bad}; }
};
struct Node {
  Leaf leaf{};
  int k = -1;
  double cut{};
};
struct Forest {
  const Matrix &m;
  std::array<Node, 64> nodes;
  std::mt19937 rng;
  Forest(const Matrix &m, int seed) : m(m), rng(seed) {}
  void grow(std::span<int> rows, int id) {
    auto &node = nodes[id];
    node = {};
    for (int i : rows)
      node.leaf.add(m.target(i));
    if (id >= 32 || rows.size() < 120)
      return;
    double best = -1;
    for (int t = 0; t < 20; ++t) {
      int k = rng() % m.x.size();
      double cut = m.value(rows[rng() % rows.size()], k);
      Leaf left;
      for (int i : rows)
        if (m.value(i, k) <= cut)
          left.add(m.target(i));
      auto right = node.leaf - left;
      if (left.n < 40 || right.n < 40)
        continue;
      double score = left.score() + right.score();
      if (score > best) {
        best = score;
        node.k = k;
        node.cut = cut;
      }
    }
    if (node.k < 0)
      return;
    auto split = std::partition(rows.begin(), rows.end(), [&](int i) { return m.value(i, node.k) <= node.cut; });
    grow(rows.first(split - rows.begin()), 2 * id);
    grow(rows.subspan(split - rows.begin()), 2 * id + 1);
  }
  void run(Prediction &out, int trees) {
    auto &b = m.bank;
    std::vector<int> rows;
    for (int mo = 0; mo + 1 < int(b.months.size()); ++mo) {
      int end = b.months[mo], first = b.offsets[end], stop = b.offsets[b.months[mo + 1]];
      if (b.dates[end] < 20240101)
        continue;
      std::fill(out.mean.begin() + first, out.mean.begin() + stop, 0.);
      std::fill(out.tail.begin() + first, out.tail.begin() + stop, 0.);
      for (int t = 0; t < trees; ++t) {
        rows.clear();
        for (int d = 0; d < end; ++d)
          if (rng() % 4) {
            int phase = rng() % 30;
            for (int i = b.offsets[d] + phase; i < b.offsets[d + 1]; i += 30)
              rows.push_back(i);
          }
        grow(rows, 1);
        for (int i = first; i < stop; ++i) {
          int k = 1;
          while (nodes[k].k >= 0)
            k = 2 * k + (m.value(i, nodes[k].k) > nodes[k].cut);
          auto &a = nodes[k].leaf;
          out.mean[i] += a.y / a.n / trees;
          out.tail[i] += 100 * a.bad / a.n / trees;
        }
      }
    }
  }
};

void run(const Bank &b, const fs::path &dir, int trees) {
  std::vector<Prediction> forecasts(2 * std::size(groups), Prediction(b.samples.size()));
#pragma omp parallel for schedule(dynamic)
  for (int k = 0; k < int(std::size(groups)); ++k) {
    Matrix m(b, groups[k].sources);
    ridge(m, forecasts[2 * k]);
    Forest(m, 75317).run(forecasts[2 * k + 1], trees);
    std::cerr << groups[k].name << " finished\n";
  }
  std::ofstream pred(dir / "forecasts.csv");
  pred << "date,time,target,gross,fill,stuck_long,stuck_short,slow_gross,slow_fill";
  for (auto &g : groups)
    for (auto method : {"ridge", "forest"})
      pred << ',' << method << '_' << g.name << ",tail_" << method << '_' << g.name;
  pred << '\n';
  std::ofstream states(dir / "states.csv");
  states << "date,time,obs,matched,priced";
  for (auto s : cohorts::diffusion)
    states << ',' << s;
  for (auto s : cohorts::chips)
    states << ',' << s;
  for (auto s : cohorts::pressure)
    states << ',' << s;
  states << '\n';
  for (int d = 0; d < b.days(); ++d) {
    if (b.dates[d] < 20240101)
      continue;
    cohorts::Frame frame;
    std::ifstream input(cohorts::path(b.dates[d]), std::ios::binary);
    read_at(input, 0, &frame, sizeof frame);
    for (int i = b.offsets[d]; i < b.offsets[d + 1]; ++i) {
      auto &s = b.samples[i];
      auto &y = s.y[0];
      pred << s.date << ',' << hhmm(s.m) << ',' << y.target << ',' << y.gross << ',' << y.filled << ',' << y.stuckLong
           << ',' << y.stuckShort << ',' << s.y[1].gross << ',' << s.y[1].filled;
      for (auto &p : forecasts) {
        assert(std::isfinite(p.mean[i]) && std::isfinite(p.tail[i]));
        pred << ',' << p.mean[i] << ',' << p.tail[i];
      }
      pred << '\n';
      int m = s.m;
      states << s.date << ',' << hhmm(m) << ',' << frame.coverage[m] << ',' << frame.matched[m] << ','
             << frame.priced[m];
      for (float v : frame.x[m])
        states << ',' << v;
      states << '\n';
    }
  }
  pred.close();
  states.close();
  assert(pred.good() && states.good());
}
} // namespace outlook

int main(int argc, char **argv) {
  assert(argc == 3 && "outlook LAST TREES");
  int last = std::stoi(argv[1]), trees = std::stoi(argv[2]);
  assert(trees >= 1);
  auto dir = fs::path("results") / ("outlook_" + std::to_string(last) + "_" + std::to_string(trees));
  fs::create_directories(dir);
  sweep::Bank bank(last, true);
  outlook::run(bank, dir, trees);
}
