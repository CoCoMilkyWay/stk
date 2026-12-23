#include "model/bank.hpp"
#include "model/icpanel.hpp"
#include "model/model.hpp"

namespace projection {
using namespace sweep;
using lab::Column;
using lab::Ridge;
constexpr int price = 1, book = 2, spread = 4, inventory = 8, realized = 16;
int source(int root) {
  if (root < priceBegin)
    return book;
  if (root < count)
    return price;
  if (root < count + cohorts::D)
    return spread;
  if (root < count + cohorts::D + cohorts::C)
    return inventory;
  return realized;
}
struct Set {
  const char *name;
  int mask;
};
constexpr Set sets[] = {{"price", 1},           {"book", 2},   {"crowd", 4},          {"chips", 8},
                        {"sell", 16},           {"micro", 30}, {"combined_depth", 3}, {"combined_cost", 25},
                        {"combined_spread", 7}, {"all", 31}};
constexpr const char *methods[] = {"level", "scale", "phases", "shrink", "rolling"};
constexpr int nMethods = std::size(methods);

// Convert rolling z values to percentiles without using the current month.
// Ties are not broken using the order of observations.
struct Design {
  const Bank &data;
  std::vector<Column> inputs;
  std::vector<int> keys;
  std::vector<double> y;
  explicit Design(const Bank &b) : data(b), y(b.samples.size()) {
    for (int k = 0; k < int(b.specs.size()); ++k) {
      auto s = b.specs[k];
      if (s.history == 20 &&
          ((s.op == 'm' && (s.width == 1 || s.width == 5 || s.width == 15)) || (s.op == 'd' && s.width == 5)))
        keys.push_back(k);
    }
    inputs.resize(keys.size());
    for (int m = 0; m + 1 < int(b.months.size()); ++m) {
      int lo = b.offsets[b.months[m]], hi = b.offsets[b.months[m + 1]];
      std::vector<double> v;
      for (int i = lo; i < hi; ++i)
        v.push_back(b.samples[i].y[0].target);
      auto r = timing::ranks(v);
      std::copy(r.begin(), r.end(), y.begin() + lo);
    }
#pragma omp parallel for schedule(dynamic)
    for (int j = 0; j < int(keys.size()); ++j) {
      auto &x = b.z[keys[j]];
      auto &col = inputs[j];
      col.resize(x.size());
      for (int m = 1; m + 1 < int(b.months.size()); ++m) {
        int lo = b.offsets[b.months[m]], hi = b.offsets[b.months[m + 1]];
        int past = b.offsets[std::max(0, b.months[m] - 60)];
        int hist[241]{}, n = 0;
        for (int i = past; i < lo; ++i)
          if (x[i] != -128) {
            ++hist[120 + x[i]];
            ++n;
          }
        if (n < 500)
          continue;
        float z[241];
        int before = 0;
        for (int i = 0; i < 241; ++i) {
          z[i] = ((before + .5 * hist[i]) / n - .5) * 3.464101615;
          before += hist[i];
        }
        for (int i = lo; i < hi; ++i)
          if (x[i] != -128)
            col[i] = z[120 + x[i]];
      }
    }
  }
  Column predict(int mask, int method) const {
    std::vector<const float *> cols;
    auto &b = data;
    for (int j = 0; j < int(keys.size()); ++j) {
      auto &s = b.specs[keys[j]];
      if (!(source(s.root) & mask))
        continue;
      if (method == 0 && s.width != 1)
        continue;
      cols.push_back(inputs[j].data());
    }
    int dim = 1 + cols.size();
    std::vector<Ridge> stats(method == 2 ? 3 : 1, Ridge(dim));
    Ridge::Vec v(dim);
    auto row = [&](int i) {
      v[0] = 1;
      for (int k = 1; k < dim; ++k)
        v[k] = cols[k - 1][i];
    };
    auto phase = [&](int i) {
      if (method != 2)
        return 0;
      int m = b.samples[i].m;
      return m < 20 ? 0 : m < 120 ? 1 : 2;
    };
    Column pred(y.size(), NAN);
    for (int mo = 1; mo + 1 < int(b.months.size()); ++mo) {
      int d = b.months[mo], start = b.offsets[d], end = b.offsets[b.months[mo + 1]];
      if (b.dates[d] >= 20240101) {
        std::vector<Ridge::Vec> beta;
        for (auto &s : stats) {
          assert(s.n > 0);
          // Extra shrinkage for the highly redundant multi-scale basis.
          auto regularized = s;
          if (method == 3)
            for (int j = 1; j < dim; ++j)
              regularized.gram[j * dim + j] += 5 * s.n;
          beta.push_back(regularized.fit());
        }
        auto score = [&](int i) {
          row(i);
          auto &a = beta[phase(i)];
          return std::inner_product(a.begin(), a.end(), v.begin(), 0.);
        };
        std::vector<std::vector<double>> pool(stats.size());
        for (int i = b.offsets[std::max(0, d - 60)]; i < start; ++i)
          pool[phase(i)].push_back(score(i));
        for (auto &a : pool)
          std::ranges::sort(a);
        for (int i = start; i < end; ++i) {
          auto &a = pool[phase(i)];
          auto eq = std::ranges::equal_range(a, score(i));
          pred[i] = ((eq.begin() - a.begin()) + .5 * eq.size()) / a.size();
        }
      }
      for (int i = start; i < end; ++i) {
        row(i);
        stats[phase(i)].add(v, y[i]);
      }
      if (method == 4 && mo >= 13) {
        auto &s = stats[0];
        for (int i = b.offsets[b.months[mo - 12]]; i < b.offsets[b.months[mo - 11]]; ++i) {
          row(i);
          --s.n;
          for (int j = 0; j < dim; ++j) {
            s.rhs[j] -= v[j] * y[i];
            for (int k = 0; k <= j; ++k)
              s.gram[j * dim + k] -= v[j] * v[k];
          }
        }
      }
    }
    return pred;
  }
};
} // namespace projection

int main(int argc, char **argv) {
  using namespace projection;
  assert(argc == 2 && "rankfit LAST");
  int last = std::stoi(argv[1]);
  Bank b(last, true);
  Design design(b);
  std::vector<Column> cols(std::size(sets) * nMethods);
#pragma omp parallel for schedule(dynamic)
  for (int k = int(cols.size()) - 1; k >= 0; --k) {
    auto &s = sets[k / nMethods];
    cols[k] = design.predict(s.mask, k % nMethods);
    std::cerr << s.name << "." << methods[k % nMethods] << '\n';
  }
  std::ofstream out("results/rankfit_" + std::to_string(last) + ".csv");
  out << "date,time";
  for (auto s : sets)
    for (auto method : methods)
      out << ',' << s.name << "_" << method;
  out << '\n' << std::setprecision(9);
  for (int i = 0; i < int(b.samples.size()); ++i) {
    auto &s = b.samples[i];
    if (s.date < 20240101)
      continue;
    out << s.date << ',' << hhmm(s.m);
    for (auto &v : cols) {
      assert(std::isfinite(v[i]));
      out << ',' << v[i];
    }
    out << '\n';
  }
  out.close();
  assert(out.good());
}
