#include "model/bank.hpp"
#include "model/model.hpp"
#include <random>

namespace sweep {
using Choice = std::array<int, count>;
using lab::Column;
using lab::Moment;
using lab::Ridge;
constexpr const char *families[] = {"price", "flow", "price_minute", "price_all"};
constexpr const char *modes[] = {"fixed", "selected", "hinge"};
constexpr int nf = std::size(families);

// Choose one scale per root. The entire scale search is repeated at
// each refit, with no score from that month in the ranking.
struct Selection {
  Choice fixed{};
  std::vector<Choice> past;
  explicit Selection(const Bank &b) : past(b.months.size()) {
    std::vector<std::vector<double>> ic(b.specs.size(), std::vector<double>(past.size()));
#pragma omp parallel for schedule(dynamic)
    for (int k = 0; k < int(b.specs.size()); ++k) {
      Moment m;
      for (int mo = 0; mo + 1 < int(past.size()); ++mo) {
        ic[k][mo] = std::abs(m.ic());
        for (int i = b.offsets[b.months[mo]]; i < b.offsets[b.months[mo + 1]]; ++i) {
          int v = b.z[k][i];
          m.add(v == -128 ? 0 : v, std::clamp(b.samples[i].y[0].target, -120., 120.));
        }
      }
    }
    fixed.fill(-1);
    for (int k = 0; k < int(b.specs.size()); ++k) {
      auto s = b.specs[k];
      if (s.width == 1 && s.op == 'm' && s.history == 20)
        fixed[s.root] = k;
    }
    for (int j : fixed)
      assert(j >= 0);
    for (int mo = 0; mo < int(past.size()); ++mo) {
      past[mo] = fixed;
      for (int k = 0; k < int(b.specs.size()); ++k) {
        int &best = past[mo][b.specs[k].root];
        if (ic[k][mo] > ic[best][mo])
          best = k;
      }
    }
  }
};

Column forecast(const Bank &b, const Selection &sel, int family, int mode) {
  Column pred(b.samples.size(), NAN);
  for (int mo = 0; mo + 1 < int(b.months.size()); ++mo) {
    int d = b.months[mo];
    if (b.dates[d] < 20240101)
      continue;
    const Choice &choice = mode ? sel.past[mo] : sel.fixed;
    std::vector<const int8_t *> columns;
    for (int j = 0; j < count; ++j) {
      bool price = j >= priceBegin;
      if (family == 0 && !price)
        continue;
      if (family == 1 && price)
        continue;
      if (family == 2 && !price && j >= crisis::DayRet)
        continue;
      columns.push_back(b.z[choice[j]].data());
    }
    // Hinges give the two tails independent slopes.
    Ridge::Vec row(3 + columns.size() * (mode == 2 ? 2 : 1));
    Ridge model(row.size());
    auto make_row = [&](int i) {
      row[0] = 1;
      row[1] = b.samples[i].m < 15;
      row[2] = b.samples[i].m >= 120;
      size_t p = 3;
      for (auto col : columns) {
        double x = col[i] == -128 ? 0 : col[i] / 24.;
        row[p++] = x;
        if (mode == 2)
          row[p++] = std::abs(x);
      }
    };
    for (int i = 0; i < b.offsets[d]; ++i) {
      make_row(i);
      model.add(row, b.samples[i].y[0].target);
    }
    auto beta = model.fit();
    for (int i = b.offsets[d]; i < b.offsets[b.months[mo + 1]]; ++i) {
      make_row(i);
      pred[i] = std::inner_product(beta.begin(), beta.end(), row.begin(), 0.);
    }
  }
  return pred;
}

void merge(Moment &m, const Moment &a) {
  m.n += a.n;
  m.x += a.x;
  m.y += a.y;
  m.xx += a.xx;
  m.yy += a.yy;
  m.xy += a.xy;
}
void measure_predictions(const Bank &b, const Column &pred, const Column &base, int year, int family, int mode,
                         std::ostream &out) {
  std::vector<std::array<Moment, 2>> days;
  Moment all, ref;
  lab::Summary trades[2];
  double sse = 0;
  for (int d = 0; d < b.days(); ++d) {
    if (b.dates[d] < 20240101 || (year && b.dates[d] / 10000 != year))
      continue;
    auto &a = days.emplace_back();
    bool used[2]{};
    for (int i = b.offsets[d]; i < b.offsets[d + 1]; ++i) {
      auto &row = b.samples[i];
      double y = row.y[0].target, x = pred[i];
      assert(std::isfinite(x) && std::isfinite(base[i]));
      a[0].add(base[i], y);
      a[1].add(x, y);
      sse += (x - y) * (x - y);
      for (int t = 0; t < 2; ++t)
        if (!used[t] && std::abs(x) >= 15 * (t + 1)) {
          used[t] = true;
          trades[t].add(lab::trade(row, x > 0 ? 1 : -1, x));
        }
    }
    merge(ref, a[0]);
    merge(all, a[1]);
  }
  // Resample the same complete days in both models; overlapping labels
  // within a day never become independent observations.
  std::mt19937 rng(452);
  std::uniform_int_distribution<int> pick(0, days.size() - 1);
  std::array<double, 2000> delta;
  for (auto &v : delta) {
    Moment a, c;
    for (size_t j = 0; j < days.size(); ++j) {
      auto &both = days[pick(rng)];
      merge(a, both[0]);
      merge(c, both[1]);
    }
    v = c.ic() - a.ic();
  }
  std::ranges::sort(delta);
  out << year << ',' << modes[mode] << ',' << families[family] << ',' << all.n << ',' << all.ic() << ','
      << all.ic() - ref.ic() << ',' << delta[50] << ',' << delta[1949] << ',' << std::sqrt(sse / all.n);
  for (auto &s : trades)
    out << ',' << s.n << ',' << s.avg(s.net);
  out << '\n';
}
} // namespace sweep

int main(int argc, char **argv) {
  using namespace sweep;
  assert(argc == 2 && "curves LAST");
  int last = std::stoi(argv[1]);
  Bank b(last);
  Selection sel(b);
  std::array<Column, nf * std::size(modes)> preds;
#pragma omp parallel for schedule(dynamic)
  for (int j = 0; j < int(preds.size()); ++j)
    preds[j] = forecast(b, sel, j % nf, j / nf);
  fs::create_directories("results");
  std::ofstream out("results/curves_" + std::to_string(last) + ".csv");
  out << "year,mode,family,n,ic,delta_vs_price,delta_lo,delta_hi,rmse_bp,n15,net15,n30,net30\n";
  for (int j = 0; j < int(preds.size()); ++j) {
    auto &base = preds[j - j % nf];
    for (int y = 2024; y <= b.dates.back() / 10000; ++y)
      measure_predictions(b, preds[j], base, y, j % nf, j / nf, out);
    measure_predictions(b, preds[j], base, 0, j % nf, j / nf, out);
  }
  out.close();
  assert(out.good());
}
