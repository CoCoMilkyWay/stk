#include "model/icpanel.hpp"
#include "model/model.hpp"

namespace timing {
struct Snapshot {
  double mean{}, sd{}, t{}, pooled{}, pearson{}, cover{}, positive{}, withoutFeb{};
  int months{}, n{};
};
Snapshot evaluate(const Panel &p, const lab::Column &col, int lo, int hi, const lab::Column *common = nullptr) {
  Snapshot out;
  std::vector<double> a, b;
  lab::Moment levels;
  double ss = 0;
  int outside = 0;
  for (int j = 0; j + 1 < int(p.months.size()); ++j) {
    int first = p.months[j], end = p.months[j + 1];
    if (first < lo || end > hi)
      continue;
    std::vector<double> x, y;
    for (int i = first; i < end; ++i) {
      if (!std::isfinite(col[i]) || (common && !std::isfinite((*common)[i])))
        continue;
      x.push_back(col[i]);
      y.push_back(p.rows[i].y[0].target);
      levels.add(x.back(), y.back());
    }
    double rho = spearman(x, y);
    if (!std::isfinite(rho))
      continue;
    ++out.months;
    out.positive += rho > 0;
    out.mean += rho;
    ss += rho * rho;
    if (p.rows[first].date / 100 != 202402) {
      out.withoutFeb += rho;
      ++outside;
    }
    a.insert(a.end(), x.begin(), x.end());
    b.insert(b.end(), y.begin(), y.end());
  }
  out.n = a.size();
  if (out.months > 1) {
    out.mean /= out.months;
    out.sd = std::sqrt(std::max(0., (ss - out.months * out.mean * out.mean) / (out.months - 1)));
    out.t = out.sd ? out.mean / out.sd * std::sqrt(out.months) : 0;
    out.positive /= out.months;
    out.cover = double(out.n) / (hi - lo);
    out.pearson = levels.ic();
    out.pooled = spearman(a, b);
    out.withoutFeb /= outside;
  }
  return out;
}

// The second layer trains only on forecasts which were themselves made
// out of sample. A completed month's target ranks enter at the next refit.
void stack(Panel &p, const std::string &name, std::initializer_list<const char *> inputs) {
  std::vector<int> keys;
  for (auto key : inputs)
    keys.push_back(p.index(key));
  lab::Column output(p.rows.size(), NAN);
  lab::Ridge fit(keys.size() + 1);
  lab::Ridge::Vec v(fit.p);
  auto make = [&](int i) {
    v[0] = 1;
    int valid = 0;
    for (int k = 0; k < int(keys.size()); ++k) {
      double z = p.scores[keys[k]][i];
      v[k + 1] = std::isfinite(z) ? (z - .5) * 3.464101615 : 0.;
      valid += std::isfinite(z);
    }
    return valid > 0;
  };
  for (int j = 0; j + 1 < int(p.months.size()); ++j) {
    int start = p.months[j], end = p.months[j + 1];
    lab::Ridge::Vec beta(fit.p, 1.);
    if (j >= 3)
      beta = fit.fit();
    std::vector<double> history;
    auto forecast = [&]() { return std::inner_product(beta.begin(), beta.end(), v.begin(), 0.); };
    for (int i = p.months[std::max(0, j - 4)]; i < start; ++i)
      if (make(i))
        history.push_back(forecast());
    std::ranges::sort(history);
    std::vector<double> y;
    for (int i = start; i < end; ++i) {
      y.push_back(p.rows[i].y[0].target);
      if (!make(i))
        continue;
      if (history.empty()) {
        output[i] = p.scores[keys[0]][i];
        continue;
      }
      auto eq = std::ranges::equal_range(history, forecast());
      output[i] = ((eq.begin() - history.begin()) + .5 * eq.size()) / history.size();
    }
    auto ry = ranks(y);
    for (int i = start; i < end; ++i)
      if (make(i))
        fit.add(v, ry[i - start]);
  }
  p.scores.push_back(std::move(output));
  p.names.push_back(name);
}

void lock(const fs::path &dir, const fs::path &projection) {
  Panel p(dir / "scores.csv");
  stack(p, "rank_book", {"book_blend", "diffusion_blend", "inventory_blend", "selling_blend", "liquidity_blend"});
  stack(p, "rank_joint",
        {"price_blend", "book_blend", "diffusion_blend", "inventory_blend", "selling_blend", "liquidity_blend",
         "combined_blend", "all_blend"});
  if (!projection.empty()) {
    Panel aux(projection);
    assert(aux.rows.size() == p.rows.size());
    for (size_t i = 0; i < p.rows.size(); ++i)
      assert(aux.rows[i].date == p.rows[i].date && aux.rows[i].m == p.rows[i].m);
    for (size_t i = 0; i < aux.names.size(); ++i) {
      assert(std::ranges::find(p.names, aux.names[i]) == p.names.end());
      p.names.push_back(aux.names[i]);
      p.scores.push_back(std::move(aux.scores[i]));
    }
    stack(p, "rank_micro",
          {"book_blend", "inventory_blend", "liquidity_blend", "micro_level", "micro_scale", "micro_shrink"});
    stack(p, "combined_stack",
          {"price_blend", "price_level", "combined_blend", "liquidity_blend", "all_shrink", "combined_cost_scale",
           "micro_shrink"});
  }
  int n = p.rows.size();
  int base = p.index("price_blend");
  std::ofstream stats(dir / "rank_ic.csv");
  stats << "model,segment,minutes,coverage,months,mean_ric,sd,monthly_t,positive,pooled_ric,pearson,ex_feb24,common_"
           "ric,price_common_ric\n";
  int winner = -1, nonprice = -1;
  double best = -2, other = -2;
  for (int k = 0; k < int(p.scores.size()); ++k) {
    auto &col = p.scores[k];
    auto &key = p.names[k];
    auto summary = evaluate(p, col, 0, p.validation);
    if (summary.cover < .65 || summary.months < 22)
      continue;
    if (summary.mean > best) {
      best = summary.mean;
      winner = k;
    }
    if (!key.starts_with("price") && !key.starts_with("combined") && !key.starts_with("all") && key != "rank_joint" &&
        summary.mean > other) {
      other = summary.mean;
      nonprice = k;
    }
  }
  assert(winner >= 0 && nonprice >= 0);
  std::ofstream fixed(dir / "frozen.csv");
  fixed << "selection,model,validation_ric\n";
  fixed << "primary," << p.names[winner] << ',' << best << "\nliquidity," << p.names[nonprice] << ',' << other << '\n';
  fixed.close();
  assert(fixed.good());
  std::ofstream signal(dir / "signals.csv");
  signal << "date,time";
  for (auto &key : p.names)
    signal << ',' << key;
  signal << '\n' << std::setprecision(9);
  for (int i = 0; i < n; ++i) {
    signal << p.rows[i].date << ',' << hhmm(p.rows[i].m);
    for (auto &col : p.scores)
      signal << ',' << col[i];
    signal << '\n';
  }
  signal.close();
  assert(signal.good());
  int jan25 = std::ranges::lower_bound(p.rows, 20250101, {}, &lab::Sample::date) - p.rows.begin();
  for (int k = 0; k < int(p.scores.size()); ++k) {
    auto &col = p.scores[k];
    auto show = [&](const char *period, int lo, int hi) {
      auto s = evaluate(p, col, lo, hi);
      if (!s.n)
        return;
      auto common = evaluate(p, col, lo, hi, &p.scores[base]);
      auto price = evaluate(p, p.scores[base], lo, hi, &col);
      stats << p.names[k] << ',' << period << ',' << s.n << ',' << s.cover << ',' << s.months << ',' << s.mean << ','
            << s.sd << ',' << s.t << ',' << s.positive << ',' << s.pooled << ',' << s.pearson << ',' << s.withoutFeb
            << ',' << common.mean << ',' << price.mean << '\n';
    };
    show("2024", 0, jan25);
    show("2025", jan25, p.validation);
    show("validation", 0, p.validation);
    show("2026", p.validation, n);
    show("all", 0, n);
  }
  stats.close();
  assert(stats.good());
}
} // namespace timing
int main(int argc, char **argv) {
  assert((argc == 2 || argc == 3) && "lockic CHECKPOINT [RANKFIT_CSV]");
  timing::lock(argv[1], argc == 3 ? argv[2] : "");
}
