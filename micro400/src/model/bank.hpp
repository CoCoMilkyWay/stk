#pragma once
#include "signal/flow.hpp"
#include "signal/cohorts.hpp"
#include "signal/pressure.hpp"
#include "model/research.hpp"
#include <bit>
#include <numeric>

namespace sweep {
using crisis::Point;
using flow::Totals;
constexpr const char *roots[] = {"bid",
                                 "front",
                                 "sell",
                                 "sell5",
                                 "sell15",
                                 "stress",
                                 "through",
                                 "prior_stress",
                                 "bid_cap",
                                 "share",
                                 "sweep",
                                 "joint",
                                 "falling",
                                 "resilient",
                                 "empty",
                                 "pull",
                                 "loss",
                                 "add_depth",
                                 "cancel_depth",
                                 "sell_depth",
                                 "sell_front",
                                 "through_floor",
                                 "retained",
                                 "replaced",
                                 "net_supply",
                                 "cash_burn",
                                 "churn",
                                 "add_vs_sell",
                                 "cancel_share",
                                 "withdraw_before_hit",
                                 "hit_share",
                                 "hit_size",
                                 "prints",
                                 "ticket",
                                 "max_print",
                                 "late_sell",
                                 "hit_again",
                                 "next_add",
                                 "recovered",
                                 "held",
                                 "failed",
                                 "drop_on_hit",
                                 "impact",
                                 "impact_per_sell",
                                 "sweep_l1",
                                 "vanished",
                                 "dry",
                                 "book_loss",
                                 "quote_slide",
                                 "depth_on_hit",
                                 "pressure_move",
                                 "loss_without_sell",
                                 "refill_deficit",
                                 "sell_accel",
                                 "bid_accel",
                                 "pressure_run",
                                 "exhaustion",
                                 "withdraw_x_sell",
                                 "thin_x_sell",
                                 "sweep_x_loss",
                                 "day",
                                 "ret1",
                                 "ret5",
                                 "ret15",
                                 "down",
                                 "vol",
                                 "abs_day",
                                 "abs_ret5",
                                 "abs_ret15"};
constexpr int count = std::size(roots), priceBegin = count - 9;
using Raw = std::array<float, count>;

inline Raw measure(const Point &r, const Totals &f) {
  auto ratio = [](double a, double b) { return b > 0 ? a / b : 0.; };
  auto &x = r.x;
  assert(f.observations > 0 && f.depth > 0);
  const double a = f.active, n = f.observations;
  double add = ratio(f.add, f.depth), cancel = ratio(f.pull, f.depth), sell = ratio(f.sell, f.depth);
  double deficit = ratio(f.pull + f.sell - f.add, f.pull + f.sell + f.add);
  double v[] = {std::log1p(x[crisis::Bid]),
                std::log1p(x[crisis::Front]),
                std::log1p(x[crisis::Sell]),
                std::log1p(x[crisis::Sell5]),
                std::log1p(x[crisis::Sell15]),
                std::log1p(x[crisis::Stress]),
                std::log1p(x[crisis::Through]),
                std::log1p(x[crisis::PriorStress]),
                std::log1p(x[crisis::BidCap]),
                x[crisis::Share],
                x[crisis::Sweep],
                x[crisis::Joint],
                x[crisis::Falling],
                x[crisis::Resilient],
                x[crisis::Empty],
                x[crisis::Pull],
                x[crisis::Loss],
                add,
                cancel,
                sell,
                ratio(f.sell, f.front),
                ratio(f.below, f.sell),
                ratio(f.intact, a),
                ratio(f.add, f.sell + f.pull),
                add - cancel,
                sell + cancel - add,
                add + cancel,
                ratio(f.add, f.sell),
                ratio(f.pull, f.add + f.pull),
                ratio(f.pullFirst, a),
                a / n,
                ratio(f.hit, a),
                f.prints / n,
                std::log1p(ratio(f.sell, f.prints)),
                ratio(f.big, f.sell),
                ratio(f.late, f.sell),
                ratio(f.follow, a),
                ratio(f.delayed, f.sell),
                ratio(f.recover, a),
                ratio(f.defend, a),
                ratio(f.failed, a),
                ratio(f.walk, a),
                ratio(f.impact, a),
                ratio(f.impact, f.sell) * 1e5,
                ratio(f.burst, a),
                f.vanished / n,
                f.dry / n,
                f.loss / n,
                f.slide / n,
                ratio(f.cashHit, f.depth),
                r.stressChange,
                ratio(f.dry, f.slide + 1),
                deficit,
                r.sellChange,
                r.bidChange,
                double(r.persistent),
                std::max(0., -r.sellChange) * std::max(0., r.bidChange),
                cancel * sell,
                r.rel(crisis::Sell5) / r.rel(crisis::Bid),
                x[crisis::Sweep] * x[crisis::Loss],
                x[crisis::DayRet],
                x[crisis::Ret1],
                x[crisis::Ret5],
                x[crisis::Ret15],
                x[crisis::Down],
                x[crisis::Vol],
                std::abs(x[crisis::DayRet]),
                std::abs(x[crisis::Ret5]),
                std::abs(x[crisis::Ret15])};
  static_assert(std::size(v) == count);
  Raw out;
  for (int i = 0; i < count; ++i) {
    assert(std::isfinite(v[i]));
    out[i] = v[i];
  }
  return out;
}

struct Bits {
  uint64_t w[3]{};
  void set(int i) {
    assert(i < 192);
    w[i / 64] |= uint64_t(1) << (i % 64);
  }
  int first(const Bits &other) const {
    for (int k = 0; k < 3; ++k)
      if (uint64_t u = w[k] & other.w[k])
        return 64 * k + std::countr_zero(u);
    return -1;
  }
};
constexpr int cuts[] = {-60, -36, -18, 18, 36, 60};
constexpr int tails = std::size(cuts);
struct Spec {
  int root, width, history;
  char op;
  std::string name() const {
    int i = root - count;
    auto label = i < 0                         ? roots[root]
                 : i < cohorts::D              ? cohorts::diffusion[i]
                 : i < cohorts::D + cohorts::C ? cohorts::chips[i - cohorts::D]
                                               : cohorts::pressure[i - cohorts::D - cohorts::C];
    return std::string(label) + "." + op + std::to_string(width) + ".z" + std::to_string(history);
  }
};
struct Norm {
  double sum{}, sq{};
  float past[60]{};
  int n{};
  int8_t push(float v, int history) {
    int length = std::min(n, history);
    int z = -128;
    if (length >= 10) {
      double mean = sum / length, var = sq / length - mean * mean;
      if (var > 1e-16)
        z = std::lround(24 * std::clamp((v - mean) / std::sqrt(var), -5., 5.));
    }
    auto &old = past[n++ % history];
    sum += double(v) - old;
    sq += double(v) * v - double(old) * old;
    old = v;
    return int8_t(z);
  }
};
struct Bank {
  std::vector<Spec> specs;
  std::vector<lab::Sample> samples;
  std::vector<int> dates, offsets, months;
  std::vector<std::vector<int8_t>> z;
  std::vector<Bits> flags;
  int days() const { return dates.size(); }
  const Bits *mask(int gate) const { return flags.data() + size_t(gate) * days(); }
  std::string name(int gate) const {
    int cut = cuts[gate % tails];
    return specs[gate / tails].name() + (cut > 0 ? ">=" : "<=") + std::to_string(cut / 24.);
  }
  explicit Bank(int last, bool extended = false) {
    std::vector<Raw> raw;
    std::vector<cohorts::Features> extra;
    for (auto &day : crisis::load(last)) {
      int date = day[0].date;
      if (!std::ranges::any_of(day, &Point::tradable))
        continue;
      flow::Day flow;
      assert(fs::exists(flow::path(date)) && fs::file_size(flow::path(date)) == sizeof flow);
      std::ifstream input(flow::path(date), std::ios::binary), source(cache(date), std::ios::binary);
      Stamp stamp;
      read_at(input, 0, &flow, sizeof flow);
      read_at(source, 0, &stamp, sizeof stamp);
      assert(stamp == flow.stamp);
      cohorts::Frame cross;
      if (extended) {
        std::ifstream c(cohorts::path(date), std::ios::binary);
        read_at(c, 0, &cross, sizeof cross);
        assert(cross.stamp == stamp);
      }
      if (dates.empty() || dates.back() / 100 != date / 100)
        months.push_back(days());
      dates.push_back(date);
      offsets.push_back(samples.size());
      for (auto &r : day)
        if (r.tradable()) {
          if (extended) {
            assert(cross.coverage[r.m] == r.obs && cross.priced[r.m] >= 180);
            extra.push_back(cross.x[r.m]);
          }
          raw.push_back(measure(r, flow.row[r.m]));
          samples.push_back({date, r.m, {r.y[0], r.y[1]}});
        }
    }
    months.push_back(days());
    offsets.push_back(samples.size());
    assert(!dates.empty() && dates.front() < 20240101 && dates.back() >= 20250101);
    // m=mean, d=change, h/l=rolling extremes, r=range. Never span lunch.
    int size = count + (extended ? cohorts::D + cohorts::C + cohorts::P : 0);
    for (int root = 0; root < size; ++root)
      for (int w : {1, 3, 5, 10, 15, 30})
        for (char op : std::string_view("mdhlr"))
          if (w > 1 || op == 'm' || op == 'd')
            for (int look : {10, 20, 60})
              specs.push_back({root, w, look, op});
    z.resize(specs.size());
    flags.resize(specs.size() * tails * days());
#pragma omp parallel for schedule(dynamic)
    for (int root = 0; root < size; ++root) {
      std::vector<float> col;
      col.reserve(raw.size());
      if (root < count) {
        for (auto &v : raw)
          col.push_back(v[root]);
      } else {
        for (auto &v : extra)
          col.push_back(v[root - count]);
      }
      for (int k = 0; k < int(specs.size()); ++k)
        if (specs[k].root == root)
          transform(k, col);
    }
  }

  void transform(int k, const std::vector<float> &col) {
    const auto s = specs[k];
    auto &out = z[k];
    out.assign(col.size(), -128);
    std::array<Norm, M> hist{};
    for (int d = 0; d < days(); ++d) {
      for (int i = offsets[d]; i < offsets[d + 1]; ++i) {
        int m = samples[i].m, lag = s.width - (s.op != 'd');
        if (i - lag < offsets[d] || clock_min(m) - clock_min(samples[i - lag].m) != lag)
          continue;
        float v = col[i];
        if (s.op == 'd')
          v -= col[i - lag];
        else if (lag) {
          float lo = v, hi = v;
          double sum = v;
          for (int j = i - lag; j < i; ++j) {
            sum += col[j];
            lo = std::min(lo, col[j]);
            hi = std::max(hi, col[j]);
          }
          v = s.op == 'm' ? sum / s.width : s.op == 'l' ? lo : s.op == 'h' ? hi : hi - lo;
        }
        int value = out[i] = hist[m].push(v, s.history);
        if (value == -128)
          continue;
        for (int t = 0; t < tails; ++t)
          if (cuts[t] > 0 ? value >= cuts[t] : value <= cuts[t])
            flags[(k * tails + t) * days() + d].set(i - offsets[d]);
      }
    }
  }
};
} // namespace sweep
