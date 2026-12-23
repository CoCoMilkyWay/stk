#pragma once
#include "model/research.hpp"

namespace lab {
// Sufficient statistics for an expanding ridge fit. No labels from the month
// being predicted may enter the normal equations until that month is over.
struct Ridge {
  using Vec = std::vector<double>;
  int p, n{};
  Vec gram, rhs;
  explicit Ridge(int width) : p(width), gram(p * p), rhs(p) {}
  void add(const Vec &v, double y) {
    ++n;
    for (int j = 0; j < p; ++j) {
      rhs[j] += v[j] * std::clamp(y, -120., 120.);
      for (int k = 0; k <= j; ++k)
        gram[j * p + k] += v[j] * v[k];
    }
  }
  Vec fit() const {
    Vec a = gram, b = rhs;
    for (int i = 0; i < p; ++i) {
      if (i)
        a[i * p + i] += .5 * n;
      for (int j = 0; j <= i; ++j) {
        double v = a[i * p + j];
        for (int k = 0; k < j; ++k)
          v -= a[i * p + k] * a[j * p + k];
        if (j == i) {
          assert(v > 0);
          a[i * p + j] = std::sqrt(v);
        } else {
          a[i * p + j] = v / a[j * p + j];
          b[i] -= a[i * p + j] * b[j];
        }
      }
      b[i] /= a[i * p + i];
    }
    for (int i = p - 1; i >= 0; --i) {
      for (int j = i + 1; j < p; ++j)
        b[i] -= a[j * p + i] * b[j];
      b[i] /= a[i * p + i];
    }
    return b;
  }
};

inline Column forecast(const Data &data, bool price, bool book) {
  std::vector<int> signals, states;
  if (price) {
    for (auto key : {"ret.ma1", "ret.ma5", "ret.ma15", "ret.ma30", "day_ret.ma1", "up.ma1", "up.ma5"})
      signals.push_back(data.index(key));
    for (auto key : {"vol.ma5", "dispersion.ma1"})
      states.push_back(data.index(key));
  }
  if (book) {
    for (auto key : {"flow.ma1", "flow.ma5", "flow.ma15", "flow_eq.ma5", "supply.ma5", "add.ma1", "pull.ma5", "imb.ma1",
                     "imb.diff5", "imb1.diff5", "pressure.ma1", "slope.ma1", "refill.ma5", "bid_flux.ma1",
                     "ask_flux.ma1", "thin_flow.ma5", "lock_skew.ma1", "sweep.ma5"})
      signals.push_back(data.index(key));
    for (auto key : {"depth_cap.ma1", "depth_turn.ma1", "spread.ma1", "same_stock_qty.ma1", "trade_cap.ma5"})
      states.push_back(data.index(key));
  }
  Ridge model(2 + states.size() + signals.size() * (2 + states.size()));
  Column out(data.rows.size(), NAN);
  Ridge::Vec v(model.p);
  auto make_row = [&](int i) {
    auto z = [&](int k) {
      float x = data.x[k][i];
      return std::isfinite(x) ? std::clamp(x, -4.f, 4.f) : 0.f;
    };
    int p = 0;
    v[p++] = 1;
    v[p++] = data.rows[i].m < 15;
    for (int k : states)
      v[p++] = z(k);
    for (int k : signals) {
      v[p++] = z(k);
      v[p++] = z(k) * v[1];
      for (int s : states)
        v[p++] = z(k) * z(s);
    }
    assert(p == model.p);
  };
  for (int d = 0, end; d < int(data.days.size()); d = end) {
    end = d + 1;
    while (end < int(data.days.size()) && data.days[end].date / 100 == data.days[d].date / 100)
      ++end;
    if (model.n >= 15000) {
      auto beta = model.fit();
      for (int i = data.offsets[d]; i < data.offsets[end]; ++i) {
        make_row(i);
        out[i] = std::inner_product(beta.begin(), beta.end(), v.begin(), 0.);
      }
    }
    for (int i = data.offsets[d]; i < data.offsets[end]; ++i) {
      make_row(i);
      if (d >= 25)
        model.add(v, data.rows[i].y[0].target);
    }
  }
  return out;
}
} // namespace lab
