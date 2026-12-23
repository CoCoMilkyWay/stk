#pragma once
#include "data/panel.hpp"
#include <algorithm>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <span>
#include <utility>

namespace lab {
using Column = std::vector<float>;
struct Sample {
  int date, m;
  Label y[2];
};
struct Range {
  int lo, hi;
};
struct Data {
  std::vector<Day> days;
  std::vector<Sample> rows;
  std::vector<int> offsets;
  std::vector<Column> x;
  std::vector<std::string> keys;
  int validation{}, test{};

  explicit Data(int last) {
    std::vector<int> dates;
    for (auto &p : fs::directory_iterator("cache/panel"))
      if (p.path().extension() == ".bin" && std::stoi(p.path().stem()) <= last)
        dates.push_back(std::stoi(p.path().stem()));
    std::ranges::sort(dates);
    assert(!dates.empty());
    days.resize(dates.size());
    for (int d = 0; d < int(days.size()); ++d) {
      auto &day = days[d];
      auto path = panel_path(dates[d]);
      assert(fs::exists(path) && fs::file_size(path) == sizeof day);
      assert(!fs::exists(cache(dates[d])) || fs::last_write_time(path) >= fs::last_write_time(cache(dates[d])));
      std::ifstream in(path, std::ios::binary);
      read_at(in, 0, &day, sizeof day);
      assert(day.date == dates[d] && (d == 0 || day.prev == dates[d - 1]));
      validation += day.date < 20250101;
      test += day.date < 20260101;
      offsets.push_back(rows.size());
      for (int m = 0; m < M; ++m) {
        auto &r = day.row[m];
        if (r.quotes >= min_quotes && eligible(m, 1) && eligible(m, 2))
          rows.push_back({day.date, m, {r.y[0], r.y[1]}});
      }
    }
    offsets.push_back(rows.size());
    assert(validation > 60 && test > validation);
    constexpr int windows[] = {1, 5, 15, 30, -5, -15, -30};
    for (auto name : names)
      for (int w : windows)
        keys.push_back(std::string(name) + (w < 0 ? ".diff" : ".ma") + std::to_string(std::abs(w)));
    x.resize(keys.size());
#pragma omp parallel for schedule(dynamic)
    for (int k = 0; k < int(keys.size()); ++k)
      x[k] = transform(k / std::size(windows), windows[k % std::size(windows)]);
  }

  int index(const std::string &key) const {
    auto i = std::ranges::find(keys, key);
    assert(i != keys.end());
    return i - keys.begin();
  }

  // Compute each z-score BEFORE inserting today's value, including on the test dates.
  Column transform(int k, int w) const {
    static constexpr int history = 60;
    struct Rolling {
      double buf[history]{}, sum{}, ss{};
      int count{};
      float push(double v) {
        int n = std::min(count, history);
        float z = NAN;
        if (n >= 20) {
          double mean = sum / n, var = ss / n - mean * mean;
          if (var > 1e-16)
            z = std::clamp((v - mean) / std::sqrt(var), -6., 6.);
        }
        double &old = buf[count++ % history];
        sum += v - old;
        ss += v * v - old * old;
        old = v;
        return z;
      }
    };
    std::array<Rolling, M> stats{};
    Column out(rows.size(), NAN);
    for (int d = 0; d < int(days.size()); ++d) {
      auto r = days[d].row;
      for (int j = offsets[d]; j < offsets[d + 1]; ++j) {
        int m = rows[j].m;
        int begin = m - (w < 0 ? -w : w - 1);
        if (begin < 0 || clock_min(m) - clock_min(begin) != m - begin)
          continue;
        double v = 0;
        bool ok = true;
        for (int b = begin; b <= m; ++b) {
          ok &= r[b].quotes >= min_quotes;
          v += r[b].x[k];
        }
        if (ok)
          out[j] = stats[m].push(w < 0 ? r[m].x[k] - r[begin].x[k] : v / w);
      }
    }
    return out;
  }
};

struct Score {
  int a, b = -1;
  char op = ' ';
  std::string name(const Data &data) const { return b < 0 ? data.keys[a] : data.keys[a] + op + data.keys[b]; }
  float eval(const Data &data, int i) const {
    float v = data.x[a][i];
    if (b < 0)
      return v;
    float u = data.x[b][i];
    switch (op) {
    case '+':
      return (v + u) * .70710678f;
    case '-':
      return (v - u) * .70710678f;
    case '*':
      return v * u;
    case '>':
      return u > 1 ? v : NAN;
    case '<':
      return u < -1 ? v : NAN;
    }
    assert(false);
    return NAN;
  }
};

inline Score parse(const Data &data, const std::string &s) {
  auto p = s.find_first_of("+-*><");
  if (p == s.npos)
    return {data.index(s)};
  return {data.index(s.substr(0, p)), data.index(s.substr(p + 1)), s[p]};
}

struct Moment {
  int n{};
  double x{}, y{}, xy{}, xx{}, yy{};
  void add(double a, double b) {
    ++n;
    x += a;
    y += b;
    xy += a * b;
    xx += a * a;
    yy += b * b;
  }
  double cov() const { return n ? xy - x * y / n : 0; }
  double ic() const {
    if (n < 2)
      return 0;
    double vx = xx - x * x / n, vy = yy - y * y / n;
    return vx > 0 && vy > 0 ? cov() / std::sqrt(vx * vy) : 0;
  }
};
struct Predict {
  Moment pooled;
  std::vector<Moment> daily;
  double cluster_t() const {
    if (pooled.n < 2)
      return 0;
    double a = pooled.x / pooled.n, b = pooled.y / pooled.n, ss = 0;
    for (auto &d : daily) {
      double c = d.xy - a * d.y - b * d.x + d.n * a * b;
      ss += c * c;
    }
    return ss > 0 ? pooled.cov() / std::sqrt(ss) : 0;
  }
};

struct Trade {
  int date{}, m{}, side{};
  double score{}, target{}, gross{}, fill{}, stuck{};
  double net(double fee = 30) const { return gross - fee * fill; }
};
inline Trade trade(const Sample &s, int side, double score, int lag = 1) {
  auto &y = s.y[lag - 1];
  return {s.date, s.m, side, score, y.target, side * y.gross, y.filled, side > 0 ? y.stuckLong : y.stuckShort};
}
struct Summary {
  int n{}, wins{};
  double gross{}, net{}, ss{}, worst{}, fill{}, stuck{};
  void add(Trade t) {
    ++n;
    wins += t.net() > 0;
    gross += t.gross;
    net += t.net();
    ss += t.net() * t.net();
    worst = std::min(worst, t.net());
    fill += t.fill;
    stuck += t.stuck;
  }
  double avg(double v) const { return n ? v / n : 0; }
  double t() const {
    double v = ss - net * avg(net);
    return n > 1 && v > 0 ? net / std::sqrt(v * n / (n - 1)) : 0;
  }
};

struct Rule {
  Score score;
  float threshold;
  int tail, sign;
  int side(float x) const {
    if (tail >= 0 && x >= threshold)
      return sign;
    if (tail <= 0 && x <= -threshold)
      return -sign;
    return 0;
  }
};
} // namespace lab
