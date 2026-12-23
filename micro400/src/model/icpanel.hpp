#pragma once
#include "model/research.hpp"
#include <sstream>

namespace timing {
struct Panel {
  std::vector<std::string> names;
  std::vector<lab::Column> scores;
  std::vector<lab::Sample> rows;
  std::vector<int> days, months;
  int validation{};
  explicit Panel(const fs::path &path) {
    std::ifstream in(path);
    std::string line, part;
    std::getline(in, line);
    assert(line.starts_with("date,time,"));
    std::istringstream header(line.substr(10));
    while (std::getline(header, part, ','))
      names.push_back(part);
    assert(!names.empty());
    scores.resize(names.size());
    Day market{};
    int m = 0;
    while (std::getline(in, line)) {
      const char *p = line.c_str();
      char *end;
      int date = std::strtol(p, &end, 10);
      assert(*end == ',');
      int time = std::strtol(end + 1, &end, 10);
      if (date != market.date) {
        assert(date > market.date);
        if (date / 100 != market.date / 100)
          months.push_back(rows.size());
        std::ifstream file(panel_path(date), std::ios::binary);
        read_at(file, 0, &market, sizeof market);
        assert(market.date == date);
        days.push_back(rows.size());
        m = 0;
      }
      while (m < M && hhmm(m) < time)
        ++m;
      assert(m < M && hhmm(m) == time && eligible(m, 1) && eligible(m, 2));
      auto &r = market.row[m];
      rows.push_back({date, m, {r.y[0], r.y[1]}});
      validation += date < 20260101;
      ++m;
      for (auto &col : scores) {
        assert(*end == ',');
        p = end + 1;
        double x = std::strtod(p, &end);
        assert(end != p && (std::isnan(x) || (x >= 0 && x <= 1)));
        col.push_back(x);
      }
      assert(!*end);
    }
    assert(validation > 0 && validation < int(rows.size()));
    months.push_back(rows.size());
    days.push_back(rows.size());
  }
  int index(const std::string &name) const {
    auto it = std::ranges::find(names, name);
    assert(it != names.end());
    return it - names.begin();
  }
};

inline std::vector<double> ranks(const std::vector<double> &v) {
  std::vector<int> idx(v.size());
  std::iota(idx.begin(), idx.end(), 0);
  std::ranges::sort(idx, {}, [&](int i) { return v[i]; });
  std::vector<double> r(v.size());
  for (int i = 0, j; i < int(v.size()); i = j) {
    j = i + 1;
    while (j < int(v.size()) && v[idx[j]] == v[idx[i]])
      ++j;
    for (int k = i; k < j; ++k)
      r[idx[k]] = (i + j - double(v.size())) / v.size();
  }
  return r;
}
inline double spearman(const std::vector<double> &a, const std::vector<double> &b) {
  assert(a.size() == b.size());
  if (a.size() < 2)
    return NAN;
  auto x = ranks(a), y = ranks(b);
  lab::Moment v;
  for (size_t i = 0; i < a.size(); ++i)
    v.add(x[i], y[i]);
  return v.xx > 0 && v.yy > 0 ? v.ic() : NAN;
}
} // namespace timing
