#include "agent/engine/base/Text.hpp"
#include "lib/base/text/Str.hpp"
#include "lib/math/order/Rank.hpp"
#include <chrono>
#include <ctime>
#include <fstream>

namespace agent::text {

std::string plain(std::string s) {
  std::erase(s, '`');
  return s;
}

std::string cell(std::string_view s) {
  std::string o;
  o.reserve(s.size());
  for (const char ch : s) {
    if (ch == '|')
      o += "\\|";
    else
      o += ch == '\n' ? ' ' : ch;
  }
  return o;
}

void Table::add(std::span<const std::string> row) {
  assert(row.size() == head.size() && "表格行列数须一致");
  std::vector<std::string> r;
  for (const std::string &v : row)
    r.push_back(cell(v));
  rows.push_back(std::move(r));
}

std::string Table::str() const {
  std::string out = "|";
  for (const std::string &h : head)
    out += " " + cell(h) + " |";
  out += "\n|";
  for (size_t i = 0; i < head.size(); ++i)
    out += "---|";
  out += "\n";
  for (const std::vector<std::string> &r : rows) {
    out += "|";
    for (const std::string &v : r)
      out += " " + v + " |";
    out += "\n";
  }
  return out;
}

std::string Table::pretty() const {
  std::vector<size_t> w(head.size(), 3);
  for (size_t i = 0; i < head.size(); ++i)
    w[i] = std::max(w[i], base::str::width(cell(head[i])));
  for (const std::vector<std::string> &r : rows)
    for (size_t i = 0; i < r.size(); ++i)
      w[i] = std::max(w[i], base::str::width(r[i]));
  const auto line = [&](const std::vector<std::string> &r) {
    std::string o = "|";
    for (size_t i = 0; i < r.size(); ++i)
      o += " " + r[i] + std::string(w[i] - base::str::width(r[i]), ' ') + " |";
    return o + "\n";
  };
  std::vector<std::string> h;
  for (const std::string &x : head)
    h.push_back(cell(x));
  std::string out = line(h) + "|";
  for (const size_t x : w)
    out += " " + std::string(x, '-') + " |";
  out += "\n";
  for (const std::vector<std::string> &r : rows)
    out += line(r);
  return out;
}

std::vector<std::string> words(std::string_view q) {
  using base::str::kSpace;
  std::vector<std::string> ws;
  for (size_t a = q.find_first_not_of(kSpace); a != std::string_view::npos;) {
    const size_t b = std::min(q.find_first_of(kSpace, a), q.size());
    ws.push_back(base::str::lower(std::string(q.substr(a, b - a))));
    a = q.find_first_not_of(kSpace, b);
  }
  return ws;
}

bool has_word(std::string_view hay, std::string_view w) {
  const auto cls = [](char ch) { return ch >= 'a' && ch <= 'z' ? 1 : ch >= '0' && ch <= '9' ? 2
                                                                                            : 0; };
  const bool whole = w.size() <= kShortWord && std::none_of(w.begin(), w.end(), [&](char ch) { return cls(ch) == 0; });
  for (size_t p = hay.find(w); p != std::string_view::npos; p = hay.find(w, p + 1))
    if (!whole || ((p == 0 || cls(hay[p - 1]) != cls(w.front())) && (p + w.size() == hay.size() || cls(hay[p + w.size()]) != cls(w.back()))))
      return true;
  return false;
}

std::string local(const char *f, bool ms) {
  const auto t = std::chrono::system_clock::now();
  const std::time_t s = std::chrono::system_clock::to_time_t(t);
  std::tm tm{};
  localtime_r(&s, &tm);
  char b[64];
  const size_t n = std::strftime(b, sizeof(b), f, &tm);
  if (ms)
    std::snprintf(b + n, sizeof(b) - n, ".%03d", static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(t.time_since_epoch()).count() % 1000));
  return b;
}

void write_file(const std::filesystem::path &p, std::string_view s) {
  std::filesystem::create_directories(p.parent_path());
  std::ofstream f(p, std::ios::binary | std::ios::trunc);
  assert(f && "文件写不开");
  f << s;
  assert(f.good() && "文件写入失败");
}

std::pair<double, double> range(std::span<const double> v) {
  double lo = INFINITY, hi = -INFINITY;
  for (const double x : v)
    if (std::isfinite(x))
      lo = std::min(lo, x), hi = std::max(hi, x);
  return {lo, hi};
}

std::string tail(const char *unit, int all, int skip, int n) {
  if (skip + n >= all)
    return {};
  return "没列完: 共 " + base::thou(all) + " " + unit + ", 接着看 skip=" + std::to_string(skip + n);
}

std::string bars(const std::vector<double> &v, size_t cap) {
  const size_t w = std::max<size_t>(1, spark_bin(v.size(), cap));
  std::vector<double> b;
  for (size_t i = 0; i < v.size(); i += w) {
    double s = 0.0;
    int n = 0;
    for (size_t j = i; j < std::min(v.size(), i + w); ++j)
      if (std::isfinite(v[j]))
        s += v[j], ++n;
    b.push_back(n ? s / n : NAN);
  }
  const auto [lo, hi] = range(b);
  std::string s;
  for (const double x : b)
    s += !std::isfinite(x) ? "·" : kBar[hi > lo ? std::min(7, static_cast<int>((x - lo) / (hi - lo) * 8.0)) : 3];
  return s;
}

std::string bars_in(const std::vector<double> &v, double lo, double hi) {
  std::string s;
  for (const double x : v)
    s += !std::isfinite(x) ? "·" : kBar[hi > lo ? std::clamp(static_cast<int>((x - lo) / (hi - lo) * 8.0), 0, 7) : 3];
  return s;
}

std::vector<std::string> kline(const std::vector<double> &v, int rows) {
  assert(rows >= 1);
  const int L = 2 * rows;
  std::vector<int> lv(v.size(), -1);
  math::rank::value_runs(v.size(), [&](size_t i) { return v[i]; }, [&](std::span<const uint32_t> ids, int i, int j, int m) {
    for (const uint32_t k : ids)
      lv[k] = static_cast<int>(std::lround(math::rank::pct<double>(i, j, m) * (L - 1))); });
  std::vector<std::string> o(static_cast<size_t>(rows));
  for (size_t i = 0; i < v.size(); ++i) {
    int a = lv[i], b = lv[i];
    if (a >= 0 && i > 0 && lv[i - 1] >= 0 && lv[i - 1] < a)
      a = lv[i - 1] + 1;
    else if (a >= 0 && i > 0 && lv[i - 1] > a)
      b = lv[i - 1] - 1;
    for (int r = 0; r < rows; ++r) {
      const int dn = 2 * (rows - 1 - r), up = dn + 1;
      const bool u = a >= 0 && a <= up && up <= b, d = a >= 0 && a <= dn && dn <= b;
      o[static_cast<size_t>(r)] += u && d ? "█" : u ? "▀"
                                              : d   ? "▄"
                                                    : " ";
    }
  }
  return o;
}

std::vector<std::string> vbars(const std::vector<double> &v) {
  const auto [lo, hi] = range(v);
  const double top = lo <= hi ? std::max(std::abs(lo), std::abs(hi)) : 0.0;
  std::string up, sign;
  for (const double x : v) {
    const bool ok = std::isfinite(x) && x != 0.0 && top > 0.0;
    up += !std::isfinite(x) ? "·" : ok ? kBar[std::clamp(static_cast<int>(std::ceil(std::abs(x) / top * 8.0)), 1, 8) - 1]
                                       : " ";
    sign += !ok ? " " : x > 0.0 ? "+"
                                : "-";
  }
  return {up, sign};
}

} // namespace agent::text
