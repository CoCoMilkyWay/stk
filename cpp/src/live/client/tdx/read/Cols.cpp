#include "live/client/tdx/read/Cols.hpp"

#include <cctype>
#include <cmath>
#include <cstdlib>

#include "live/broker/Base.hpp"

namespace live::tdx::cols {

namespace {

bool digit(char c) { return std::isdigit(static_cast<unsigned char>(c)) != 0; }

long integer(const char *tab, const std::string &s) {
  char *e = nullptr;
  const long v = std::strtol(s.c_str(), &e, 10);
  need(!s.empty() && e && !*e, "%s列「%s」不是整数", tab, s.c_str());
  return v;
}

} // namespace

const std::string &cell(const Cells &f, int c) {
  need(c >= 0 && static_cast<size_t>(c) < f.size(), "应答行只 %zu 列, 取不到列 %d", f.size(), c);
  return f[static_cast<size_t>(c)];
}

bool isclose(double a, double b, double rel, double abs) { return std::fabs(a - b) <= std::max(rel * std::max(std::fabs(a), std::fabs(b)), abs); }

void need_row(const char *tab, bool ok, const std::string &key, const char *what) {
  if (!ok)
    fail(strf("%s %s %s", tab, key.c_str(), what));
}

namespace as {

std::string Text::get(const char *, const Cells &f, int c) { return cell(f, c); }

std::string Name::get(const char *tab, const Cells &f, int c) {
  const std::string &s = cell(f, c);
  need(!s.empty(), "%s名称为空", tab);
  return s;
}

std::string Code::get(const char *tab, const Cells &f, int c) {
  const std::string &s = cell(f, c);
  need(s.size() == 6 && std::all_of(s.begin(), s.end(), digit), "%s非法代码「%s」", tab, s.c_str());
  return s;
}

int Clock::get(const char *tab, const Cells &f, int c) {
  const std::string &s = cell(f, c);
  const int sec = parse_sec(s);
  need(sec >= 0, "%s时间「%s」不认识", tab, s.c_str());
  return sec;
}

base::Ymd Ymd::get(const char *tab, const Cells &f, int c) {
  const std::string &s = cell(f, c);
  const base::Ymd d = s.size() == 8 ? base::parse_ymd(s) : 0;
  need(d != 0, "%s日期「%s」不认识", tab, s.c_str());
  return d;
}

double Num::get(const char *tab, const Cells &f, int c) {
  const std::string &s = cell(f, c);
  const std::optional<double> v = parse_num(s);
  need(v.has_value(), "%s列「%s」不是数", tab, s.c_str());
  return *v;
}

std::optional<double> NumOr::get(const char *tab, const Cells &f, int c) {
  if (cell(f, c).empty())
    return std::nullopt;
  return Num::get(tab, f, c);
}

int64_t Shares::get(const char *tab, const Cells &f, int c) {
  const double v = Num::get(tab, f, c);
  const int64_t n = static_cast<int64_t>(std::llround(v));
  need(std::fabs(v - static_cast<double>(n)) < 1e-4, "%s股数「%s」不是整数", tab, cell(f, c).c_str());
  return n;
}

std::optional<int64_t> SharesOr::get(const char *tab, const Cells &f, int c) {
  if (cell(f, c).empty())
    return std::nullopt;
  return Shares::get(tab, f, c);
}

rule::Exch Flag::get(const char *tab, const Cells &f, int c) {
  const std::string &s = cell(f, c);
  switch (integer(tab, s)) {
  case 0:
    return rule::kExchSz;
  case 1:
    return rule::kExchSh;
  case 60:
    return rule::kExchBj;
  default:
    fail(strf("%s沪深标志「%s」不认识", tab, s.c_str()));
  }
}

int Side::get(const char *tab, const Cells &f, int c) {
  const std::string &s = cell(f, c);
  if (s == "买入")
    return kBuy;
  if (s == "卖出")
    return kSell;
  fail(strf("%s买卖方向「%s」不认识", tab, s.c_str()));
}

live::Sides<int64_t> Sides::get(const char *tab, const Cells &f, int c) {
  live::Sides<int64_t> b;
  b[kBuy] = Shares::get(tab, f, c);
  b[kSell] = Shares::get(tab, f, c + 1);
  return b;
}

std::array<std::pair<std::string, std::string>, 3> Groups::get(const char *, const Cells &f, int c) {
  std::array<std::pair<std::string, std::string>, 3> g;
  for (int i = 0; i < 3; ++i)
    g[static_cast<size_t>(i)] = {cell(f, c + 3 * i), cell(f, c + 3 * i + 1)};
  return g;
}

} // namespace as

// ---- 索引 ----

Fills Tally::build(const char *tab, std::vector<Fill> rows) {
  std::stable_sort(rows.begin(), rows.end(), [](const Fill &a, const Fill &b) { return std::tie(a.sec, a.fill_id) < std::tie(b.sec, b.fill_id); });
  Keyed<Traded> by;
  for (const Fill &r : rows) {
    const auto [it, fresh] = by.at.emplace(r.code, by.list.size());
    if (fresh) {
      Traded t;
      static_cast<Sec &>(t) = r;
      by.list.push_back(t);
    }
    Traded &t = by.list[it->second];
    need(t.exch == r.exch, "%s %s 沪深标志不一致", tab, r.code.c_str());
    t.qty[r.side] += r.qty;
    t.amount[r.side] += r.amount;
  }
  return {std::move(rows), std::move(by)};
}

} // namespace live::tdx::cols
