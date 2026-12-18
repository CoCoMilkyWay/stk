#include "live/Base.hpp"

#include "define/AClock.hpp"
#include "misc/cross_platform.hpp"
#include "misc/date.hpp"

#include <cassert>
#include <cctype>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <utility>

namespace live {

void fail(std::string why) {
  trace::ev("fail", {{"why", why}});
  throw Fail{std::move(why)};
}

std::string strf(const char *fmt, ...) {
  va_list a, b;
  va_start(a, fmt);
  va_copy(b, a);
  const int n = std::vsnprintf(nullptr, 0, fmt, a);
  va_end(a);
  assert(n >= 0);
  std::string s(static_cast<size_t>(n), '\0');
  std::vsnprintf(s.data(), s.size() + 1, fmt, b);
  va_end(b);
  return s;
}

std::optional<double> parse_num(std::string_view s) {
  const std::string t(s);
  char *e = nullptr;
  const double v = std::strtod(t.c_str(), &e);
  if (e == t.c_str())
    return std::nullopt;
  while (*e && std::isspace(static_cast<unsigned char>(*e)))
    ++e;
  return *e ? std::nullopt : std::optional<double>(v);
}

int sec_now() {
  const std::time_t t = std::time(nullptr);
  const std::tm tm = safe_localtime(&t);
  return tm.tm_hour * 3600 + tm.tm_min * 60 + tm.tm_sec;
}

int parse_sec(std::string_view s) {
  const auto dig = [](char c) { return std::isdigit(static_cast<unsigned char>(c)) != 0; };
  if (s.size() != 8 || !dig(s[0]) || !dig(s[1]) || s[2] != ':' || !dig(s[3]) || !dig(s[4]) || s[5] != ':' || !dig(s[6]) || !dig(s[7]))
    return -1;
  const int h = (s[0] - '0') * 10 + (s[1] - '0');
  const int m = (s[3] - '0') * 10 + (s[4] - '0');
  const int c = (s[6] - '0') * 10 + (s[7] - '0');
  if (h > 23 || m > 59 || c > 59)
    return -1;
  return h * 3600 + m * 60 + c;
}

std::string quiet(int sec) {
  const aclock::Phase p = aclock::phase_of(sec);
  if (p != aclock::OpenMatch && p != aclock::Lunch)
    return {};
  const std::string lo = misc::hms(aclock::begin_of(p)), hi = misc::hms(aclock::end_of(p));
  return strf("%s 在只收单不撮合的 %s ~ %s, 盘口不作数, %s 后再下", misc::hms(sec).c_str(), lo.c_str(), hi.c_str(), hi.c_str());
}

} // namespace live
