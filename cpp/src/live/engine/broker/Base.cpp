#include "live/engine/broker/Base.hpp"

#include "lib/base/os/Sys.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/rule/AClock.hpp"

#include <cassert>
#include <cctype>
#include <cstdlib>
#include <ctime>
#include <utility>

namespace live {

void fail(std::string why) {
  trace::ev("fail", {{"why", why}});
  throw Fail{std::move(why)};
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
  const std::tm tm = base::local_tm(t);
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
  const rule::aclock::Phase p = rule::aclock::phase_of(sec);
  if (p != rule::aclock::kPhaseOpenMatch && p != rule::aclock::kPhaseLunch)
    return {};
  const std::string lo = base::hms(rule::aclock::begin_of(p)), hi = base::hms(rule::aclock::end_of(p));
  return strf("%s 在只收单不撮合的 %s ~ %s, 盘口不作数, %s 后再下", base::hms(sec).c_str(), lo.c_str(), hi.c_str(), hi.c_str());
}

} // namespace live
