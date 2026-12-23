#include "lib/base/text/Format.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <iterator>

// 本 TU 依赖 NaN / Inf 判定, 必须 precise-math (cmake/Math.cmake MATH_PRECISE 列表)
#ifdef __FAST_MATH__
#error "lib/base/text/Format.cpp 依赖 NaN/Inf 判定, 需加入 cmake/Math.cmake 的 MATH_PRECISE 列表"
#endif

namespace base {

std::string vstrf(const char *fmt, va_list ap) {
  va_list aq;
  va_copy(aq, ap);
  const int n = std::vsnprintf(nullptr, 0, fmt, aq);
  va_end(aq);
  assert(n >= 0 && "格式串非法");
  std::string s(static_cast<size_t>(n), '\0');
  std::vsnprintf(s.data(), s.size() + 1, fmt, ap);
  return s;
}
std::string strf(const char *fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  std::string s = vstrf(fmt, ap);
  va_end(ap);
  return s;
}

std::string fin(const char *f, double x, double k) { return std::isfinite(x) ? strf(f, x * k) : kNa; }

std::string money(double yuan, bool sign) {
  if (!std::isfinite(yuan))
    return kNa;
  const double a = std::abs(yuan);
  if (a < 0.5)
    return "0";
  struct Tier {
    double unit;
    const char *name;
  };
  static constexpr Tier kTiers[] = {{1e12, "万亿"}, {1e8, "亿"}, {1e4, "万"}, {1, "元"}};
  const Tier &t = *std::find_if(std::begin(kTiers), std::end(kTiers), [&](const Tier &x) { return a >= x.unit || x.unit == 1; });
  const double x = a / t.unit;
  const int prec = t.unit == 1 || x >= 100 ? 0 : x >= 10 ? 1
                                                         : 2;
  return strf("%s%.*f%s", yuan < 0 ? "-" : sign ? "+"
                                                : "",
              prec, x, t.name);
}

std::string count(double n) {
  if (!std::isfinite(n))
    return kNa;
  const double a = std::abs(n);
  return a >= 1e9 ? strf("%.1fG", n / 1e9) : a >= 1e6 ? strf("%.1fM", n / 1e6)
                                         : a >= 1e3   ? strf("%.1fK", n / 1e3)
                                                      : strf("%.0f", n);
}

std::string bytes(double b) {
  if (!std::isfinite(b))
    return kNa;
  constexpr double K = 1024.0, M = K * K, G = M * K;
  const double a = std::abs(b);
  return a >= G ? strf("%.2fGB", b / G) : a >= M ? strf("%.1fMB", b / M)
                                      : a >= K   ? strf("%.1fKB", b / K)
                                                 : strf("%.0fB", b);
}

std::string thou(double v) {
  if (!std::isfinite(v))
    return kNa;
  const long long n = std::llround(v);
  const std::string d = std::to_string(n < 0 ? -n : n);
  std::string o = n < 0 ? "-" : "";
  for (size_t i = 0; i < d.size(); ++i) {
    if (i > 0 && (d.size() - i) % 3 == 0)
      o += ',';
    o += d[i];
  }
  return o;
}

std::string dur(double sec) {
  if (!std::isfinite(sec))
    return kNa;
  const int n = static_cast<int>(sec);
  return sec < 10.0     ? strf("%.1fs", sec)
         : sec < 60.0   ? strf("%ds", n)
         : sec < 3600.0 ? strf("%dm%02ds", n / 60, n % 60)
                        : strf("%dh%02dm", n / 3600, n % 3600 / 60);
}

void fmt_compress_exp(char *buf) {
  char *e = std::strchr(buf, 'e');
  if (!e)
    return;
  char *w = e + 1;
  const char *r = e + 1;
  if (*r == '+' || *r == '-') {
    if (*r == '-')
      *w++ = '-';
    ++r;
  }
  while (*r == '0' && r[1] != '\0')
    ++r;
  while (*r)
    *w++ = *r++;
  *w = '\0';
}

void fmt_width(char *out, size_t cap, float v, int n, bool fixed_zero_ok) {
  assert(n >= 3 && cap > static_cast<size_t>(n));
  char buf[48];
  auto fits = [&] { return std::strlen(buf) <= static_cast<size_t>(n); };
  auto emit = [&](const char *s) { snprintf(out, cap, "%*s", n, s); };

  if (v != v)
    return emit("nan");
  if (std::isinf(v))
    return emit(v > 0.0f ? "inf" : (n >= 4 ? "-inf" : "-in"));
  if (v == 0.0f)
    return emit("0");

  // 1. 定点
  for (int d = n - 2; d >= 0; --d) {
    snprintf(buf, sizeof(buf), "%.*f", d, v);
    if (!fits())
      continue;
    if (fixed_zero_ok)
      return emit(buf);
    bool nonzero = false;
    for (const char *p = buf; *p; ++p)
      nonzero |= (*p >= '1' && *p <= '9');
    if (nonzero)
      return emit(buf);
    break; // 已全零, 更少小数位只会更零 → 换记法
  }

  // 2. SI 后缀
  const float av = std::fabs(v);
  int e3 = static_cast<int>(std::floor(std::log10(av) / 3.0f));
  float m = v / std::pow(10.0f, static_cast<float>(3 * e3));
  if (std::fabs(m) >= 999.5f) { // 舍入会进位成 "1000x" → 直接升一级后缀
    ++e3;
    m /= 1000.0f;
  }
  if (e3 != 0 && e3 >= -8 && e3 <= 8) {
    static constexpr char kSuffix[] = "yzafpnum kMGTPEZY"; // 下标 e3 + 8
    for (int d = n - 3; d >= 0; --d) {
      snprintf(buf, sizeof(buf), "%.*f%c", d, m, kSuffix[e3 + 8]);
      if (fits())
        return emit(buf);
    }
  }

  // 3. e 记法
  for (int d = n - 3; d >= 0; --d) {
    snprintf(buf, sizeof(buf), "%.*e", d, v);
    fmt_compress_exp(buf);
    if (fits())
      return emit(buf);
  }

  // 4. 仅指数
  snprintf(buf, sizeof(buf), "%se%d", v < 0.0f ? "-" : "", static_cast<int>(std::floor(std::log10(av))));
  if (fits())
    return emit(buf);

  // 5. 放不下
  std::memset(out, '#', static_cast<size_t>(n));
  out[n] = '\0';
}

} // namespace base
