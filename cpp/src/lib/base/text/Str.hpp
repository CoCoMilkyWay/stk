#pragma once

// 串 (业务无关, 全仓唯一): 字 (UTF-8 码点) / 显示宽 / 裁边 / 切 ⇄ 连 / 小写
//   字数一律按码点算, 截断只落在码点边界: lead 码点首字节 · chars 字数 · fwd 字节位前进 n 字 ⇄ back 字节位退到所在字的首字节 · head 前 n 字 (截了补 …)
//   显示宽 width: 等宽字体下的格数 (东亚宽字符 2, 其余 1)
//   空白 = 空格 / \t / \r / \n: trim 去两端 · first_line 首行 (去两端) · flat 压成单个空格
//   split 按 sep 切 (保留空段: 空串 = 一个空段; 视图指向 s) ⇄ join 逐项 (经投影取串) 以 sep 连; lines = 按 \n 切
//   lower: ASCII 小写 (字节长不变, 非 ASCII 原样)
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

namespace base::str {

// ---- 字 ----
inline bool lead(char ch) { return (static_cast<unsigned char>(ch) & 0xC0) != 0x80; }
inline size_t chars(std::string_view s) { return static_cast<size_t>(std::count_if(s.begin(), s.end(), lead)); }
// 字节位 i 起前进 n 字 (到头为止)
inline size_t fwd(std::string_view s, size_t i, size_t n) {
  for (; i < s.size() && n > 0; --n)
    for (++i; i < s.size() && !lead(s[i]);)
      ++i;
  return i;
}
// 字节位 i (≤ s.size()) 退到所在字的首字节 (i = s.size() 不动)
inline size_t back(std::string_view s, size_t i) {
  while (i < s.size() && !lead(s[i]))
    --i;
  return i;
}
// 前 n 字, 截了补 …
inline std::string head(std::string_view s, size_t n) {
  const size_t e = fwd(s, 0, n);
  return std::string(s.substr(0, e)) + (e < s.size() ? "…" : "");
}

// 显示宽 (等宽字体下的格数): 东亚宽字符 2, 其余 1
inline size_t width(std::string_view s) {
  size_t w = 0;
  for (size_t i = 0; i < s.size();) {
    const unsigned char c = static_cast<unsigned char>(s[i]);
    uint32_t cp = c;
    size_t n = 1;
    if (c >= 0xF0)
      cp = c & 0x07u, n = 4;
    else if (c >= 0xE0)
      cp = c & 0x0Fu, n = 3;
    else if (c >= 0xC0)
      cp = c & 0x1Fu, n = 2;
    for (size_t k = 1; k < n && i + k < s.size(); ++k)
      cp = (cp << 6) | (static_cast<unsigned char>(s[i + k]) & 0x3Fu);
    i += n;
    const bool wide = (cp >= 0x1100 && cp <= 0x115F) || (cp >= 0x2E80 && cp <= 0xA4CF) || (cp >= 0xAC00 && cp <= 0xD7A3) || (cp >= 0xF900 && cp <= 0xFAFF) ||
                      (cp >= 0xFE30 && cp <= 0xFE4F) || (cp >= 0xFF00 && cp <= 0xFF60) || (cp >= 0xFFE0 && cp <= 0xFFE6) || (cp >= 0x20000 && cp <= 0x3FFFD);
    w += wide ? 2 : 1;
  }
  return w;
}

// ---- 空白 ----
inline constexpr std::string_view kSpace = " \t\r\n";
inline std::string_view trim(std::string_view s) {
  const size_t b = s.find_first_not_of(kSpace);
  return b == std::string_view::npos ? std::string_view() : s.substr(b, s.find_last_not_of(kSpace) - b + 1);
}
inline std::string_view first_line(std::string_view s) { return trim(s.substr(0, s.find('\n'))); }
inline std::string flat(std::string_view s) {
  std::string o;
  for (const char ch : s) {
    const bool sp = kSpace.find(ch) != std::string_view::npos;
    if (sp && (o.empty() || o.back() == ' '))
      continue;
    o += sp ? ' ' : ch;
  }
  return o;
}

// ---- 切 ⇄ 连 ----
inline std::vector<std::string_view> split(std::string_view s, std::string_view sep) {
  std::vector<std::string_view> o;
  for (size_t i = 0;;) {
    const size_t j = s.find(sep, i);
    o.push_back(s.substr(i, j == std::string_view::npos ? std::string_view::npos : j - i));
    if (j == std::string_view::npos)
      return o;
    i = j + sep.size();
  }
}
inline std::vector<std::string_view> lines(std::string_view s) { return split(s, "\n"); }
template <class R, class P = std::identity>
std::string join(const R &v, std::string_view sep, P p = {}) {
  std::string s;
  bool first = true;
  for (const auto &x : v) {
    if (!first)
      s += sep;
    first = false;
    s += std::invoke(p, x);
  }
  return s;
}

// ---- 小写 ----
inline std::string lower(std::string s) {
  for (char &ch : s)
    if (ch >= 'A' && ch <= 'Z')
      ch = static_cast<char>(ch - 'A' + 'a');
  return s;
}

} // namespace base::str
