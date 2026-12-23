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
size_t fwd(std::string_view s, size_t i, size_t n);
// 字节位 i (≤ s.size()) 退到所在字的首字节 (i = s.size() 不动)
size_t back(std::string_view s, size_t i);
// 前 n 字, 截了补 …
std::string head(std::string_view s, size_t n);

// 显示宽 (等宽字体下的格数): 东亚宽字符 2, 其余 1
size_t width(std::string_view s);

// ---- 空白 ----
inline constexpr std::string_view kSpace = " \t\r\n";
std::string_view trim(std::string_view s);
inline std::string_view first_line(std::string_view s) { return trim(s.substr(0, s.find('\n'))); }
std::string flat(std::string_view s);

// ---- 切 ⇄ 连 ----
std::vector<std::string_view> split(std::string_view s, std::string_view sep);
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
std::string lower(std::string s);

} // namespace base::str
