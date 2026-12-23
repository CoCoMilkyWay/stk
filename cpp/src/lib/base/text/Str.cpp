#include "lib/base/text/Str.hpp"

#include <cstdint>

namespace base::str {

size_t fwd(std::string_view s, size_t i, size_t n) {
  for (; i < s.size() && n > 0; --n)
    for (++i; i < s.size() && !lead(s[i]);)
      ++i;
  return i;
}

size_t back(std::string_view s, size_t i) {
  while (i < s.size() && !lead(s[i]))
    --i;
  return i;
}

std::string head(std::string_view s, size_t n) {
  const size_t e = fwd(s, 0, n);
  return std::string(s.substr(0, e)) + (e < s.size() ? "…" : "");
}

size_t width(std::string_view s) {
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

std::string_view trim(std::string_view s) {
  const size_t b = s.find_first_not_of(kSpace);
  return b == std::string_view::npos ? std::string_view() : s.substr(b, s.find_last_not_of(kSpace) - b + 1);
}

std::string flat(std::string_view s) {
  std::string o;
  for (const char ch : s) {
    const bool sp = kSpace.find(ch) != std::string_view::npos;
    if (sp && (o.empty() || o.back() == ' '))
      continue;
    o += sp ? ' ' : ch;
  }
  return o;
}

std::vector<std::string_view> split(std::string_view s, std::string_view sep) {
  std::vector<std::string_view> o;
  for (size_t i = 0;;) {
    const size_t j = s.find(sep, i);
    o.push_back(s.substr(i, j == std::string_view::npos ? std::string_view::npos : j - i));
    if (j == std::string_view::npos)
      return o;
    i = j + sep.size();
  }
}

std::string lower(std::string s) {
  for (char &ch : s)
    if (ch >= 'A' && ch <= 'Z')
      ch = static_cast<char>(ch - 'A' + 'a');
  return s;
}

} // namespace base::str
