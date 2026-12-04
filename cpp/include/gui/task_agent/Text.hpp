#pragma once

// =============================================================================
// Text — agent 成文的公共件: 字 (UTF-8 码点) / 串 / 检索词 / Markdown 表 / 占位 {{键}} / 时刻 / 文件 / 数 / 列表 (命中 · 没列完) / 火花线 / 价格图 / 正负柱
// =============================================================================
//   字数一律按码点算 (结果上限 kOutChars / 标题截断 / 研报片段都是字, 不是字节); 截断只落在码点边界
//   检索 (find.* / doc.reports / doc.factors) 同一套: 词空白隔开、ASCII 小写, 按子串命中 (至多 kShortWord 个字母数字的短词只认整词),
//   词全中才命中; 全中的没有且词 ≥ 2 个时放宽为含任一词, 仍零命中报各词单独的命中数 (Match); 没列完给接着看的 skip (tail)
// =============================================================================

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace GUI::Agent::text {

// ---- 字与串 ----
inline bool lead(char ch) { return (static_cast<unsigned char>(ch) & 0xC0) != 0x80; } // 码点首字节
inline size_t chars(std::string_view s) { return static_cast<size_t>(std::count_if(s.begin(), s.end(), lead)); }

// 字节位 i 起前进 n 字 (到头为止)
inline size_t fwd(std::string_view s, size_t i, size_t n) {
  for (; i < s.size() && n > 0; --n)
    for (++i; i < s.size() && !lead(s[i]);)
      ++i;
  return i;
}
// 前 n 字, 截了补 …
inline std::string head(std::string_view s, size_t n) {
  const size_t e = fwd(s, 0, n);
  return std::string(s.substr(0, e)) + (e < s.size() ? "…" : "");
}

inline std::string_view trim(std::string_view s) {
  const size_t b = s.find_first_not_of(" \t\r\n");
  return b == std::string_view::npos ? std::string_view() : s.substr(b, s.find_last_not_of(" \t\r\n") - b + 1);
}
inline std::string_view first_line(std::string_view s) { return trim(s.substr(0, s.find('\n'))); }
// 按 \n 切成行 (不含换行; 末尾的 \n 之后另有一个空行, 空串 = 一个空行)
inline std::vector<std::string_view> lines(std::string_view s) {
  std::vector<std::string_view> o;
  for (size_t i = 0; i <= s.size();) {
    const size_t e = std::min(s.find('\n', i), s.size());
    o.push_back(s.substr(i, e - i));
    i = e + 1;
  }
  return o;
}
// 一句原因: 首行的前 kWhyChars 字 (没做成的一行结论 / 折叠后的重交原因)
inline constexpr size_t kWhyChars = 40;
inline std::string why(std::string_view s) { return head(first_line(s), kWhyChars); }
// 空白压成单个空格
inline std::string flat(std::string_view s) {
  std::string o;
  for (const char ch : s) {
    const bool sp = ch == ' ' || ch == '\n' || ch == '\r' || ch == '\t';
    if (sp && (o.empty() || o.back() == ' '))
      continue;
    o += sp ? ' ' : ch;
  }
  return o;
}
// 一列逐项 (经投影 p 取串) 以 sep 连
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
// 去掉反引号 (界面展示 / 折叠后的一句里的名字与式子)
inline std::string plain(std::string s) {
  std::erase(s, '`');
  return s;
}
// 表格单元: 竖线转义, 换行压成空格
inline std::string cell(std::string_view s) {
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

// ---- Markdown 表: str 紧凑 (系统提示里的大表) / pretty 按显示宽对齐 (结果与样例) ----
struct Table {
  std::vector<std::string> head;
  std::vector<std::vector<std::string>> rows;

  explicit Table(std::span<const std::string> hs) : head(hs.begin(), hs.end()) { assert(!head.empty()); }
  explicit Table(std::initializer_list<std::string> hs) : Table(std::span<const std::string>(hs.begin(), hs.size())) {}

  void add(std::span<const std::string> row) {
    assert(row.size() == head.size() && "表格行列数须一致");
    std::vector<std::string> r;
    for (const std::string &v : row)
      r.push_back(cell(v));
    rows.push_back(std::move(r));
  }
  void add(std::initializer_list<std::string> row) { add(std::span<const std::string>(row.begin(), row.size())); }
  std::string str() const {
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
  std::string pretty() const {
    std::vector<size_t> w(head.size(), 3);
    for (size_t i = 0; i < head.size(); ++i)
      w[i] = std::max(w[i], width(cell(head[i])));
    for (const std::vector<std::string> &r : rows)
      for (size_t i = 0; i < r.size(); ++i)
        w[i] = std::max(w[i], width(r[i]));
    const auto line = [&](const std::vector<std::string> &r) {
      std::string o = "|";
      for (size_t i = 0; i < r.size(); ++i)
        o += " " + r[i] + std::string(w[i] - width(r[i]), ' ') + " |";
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
};

// ---- 检索 ----
inline std::string lower(std::string s) { // 只动 ASCII, 字节长不变
  for (char &ch : s)
    if (ch >= 'A' && ch <= 'Z')
      ch = static_cast<char>(ch - 'A' + 'a');
  return s;
}
// 检索词: 空白隔开, 小写
inline std::vector<std::string> words(std::string_view q) {
  std::vector<std::string> ws;
  for (size_t a = q.find_first_not_of(" \t\r\n"); a != std::string_view::npos;) {
    const size_t b = std::min(q.find_first_of(" \t\r\n", a), q.size());
    ws.push_back(lower(std::string(q.substr(a, b - a))));
    a = q.find_first_not_of(" \t\r\n", b);
  }
  return ws;
}
// hay 含词 w: 至多 kShortWord 个 ASCII 字母数字的短词只认整词 (两侧不接同类字符: 字母不接字母、数字不接数字; ep 不中 repay, 30 中 lag30), 其余按子串
inline constexpr size_t kShortWord = 3;
inline bool has_word(std::string_view hay, std::string_view w) {
  const auto cls = [](char ch) { return ch >= 'a' && ch <= 'z' ? 1 : ch >= '0' && ch <= '9' ? 2
                                                                                            : 0; };
  const bool whole = w.size() <= kShortWord && std::none_of(w.begin(), w.end(), [&](char ch) { return cls(ch) == 0; });
  for (size_t p = hay.find(w); p != std::string_view::npos; p = hay.find(w, p + 1))
    if (!whole || ((p == 0 || cls(hay[p - 1]) != cls(w.front())) && (p + w.size() == hay.size() || cls(hay[p + w.size()]) != cls(w.back()))))
      return true;
  return false;
}

// ---- 占位 ----
template <class Val>
std::string fill(std::string_view t, Val &&val) {
  std::string out;
  for (size_t i = 0;;) {
    const size_t a = t.find("{{", i);
    if (a == std::string_view::npos) {
      out.append(t.substr(i));
      return out;
    }
    const size_t b = t.find("}}", a);
    assert(b != std::string_view::npos && "占位 {{ 未闭合");
    out.append(t.substr(i, a - i));
    out += val(t.substr(a + 2, b - a - 2));
    i = b + 2;
  }
}

// ---- 时刻 ----
inline std::string local(const char *f, bool ms = false) {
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

// ---- 文件 (不在 disk:: 节点里的: 源码树的原文 / 研报库 / 输出样例 / 子进程配置): 读 ⇄ 写 (父目录按需建) ----
inline std::string read_file(const std::filesystem::path &p) {
  std::ifstream f(p, std::ios::binary);
  assert(f && "文件读不开");
  return {std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>()};
}
inline void write_file(const std::filesystem::path &p, std::string_view s) {
  std::filesystem::create_directories(p.parent_path());
  std::ofstream f(p, std::ios::binary | std::ios::trunc);
  assert(f && "文件写不开");
  f << s;
  assert(f.good() && "文件写入失败");
}

// ---- 数 ----
inline std::string fmt(const char *f, double v) {
  char b[64];
  std::snprintf(b, sizeof(b), f, v);
  return b;
}
// 有限值乘 k 后按 f 写, 非有限值 — (下列各写法的唯一底座)
inline std::string fin(const char *f, double x, double k = 1.0) { return std::isfinite(x) ? fmt(f, x * k) : "—"; }
inline std::string num(double x) { return fin("%.4g", x); } // 统计量 / 门槛 / 表格数
inline std::string r3(double x) { return fin("%.3f", x); }
inline std::string r4(double x) { return fin("%.4f", x); }
inline std::string f1(double x) { return fin("%.1f", x); }
inline std::string f2(double x) { return fin("%.2f", x); }
inline std::string pct(double x) { return fin("%.0f%%", x, 100.0); }
inline std::string pct1(double x) { return fin("%.1f%%", x, 100.0); }
inline std::string chg(double x) { return fin("%+.2f%%", x, 100.0); }
inline std::string chg1(double x) { return fin("%+.1f%%", x, 100.0); }
inline std::string bp(double r) { return fin("%+.1f", r, 1e4); }  // 收益 → bp (带号)
inline std::string bp2(double r) { return fin("%+.2f", r, 1e4); } // 收益 → bp 两位 (带号)
inline std::string ubp2(double r) { return fin("%.2f", r, 1e4); } // 成本 → bp 两位 (不带号)
// 有限值的 [最低, 最高] (没有有限值: lo > hi)
inline std::pair<double, double> range(std::span<const double> v) {
  double lo = INFINITY, hi = -INFINITY;
  for (const double x : v)
    if (std::isfinite(x))
      lo = std::min(lo, x), hi = std::max(hi, x);
  return {lo, hi};
}
// 千位分隔的整数 (3,512)
inline std::string thou(double v) {
  if (!std::isfinite(v))
    return "—";
  const long long n = std::llround(v);
  std::string d = std::to_string(n < 0 ? -n : n), o;
  for (size_t i = 0; i < d.size(); ++i) {
    if (i > 0 && (d.size() - i) % 3 == 0)
      o += ',';
    o += d[i];
  }
  return (n < 0 ? "-" : "") + o;
}
// 大数缩写 (21.8M / 3.4K)
inline std::string big(double v) {
  return v >= 1e9 ? fmt("%.1fB", v / 1e9) : v >= 1e6 ? fmt("%.1fM", v / 1e6)
                                        : v >= 1e4   ? fmt("%.1fK", v / 1e3)
                                                     : thou(v);
}

// ---- 列表 (find.* / doc.reports / doc.factors 同一写法): query 的命中 ⇄ 没列完的接着看 ----
//   可列的项一律自带检索面 hay (小写); 一趟逐项逐词判一次: 全中 = 命中, 没有且词 ≥ 2 个时放宽为含任一词, 各词单独命中数随之出
template <class T>
const std::string &hay_of(const T &x) { return x.hay; }
template <class T>
const std::string &hay_of(const T *x) { return x->hay; }
struct Match {
  std::vector<size_t> hits; // 命中项的下标 (原序)
  bool loose = false;       // 放宽了
  std::string alone;        // 各词单独命中数
  std::string loose_note() const { return loose ? "没有同时含全部词的, 放宽为含任一词 (各词单独命中: " + alone + "); " : std::string(); }
  std::string none_line(const std::string &more = {}) const { return "各词单独命中: " + alone + "; 去掉命中 0 的词或换个写法再查" + more; }
};
template <class V>
Match match(const std::string &query, const V &items) {
  const std::vector<std::string> ws = words(query);
  std::vector<size_t> all, any, k(ws.size(), 0);
  for (size_t i = 0; i < std::size(items); ++i) {
    size_t c = 0;
    for (size_t j = 0; j < ws.size(); ++j)
      if (has_word(hay_of(items[i]), ws[j]))
        ++k[j], ++c;
    if (c == ws.size())
      all.push_back(i);
    else if (c > 0)
      any.push_back(i);
  }
  Match m;
  m.loose = all.empty() && ws.size() >= 2 && !any.empty();
  m.hits = m.loose ? std::move(any) : std::move(all);
  for (size_t j = 0; j < ws.size(); ++j)
    m.alone += (j ? " · " : "") + ws[j] + " " + std::to_string(k[j]);
  return m;
}
// 没列完: "没列完: 共 N <unit>, 接着看 skip=K" (列完 = 空)
inline std::string tail(const char *unit, int all, int skip, int n) {
  if (skip + n >= all)
    return {};
  return "没列完: 共 " + thou(all) + " " + unit + ", 接着看 skip=" + std::to_string(skip + n);
}

// ---- 柱字 (火花线 / 正负柱 / 分布条同一套 8 档) ----
inline constexpr const char *kBar[8] = {"▁", "▂", "▃", "▄", "▅", "▆", "▇", "█"};

// ---- 火花线 ----
inline constexpr size_t kSparkChars = 60; // 一条至多几字 (长序列等宽分箱取均值)
inline size_t spark_bin(size_t n, size_t cap = kSparkChars) { return (n + cap - 1) / cap; }
inline std::string bars(const std::vector<double> &v, size_t cap = kSparkChars) {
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

// 定刻度的细线: 一值一字, [lo, hi] 均分 8 档 (出界夹住), 非有限值 ·
inline std::string bars_in(const std::vector<double> &v, double lo, double hi) {
  std::string s;
  for (const double x : v)
    s += !std::isfinite(x) ? "·" : kBar[hi > lo ? std::clamp(static_cast<int>((x - lo) / (hi - lo) * 8.0), 0, 7) : 3];
  return s;
}

// ---- 价格图 (rows 行, 返回自上而下; 一值一列, 每格上 / 下两档: ▀ 上半 / ▄ 下半 / █ 上下都占) ----
//   值按秩 (并列取均秩) 映射到 2 · rows 档: 高度压到几行, 方向与拐点不变, 幅度另写; 每列从上一列的下一档连到本列, 线不断; 非有限值的列空
inline std::vector<std::string> kline(const std::vector<double> &v, int rows) {
  assert(rows >= 1);
  const int L = 2 * rows;
  std::vector<size_t> ix;
  for (size_t i = 0; i < v.size(); ++i)
    if (std::isfinite(v[i]))
      ix.push_back(i);
  std::sort(ix.begin(), ix.end(), [&](size_t a, size_t b) { return v[a] < v[b]; });
  std::vector<int> lv(v.size(), -1);
  for (size_t i = 0; i < ix.size();) {
    size_t j = i;
    while (j + 1 < ix.size() && v[ix[j + 1]] == v[ix[i]])
      ++j;
    const double q = ix.size() > 1 ? 0.5 * static_cast<double>(i + j) / static_cast<double>(ix.size() - 1) : 0.5;
    for (size_t k = i; k <= j; ++k)
      lv[ix[k]] = static_cast<int>(std::lround(q * (L - 1)));
    i = j + 1;
  }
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

// ---- 正负柱 (一个值一列一字, 共两行: 上行 |值| 的柱 (8 档, 非零至少 1 档, 满格 = 绝对值最大者), 下行对齐写号 + / -; 零写空, 非有限值上行写 ·) ----
inline std::vector<std::string> vbars(const std::vector<double> &v) {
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

} // namespace GUI::Agent::text
