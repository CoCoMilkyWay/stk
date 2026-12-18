// 证券代码口径 (全仓唯一一份): 代码 → 交易所 / 板块
//   两表对仗, 一行一类, 各带代码前缀 (空格分隔); 判定 = 最长前缀命中, 空前缀兜底: exch_of ⇄ board_of
//     交易所表盖住全部 6 位码 (ETF / 债券也要知交易所: 实盘下单 / 新浪码); 板块表只认 A 股, 其余记未知
//     板块下标 = 落盘列 board 的取值 (features/Node/Common/Fund/Fund.hpp), 次序不可动
//   轴码 = 代码 + "." + 交易所名 ("600000.SH", code_ex); 新浪码 = 新浪前缀 + 代码 ("sh600000", sina_sym)
#pragma once

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace rule {

enum Exch : std::uint8_t { kExchSz,
                           kExchSh,
                           kExchBj,
                           kExchCount };
struct ExchDef {
  const char *name; // 轴码后缀 (去点) / 显示 / 两融缓存的市场列
  const char *sina; // 新浪码前缀
  const char *pre;  // 代码前缀
};
inline constexpr ExchDef kExchDefs[kExchCount] = {
    {"SZ", "sz", ""},
    {"SH", "sh", "5 6 9"},
    {"BJ", "bj", "4 8 92"},
};

enum Board : std::uint8_t { kBoardNone,
                            kBoardShMain,
                            kBoardSzMain,
                            kBoardStar,
                            kBoardChiNext,
                            kBoardBj,
                            kBoardCount };
struct Lot {
  std::int64_t first, step; // 起买股数 / 递增步长
};
struct BoardDef {
  const char *code; // 池名段 (features/panel/PoolSpec.hpp 板块维)
  const char *name; // 中文名
  const char *abbr; // 交易所名.板块字
  Lot lot;
  const char *pre; // 代码前缀
};
inline constexpr BoardDef kBoardDefs[kBoardCount] = {
    {"", "未知", "-", {100, 100}, ""},
    {"sh_main", "沪主板", "SH.主", {100, 100}, "600 601 603 605"},
    {"sz_main", "深主板", "SZ.主", {100, 100}, "000 001 002 003 004"},
    {"star", "科创板", "SH.科", {200, 1}, "688 689"},
    {"chinext", "创业板", "SZ.创", {100, 100}, "300 301 302 309"},
    {"bj", "北交所", "BJ.北", {100, 1}, "4 8 92"},
};

} // namespace rule

namespace rule::sec_detail {
template <class F>
constexpr void each_pre(std::string_view pre, F &&f) {
  for (std::size_t i = 0; i < pre.size();) {
    const std::size_t j = pre.find(' ', i), e = j == std::string_view::npos ? pre.size() : j;
    f(pre.substr(i, e - i));
    i = e + 1;
  }
}
// 表里 code 命中最长前缀的那行
template <class Def, std::size_t N>
constexpr std::size_t match(const Def (&defs)[N], std::string_view code) {
  std::size_t at = N;
  int best = -1;
  for (std::size_t k = 0; k < N; ++k) {
    int h = *defs[k].pre ? -1 : 0;
    each_pre(defs[k].pre, [&](std::string_view p) {
      if (code.starts_with(p) && static_cast<int>(p.size()) > h)
        h = static_cast<int>(p.size());
    });
    if (h > best)
      best = h, at = k;
  }
  assert(at < N);
  return at;
}
// 6 位码 / 轴码 → 6 位码
constexpr std::string_view digits(std::string_view code) {
  assert((code.size() == 6 || (code.size() == 9 && code[6] == '.')) && "证券代码: 6 位码或轴码");
  return code.substr(0, 6);
}
} // namespace rule::sec_detail
namespace rule {

// namespace rule::sec_detail

static_assert([] {
  bool ok = true;
  for (int b = kBoardNone + 1; b < kBoardCount; ++b)
    sec_detail::each_pre(kBoardDefs[b].pre, [&](std::string_view p) {
      ok = ok && std::string_view(kBoardDefs[b].abbr).starts_with(kExchDefs[sec_detail::match(kExchDefs, p)].name);
    });
  return ok;
}(),
              "板块的各前缀须落在 abbr 头的交易所里");

// code = 6 位码 / 轴码 (轴码的后缀须与前缀所定相符)
constexpr Exch exch_of(std::string_view code) {
  const Exch e = static_cast<Exch>(sec_detail::match(kExchDefs, sec_detail::digits(code)));
  assert((code.size() == 6 || code.substr(7) == kExchDefs[e].name) && "轴码后缀与代码前缀不符");
  return e;
}
constexpr Board board_of(std::string_view code) { return static_cast<Board>(sec_detail::match(kBoardDefs, sec_detail::digits(code))); }

// 交易所名 (不分大小写: 逐笔 CSV 的代码列) → 交易所; 不认识 = kExchCount
constexpr Exch exch_named(std::string_view s) {
  for (int e = 0; e < kExchCount; ++e) {
    const std::string_view n = kExchDefs[e].name;
    bool eq = s.size() == n.size();
    for (std::size_t i = 0; eq && i < n.size(); ++i)
      eq = (s[i] & ~0x20) == n[i];
    if (eq)
      return static_cast<Exch>(e);
  }
  return kExchCount;
}

inline std::string code_ex(std::string_view code, Exch e) { return std::string(code) + '.' + kExchDefs[e].name; } // 6 位码 → 轴码
inline std::string sina_sym(std::string_view code, Exch e) { return kExchDefs[e].sina + std::string(code); }      // 6 位码 → 新浪码

} // namespace rule
