#pragma once

#include "misc/date.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/beast/core/tcp_stream.hpp>

#include <cassert>
#include <cctype>
#include <chrono>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sina {

// 代码一律新浪形: A 股 "sh600000" / "sz000001" / "bj920000"; 外盘 "hf_GC" (外盘期货) / "nf_TL0" (国内期货主连) / "znb_KOSPI" (全球指数)
inline constexpr int kLevels = 5;     // 盘口档数
inline constexpr int kQuoteMax = 800; // 一次批量快照至多几只 (实测 1000 只 URL 超长回 431)

inline constexpr const char *kQuoteHost = "hq.sinajs.cn";               // 批量快照 /list= (A 股 / 外盘同一处)
inline constexpr const char *kBarHost = "quotes.sina.cn";               // A 股 1 分钟 K / 日 K getKLineData
inline constexpr const char *kGlobalHost = "gu.sina.cn";                // 外盘期货 1 / 5 / 15 / 30 / 60 分钟 K getMink
inline constexpr const char *kInnerHost = "stock2.finance.sina.com.cn"; // 国内期货 1 / 5 / 15 分钟 K getFewMinLine + 期货日 K (外盘 / 国内)
inline constexpr const char *kIndexHost = "gi.finance.sina.com.cn";     // 全球指数当日分时 /hq/min + 日 K /hq/daily
inline constexpr const char *kReferer = "https://finance.sina.com.cn";  // 明文 GET 须带 Referer
inline constexpr int kTimeoutSeconds = 5;                               // 单次连接 + 读写整体时长
inline constexpr int kDailyTimeoutSeconds = 60;                         // 日 K 全史的回包大 (数百 KB, 新浪吐得慢): 单独放宽

// 全局轴码 "600000.SH" → "sh600000"
inline std::string sym_of(std::string_view code) {
  const size_t dot = code.find('.');
  assert(dot != std::string_view::npos && "sina: 轴码缺后缀");
  std::string s(code.substr(dot + 1));
  s += code.substr(0, dot);
  for (char &c : s)
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return s;
}

// 一只的实时快照 (hq.sinajs.cn 一行; 名称 GBK 不取)
//   价 [元], 0 = 未开盘 / 停牌; 量 [股]、额 [元] 为当日累计; 盘口 0 = 空档
//   现价 price = micro price (卖一 / 买一按对手量加权); 任一侧空档 (涨跌停 / 未开盘 / 停牌) 取成交价
struct Quote {
  std::string sym;
  misc::Ymd date = 0;
  int sec = 0; // 行情时刻: 当日秒
  float open = 0, last_close = 0, price = 0, high = 0, low = 0;
  double volume = 0, amount = 0;
  float bid[kLevels] = {}, ask[kLevels] = {};
  double bid_vol[kLevels] = {}, ask_vol[kLevels] = {};
};

// 1 分钟 K 一根 (quotes.sina.cn getKLineData, scale=1): 标号 = bar 结束分钟 (09:31 … 11:30, 13:01 … 15:00),
// 首根含开盘集合竞价, 无成交的分钟没有这根
struct Bar {
  misc::Ymd date = 0;
  int minute = 0; // 标号: hh · 60 + mm
  float open = 0, high = 0, low = 0, close = 0;
  double volume = 0, amount = 0; // [股] [元]
};

// 外盘一只的快照 (hq.sinajs.cn 一行; 三形 hf_ / nf_ / znb_ 各取所需, 名称 GBK 不取): 时刻 = 北京时间; 价 0 = 无
struct Tick {
  std::string sym; // 带前缀的新浪码
  misc::Ymd date = 0;
  int sec = 0; // 当日秒
  float price = 0, open = 0, high = 0, low = 0, last_close = 0;
  double volume = 0, hold = 0; // 当日累计量 / 持仓 (指数 = 0; 新浪的 CME 系量恒 0)
};

// 外盘一根 1 分钟 K / 日 K (分钟标号 = bar 结束时刻, 北京时间; 跨午夜的 bar 标号 00:00 记在次日); 量 / 持仓同 Tick
struct FutBar {
  misc::Ymd date = 0;
  int minute = 0; // 标号: hh · 60 + mm
  float open = 0, high = 0, low = 0, close = 0;
  double volume = 0, hold = 0;
};

// 新浪行情 HTTP 客户端 — 与 bigquant / tushare::Client 对仗: 纯传输, 不知资产轴与缓存.
//   一个对象 = 一条 keep-alive 连接 (单线程用; 并发 = 每线程一个对象). 闲置超 kIdle 先重建 (对端会关闲连接),
//   要 gzip (批量快照 99K→29K、240 根分钟线 30K→5K).
//   一次调用 = 一试 (≤ kTimeoutSeconds; 复用的连接被对端关了即换新连接重发, 不算失败): 网络错 / 非 200 / 回包不认识 → 空
//   (诊断见 netlog: 一次失败一行),
//   不重试、不等; 再来与否、何时再来归调用方 (行情各路按节拍再来, 缺的由其补齐机制补回). 回包认得但字段不符 → assert.
class Client {
public:
  explicit Client(std::string host); // kQuoteHost / kBarHost / kGlobalHost / kInnerHost / kIndexHost

  // 批量快照 (≤ kQuoteMax 只); 回包里查无此码 (空串) 的不出现, 顺序同回包
  std::optional<std::vector<Quote>> quotes(const std::vector<std::string> &syms);
  // 外盘批量快照 (三形可混; 同上)
  std::optional<std::vector<Tick>> ticks(const std::vector<std::string> &syms);
  // sym 最近 n 根 1 分钟 K, 旧在前 (可跨日)
  std::optional<std::vector<Bar>> kline(std::string_view sym, int n);
  // 外盘期货 code (不带 hf_) 最近约 1023 根 type (1 / 5 / 15 / 30 / 60) 分钟 K, 旧在前 (kGlobalHost)
  std::optional<std::vector<FutBar>> global_bars(std::string_view code, int type);
  // 国内期货 code (不带 nf_) 最近约 1023 根 type (1 / 5 / 15) 分钟 K, 旧在前 (kInnerHost)
  std::optional<std::vector<FutBar>> inner_bars(std::string_view code, int type);
  // 全球指数 code (不带 znb_) 最近一个交易日的分时 (一分钟一点: 开高低收 = 该点价, 量 0), 旧在前 (kIndexHost)
  std::optional<std::vector<FutBar>> index_bars(std::string_view code);
  // 日 K 全史 (旧在前; minute = 0, 量 / 持仓 0): 外盘期货 (kInnerHost) / 国内期货 (kInnerHost) / 全球指数 (kIndexHost, 自 2022-11 起); 三形同一出
  std::optional<std::vector<FutBar>> global_daily(std::string_view code);
  std::optional<std::vector<FutBar>> inner_daily(std::string_view code);
  std::optional<std::vector<FutBar>> index_daily(std::string_view code);

private:
  // 日 K 回包 body 里 [a, b) 的 JSON 列表 (或其 key 路径下的列表): 各项按 date / open / high / low / close 的键名读
  std::optional<std::vector<FutBar>> day_bars(std::string_view json, const char *date, const char *open, const char *high, const char *low, const char *close,
                                              bool wrapped);
  std::optional<std::string> fetch(const std::string &target, int timeout = kTimeoutSeconds); // timeout [秒]: 连接 + 读写整体
  std::nullopt_t fail(const std::string &why);                                                // 记一行 → 空
  static std::string list_target(const std::vector<std::string> &syms);
  static std::optional<std::vector<Quote>> parse_quotes(std::string_view body, size_t n);
  static std::optional<std::vector<Tick>> parse_ticks(std::string_view body, size_t n);
  std::optional<std::vector<FutBar>> fut_bars(const std::string &target); // JSONP 包着的 [{d, o, h, l, c, v, p}]

  std::string host_;
  boost::asio::io_context ioc_;
  std::optional<boost::beast::tcp_stream> stream_;
  std::chrono::steady_clock::time_point used_{};
};

} // namespace sina
