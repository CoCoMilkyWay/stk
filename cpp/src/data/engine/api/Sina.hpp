#pragma once

#include "data/engine/api/SinaFut.hpp"
#include "lib/base/net/Http.hpp"
#include "lib/base/time/Date.hpp"

#include <cassert>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace data::api::sina {

// 代码一律新浪形: A 股 "sh600000" / "sz000001" / "bj920000" (lib/rule/Sec.hpp sina_sym); 外盘 = 接口族前缀 + 码 (fut.hpp kFuts: "hf_GC" / "nf_TL0" / "znb_KOSPI")
inline constexpr int kLevels = 5;     // 盘口档数
inline constexpr int kQuoteMax = 800; // 一次批量快照至多几只 (实测 1000 只 URL 超长回 431)
inline constexpr int kFutBars = 1440; // 外盘分钟 K 按条数取的族 (外汇 / 美元 / 数字币) 一次至多几根

inline constexpr const char *kQuoteHost = "hq.sinajs.cn";              // 批量快照 /list= (A 股 / 外盘同一处)
inline constexpr const char *kBarHost = "quotes.sina.cn";              // A 股 1 分钟 K / 日 K getKLineData
inline constexpr const char *kReferer = "https://finance.sina.com.cn"; // 明文 GET 须带 Referer
inline constexpr int kTimeoutSecs = 5;                                 // 一次请求的限时 (lib/base/net/Http)
inline constexpr int kDailyTimeoutSecs = 60;                           // 日 K 全史的回包大 (数百 KB, 新浪吐得慢): 单独放宽

// 一只的实时快照 (hq.sinajs.cn 一行; 名称 GBK 不取)
//   价 [元], 0 = 未开盘 / 停牌; 量 [股]、额 [元] 为当日累计; 盘口 0 = 空档
//   现价 price = micro price (卖一 / 买一按对手量加权); 任一侧空档 (涨跌停 / 未开盘 / 停牌) 取成交价
struct Quote {
  std::string sym;
  base::Ymd date = 0;
  int sec = 0; // 行情时刻: 当日秒
  float open = 0, last_close = 0, price = 0, high = 0, low = 0;
  double volume = 0, amount = 0;
  float bid[kLevels] = {}, ask[kLevels] = {};
  double bid_volume[kLevels] = {}, ask_volume[kLevels] = {};
};

// 1 分钟 K 一根 (quotes.sina.cn getKLineData, scale=1): 标号 = bar 结束分钟 (09:31 … 11:30, 13:01 … 15:00),
// 首根含开盘集合竞价, 无成交的分钟没有这根
struct Bar {
  base::Ymd date = 0;
  int minute = 0; // 标号: hh · 60 + mm
  float open = 0, high = 0, low = 0, close = 0;
  double volume = 0, amount = 0; // [股] [元]
};

// 外盘一只的快照 (hq.sinajs.cn 一行; 各族按 kFuts 的字段位取, 名称 GBK 不取): 时刻 = 北京时间; 价 0 = 无
struct Tick {
  std::string sym; // 带前缀的新浪码
  base::Ymd date = 0;
  int sec = 0; // 当日秒
  float price = 0, open = 0, high = 0, low = 0, last_close = 0;
  double volume = 0, hold = 0; // 当日累计量 / 持仓 (指数 = 0; 新浪的 CME 系量恒 0)
};

// 外盘一根 1 分钟 K / 日 K (分钟标号 = bar 结束时刻, 北京时间; 跨午夜的 bar 标号 00:00 记在次日); 量 / 持仓同 Tick
struct FutBar {
  base::Ymd date = 0;
  int minute = 0; // 标号: hh · 60 + mm
  float open = 0, high = 0, low = 0, close = 0;
  double volume = 0, hold = 0;
};

// 出口: HTTP 正向代理 (空 = 直连); id = 出口序号 (换了出口即变)
struct Hop {
  std::optional<base::http::Proxy> via;
  uint64_t id = 0;
};
// 经 Relay 的一次请求的结局 (报给它判出口好坏)
enum class Via : uint8_t { Ok,    // 200 且回包认得
                           Flaky, // 网络错 / 代理转发失败 (515–517) / 新浪其它非 200 / 200 而回包认不得: 连败一段才算坏
                           Dead,  // 新浪 403 (封了此 IP / 本机) / 代理不认此 IP (454 / 460): 立即换
                           Busy   // 代理限流 (440 / 441 / 467): 不怪出口
};
// 代理池 (任意线程): 请求方 (一条连接) 构造即登记; 每次请求先取出口, 回包后报结局
class Relay {
public:
  virtual uint64_t join() = 0;                               // 登记一个请求方, 返回其标识
  virtual void leave(uint64_t who) = 0;                      // 撤登记
  virtual std::optional<Hop> hop() = 0;                      // 此刻的出口 (没有可用的即当场提一个, 阻塞到提完); 空 = 暂无出口 (这一拍取不到)
  virtual void report(uint64_t who, uint64_t id, Via v) = 0; // 请求方 who 在出口 id 上一次请求的结局

protected:
  ~Relay() = default;
};

// 新浪行情 HTTP 客户端 — 与 bigquant / tushare::Client 对仗: 纯传输, 不知资产轴与缓存.
//   一个对象 = 一条 base::http::Conn (单线程用; 并发 = 每线程一个对象), 要 gzip (批量快照 99K→29K、240 根分钟线 30K→5K).
//   给了 Relay (只批量快照 quotes / ticks) = 构造即登记为一个请求方, 每次请求先向它取出口 (代理 / 直连), 结局报给它 (200 待回包解析: 认得才报 Ok); 否则一律直连.
//   一次调用 = 一试 (≤ kTimeoutSecs): 无出口 / 网络错 / 非 200 / 回包不认识 → 空 (不打印: 失败一律由调用方进状态表),
//   不重试、不等; 再来与否、何时再来归调用方 (行情各路按节拍再来, 缺的由其补齐机制补回). 回包认得但字段不符 / 代理 407 (代理密码不对) → assert.
class Client {
public:
  explicit Client(std::string host, Relay *relay = nullptr); // kQuoteHost / kBarHost / 外盘各族的 host (FutDef::bars / daily); relay 须比本对象活得久 (给了须是 kQuoteHost)
  ~Client();

  // 批量快照 (≤ kQuoteMax 只); 回包里查无此码 (空串) 的不出现, 顺序同回包
  std::optional<std::vector<Quote>> quotes(const std::vector<std::string> &syms);
  // 外盘批量快照 (各族可混; 同上)
  std::optional<std::vector<Tick>> ticks(const std::vector<std::string> &syms);
  // sym 最近 n 根 1 分钟 K, 旧在前 (可跨日)
  std::optional<std::vector<Bar>> kline(std::string_view sym, int n);
  // 外盘 f 族 code (不带前缀) 最近一段 minutes 分钟 K (f 族须有该级; 外汇 / 美元 / 数字币 = 最近 n 根 (≤ kFutBars), 余族接口无条数: 期货约 1023 根,
  //   指数 = 最近一个交易日的分时 / 港股与美指数 = 近 5 日分时: 开高低收 = 该点价, 量 0), 旧在前; 标号的钟与端照 FutDef::ny / start (本连接须是 FutDef::bars)
  std::optional<std::vector<FutBar>> fut_bars(Fut f, std::string_view code, int minutes, int n);
  // 外盘 f 族 code 的日 K 全史 (旧在前; minute = 0, 量 / 持仓 0; 指数自 2022-11 起; 各族同一出) (本连接须是 FutDef::daily)
  std::optional<std::vector<FutBar>> fut_daily(Fut f, std::string_view code);

private:
  std::optional<std::string> fetch(const std::string &target, int timeout = kTimeoutSecs); // timeout [秒] 见 lib/base/net/Http
  template <class T>
  std::optional<T> judge(std::optional<T> r); // 回包解析的结局 r 报给 Relay (待判的 200: 认得 = Ok / 认不得 = Flaky), 原样返回
  static std::string list_target(const std::vector<std::string> &syms);
  static std::optional<std::vector<Quote>> parse_quotes(std::string_view body, size_t n);
  static std::optional<std::vector<Tick>> parse_ticks(std::string_view body, size_t n);
  // 以下 wrapped = 在 openapi 的 result.data 下, 否则 JSONP 包着
  std::optional<std::vector<FutBar>> json_bars(const std::string &target, bool wrapped); // [{d, o, h, l, c (, v, p)}]
  std::optional<std::vector<FutBar>> day_bars(const std::string &target, bool wrapped, const char *date, const char *open, const char *high, const char *low,
                                              const char *close);                           // 日 K 列表: 各项按 date / open / high / low / close 的键名读
  std::optional<std::vector<FutBar>> csv_daily(const std::string &target, bool wrapped);    // 日 K 串 "日,开,低,高,收,…|…"
  std::optional<std::vector<FutBar>> index_min(const std::string &target, size_t lead = 1); // 指数分时 JSON
  std::optional<std::vector<FutBar>> hk_min(const std::string &target);                     // 港股指数 5 日分时 JSON
  std::optional<std::vector<FutBar>> us_min(const std::string &target);                     // 美指数 5 日分时串 (JSONP)
  std::optional<std::vector<FutBar>> klc_daily(const std::string &target);                  // 港股日 K 编码串 (klc_kl.js)

  std::string host_;
  Relay *const relay_;
  const uint64_t who_; // 在 relay_ 登记的请求方 (无 Relay = 0)
  uint64_t pend_ = 0;  // 回了 200、待回包解析判结局的出口 (Hop::id; 0 = 无)
  base::http::Conn conn_;
};

} // namespace data::api::sina
