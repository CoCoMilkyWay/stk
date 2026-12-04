#include "api/sina/client.hpp"
#include "misc/netlog.hpp"
#include "yyjson/yyjson.h"

#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http.hpp>
#include <zlib.h>

#include <algorithm>
#include <cassert>
#include <charconv>
#include <chrono>
#include <string>
#include <tuple>
#include <utility>

namespace sina {

namespace beast = boost::beast;
namespace http = boost::beast::http;
using tcp = boost::asio::ip::tcp;

namespace {

constexpr auto kIdle = std::chrono::seconds(10);

// 解不开 (回包截断 / 坏) → 空
std::optional<std::string> gunzip(const std::string &in) {
  z_stream zs{};
  [[maybe_unused]] const int init = inflateInit2(&zs, 16 + MAX_WBITS);
  assert(init == Z_OK);
  zs.next_in = reinterpret_cast<Bytef *>(const_cast<char *>(in.data()));
  zs.avail_in = static_cast<uInt>(in.size());
  std::string out;
  int rc = Z_OK;
  while (rc != Z_STREAM_END) {
    const size_t at = out.size();
    out.resize(at + std::max<size_t>(in.size() * 4, 1 << 16));
    zs.next_out = reinterpret_cast<Bytef *>(out.data() + at);
    zs.avail_out = static_cast<uInt>(out.size() - at);
    rc = inflate(&zs, Z_NO_FLUSH);
    out.resize(out.size() - zs.avail_out);
    if (rc != Z_OK && rc != Z_STREAM_END) {
      inflateEnd(&zs);
      return std::nullopt;
    }
  }
  inflateEnd(&zs);
  return out;
}

// 不是数 → 空
std::optional<double> num_of(std::string_view s) {
  double v = 0;
  const auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
  if (ec != std::errc() || p != s.data() + s.size())
    return std::nullopt;
  return v;
}
double num(std::string_view s) {
  const std::optional<double> v = num_of(s);
  assert(v && "sina: 数值字段不符");
  return *v;
}

// "HH:MM:SS" → 当日秒; 不是这形 → 空
std::optional<int> clock_of(std::string_view s) {
  if (s.size() != 8 || s[2] != ':' || s[5] != ':')
    return std::nullopt;
  const std::optional<double> h = num_of(s.substr(0, 2)), m = num_of(s.substr(3, 2)), c = num_of(s.substr(6, 2));
  if (!h || !m || !c)
    return std::nullopt;
  return static_cast<int>(*h) * 3600 + static_cast<int>(*m) * 60 + static_cast<int>(*c);
}
int clock_sec(std::string_view s) {
  const std::optional<int> v = clock_of(s);
  assert(v && "sina: 时刻字段不是 HH:MM:SS");
  return *v;
}

std::string_view json_str(yyjson_val *o, const char *k) {
  yyjson_val *v = yyjson_obj_get(o, k);
  assert(v && yyjson_is_str(v) && "sina: K 线字段缺失");
  return {yyjson_get_str(v), yyjson_get_len(v)};
}
std::string_view json_str(yyjson_val *a, size_t i) {
  yyjson_val *v = yyjson_arr_get(a, i);
  assert(v && yyjson_is_str(v) && "sina: 分时字段缺失");
  return {yyjson_get_str(v), yyjson_get_len(v)};
}

// 快照回包逐行: var hq_str_<sym>="<逗号分隔>"; → f(sym, 各字段) (查无此码 = 空串, 跳过); 有一行不认识 (f 回 false) → false
template <class F>
bool each_hq(std::string_view body, F &&f) {
  std::vector<std::string_view> fs;
  for (std::string_view rest = body; !rest.empty();) {
    const size_t nl = rest.find('\n');
    const std::string_view line = rest.substr(0, nl);
    rest = nl == std::string_view::npos ? std::string_view{} : rest.substr(nl + 1);
    if (line.empty())
      continue;
    const size_t k = line.find("hq_str_"), eq = line.find("=\""), end = line.rfind('"');
    if (k == std::string_view::npos || eq == std::string_view::npos || end <= eq)
      return false;
    const std::string_view v = line.substr(eq + 2, end - eq - 2);
    if (v.empty())
      continue;
    fs.clear();
    for (size_t a = 0;;) {
      const size_t b = v.find(',', a);
      fs.push_back(v.substr(a, b - a));
      if (b == std::string_view::npos)
        break;
      a = b + 1;
    }
    if (!f(line.substr(k + 7, eq - k - 7), fs))
      return false;
  }
  return true;
}

// "YYYY-MM-DD HH:MM:SS" → (日, 标号分钟)
std::pair<misc::Ymd, int> stamp_of(std::string_view s) {
  assert(s.size() == 19u && "sina: 分钟 K 标号不是 YYYY-MM-DD HH:MM:SS");
  const misc::Ymd d = misc::parse_ymd(s.substr(0, 10));
  assert(d > 0);
  return {d, clock_sec(s.substr(11)) / 60};
}

} // namespace

Client::Client(std::string host) : host_(std::move(host)) {}

std::nullopt_t Client::fail(const std::string &why) {
  netlog::fail("sina", host_, why);
  return std::nullopt;
}

std::optional<std::string> Client::fetch(const std::string &target, int timeout) {
  while (true) {
    const bool reused = stream_ && std::chrono::steady_clock::now() - used_ <= kIdle;
    try {
      if (!reused) {
        stream_.emplace(ioc_);
        stream_->expires_after(std::chrono::seconds(timeout));
        stream_->connect(tcp::resolver(ioc_).resolve(host_, "80"));
      }
      http::request<http::empty_body> req{http::verb::get, target, 11};
      req.set(http::field::host, host_);
      req.set(http::field::referer, kReferer);
      req.set(http::field::user_agent, "Mozilla/5.0");
      req.set(http::field::accept_encoding, "gzip");
      req.keep_alive(true);
      stream_->expires_after(std::chrono::seconds(timeout));
      http::write(*stream_, req);
      beast::flat_buffer buf;
      http::response<http::string_body> res;
      http::read(*stream_, buf, res);
      used_ = std::chrono::steady_clock::now();
      if (!res.keep_alive())
        stream_.reset();
      if (res.result() != http::status::ok)
        return fail("HTTP " + std::to_string(res.result_int()) + " " + netlog::clip(target));
      const auto enc = res[http::field::content_encoding];
      if (enc.empty())
        return std::move(res.body());
      if (enc != "gzip")
        return fail("未知的 Content-Encoding " + std::string(enc.data(), enc.size()));
      std::optional<std::string> out = gunzip(res.body());
      if (!out)
        return fail("gzip 回包解不开 " + netlog::clip(target));
      return out;
    } catch (const boost::system::system_error &e) {
      stream_.reset();
      if (reused) // keep-alive 连接被对端关了: 立即换新连接重发
        continue;
      return fail(e.code().message());
    }
  }
}

// 一行: var hq_str_<sym>="名称,今开,昨收,现价,最高,最低,买一,卖一,量,额,买1量,买1价,…,买5价,卖1量,卖1价,…,卖5价,日期,时间,…";
// 回包 → 各只; 有一行不认识 → 空
std::optional<std::vector<Quote>> Client::parse_quotes(std::string_view body, size_t n) {
  std::vector<Quote> out;
  out.reserve(n);
  const bool read = each_hq(body, [&](std::string_view sym, const std::vector<std::string_view> &f) {
    if (f.size() < 32)
      return false;
    bool ok = true;
    const auto at = [&](size_t i) {
      const std::optional<double> x = num_of(f[i]);
      ok = ok && x.has_value();
      return x.value_or(0);
    };
    Quote q;
    q.sym = sym;
    q.open = static_cast<float>(at(1));
    q.last_close = static_cast<float>(at(2));
    q.price = static_cast<float>(at(3));
    q.high = static_cast<float>(at(4));
    q.low = static_cast<float>(at(5));
    q.volume = at(8);
    q.amount = at(9);
    for (int i = 0; i < kLevels; ++i) {
      q.bid_vol[i] = at(static_cast<size_t>(10 + 2 * i));
      q.bid[i] = static_cast<float>(at(static_cast<size_t>(11 + 2 * i)));
      q.ask_vol[i] = at(static_cast<size_t>(20 + 2 * i));
      q.ask[i] = static_cast<float>(at(static_cast<size_t>(21 + 2 * i)));
    }
    if (q.bid[0] > 0 && q.bid_vol[0] > 0 && q.ask[0] > 0 && q.ask_vol[0] > 0)
      q.price = static_cast<float>((q.ask[0] * q.bid_vol[0] + q.bid[0] * q.ask_vol[0]) / (q.ask_vol[0] + q.bid_vol[0]));
    q.date = misc::parse_ymd(f[30]);
    const std::optional<int> sec = clock_of(f[31]);
    if (!ok || q.date <= 0 || !sec)
      return false;
    q.sec = *sec;
    out.push_back(std::move(q));
    return true;
  });
  return read ? std::optional(std::move(out)) : std::nullopt;
}

// 三形 (字段位实测): hf_ 现价,?,买,卖,高,低,时刻,昨收,开,持仓,买量,卖量,日期,名称,量
//   nf_ 开,高,低,现价,量,额,持仓,…,[13] 昨收,…,[36] 日期,[37] 时刻 / znb_ 名称,现价,涨跌,涨跌幅,本地时刻,?,日期,时刻,开,昨收,高,低
std::optional<std::vector<Tick>> Client::parse_ticks(std::string_view body, size_t n) {
  std::vector<Tick> out;
  out.reserve(n);
  const bool read = each_hq(body, [&](std::string_view sym, const std::vector<std::string_view> &f) {
    bool ok = true;
    const auto at = [&](size_t i) {
      const std::optional<double> x = i < f.size() ? num_of(f[i]) : std::nullopt;
      ok = ok && x.has_value();
      return x.value_or(0);
    };
    const auto px = [&](size_t i) { return static_cast<float>(at(i)); };
    Tick t;
    t.sym = sym;
    size_t day = 0, clock = 0;
    if (sym.starts_with("hf_")) {
      t.price = px(0), t.high = px(4), t.low = px(5), t.last_close = px(7), t.open = px(8), t.hold = at(9), t.volume = at(14);
      day = 12, clock = 6;
    } else if (sym.starts_with("nf_")) {
      t.open = px(0), t.high = px(1), t.low = px(2), t.price = px(3), t.volume = at(4), t.hold = at(6), t.last_close = px(13);
      day = 36, clock = 37;
    } else if (sym.starts_with("znb_")) {
      t.price = px(1), t.open = px(8), t.last_close = px(9), t.high = px(10), t.low = px(11);
      day = 6, clock = 7;
    } else {
      return false;
    }
    if (!ok || clock >= f.size())
      return false;
    t.date = misc::parse_ymd(f[day]);
    const std::optional<int> sec = clock_of(f[clock]);
    if (t.date <= 0 || !sec)
      return false;
    t.sec = *sec;
    out.push_back(std::move(t));
    return true;
  });
  return read ? std::optional(std::move(out)) : std::nullopt;
}

std::string Client::list_target(const std::vector<std::string> &syms) {
  assert(!syms.empty() && syms.size() <= static_cast<size_t>(kQuoteMax));
  std::string target = "/list=";
  for (size_t i = 0; i < syms.size(); ++i)
    (target += i ? "," : "") += syms[i];
  return target;
}

std::optional<std::vector<Quote>> Client::quotes(const std::vector<std::string> &syms) {
  const std::optional<std::string> body = fetch(list_target(syms));
  if (!body)
    return std::nullopt;
  std::optional<std::vector<Quote>> out = parse_quotes(*body, syms.size());
  if (!out)
    return fail("快照回包不认识");
  return out;
}

std::optional<std::vector<Tick>> Client::ticks(const std::vector<std::string> &syms) {
  const std::optional<std::string> body = fetch(list_target(syms));
  if (!body)
    return std::nullopt;
  std::optional<std::vector<Tick>> out = parse_ticks(*body, syms.size());
  if (!out)
    return fail("外盘快照回包不认识");
  return out;
}

// 回包 = 一行注释 + var t=([...]); 查无 → (null)
std::optional<std::vector<FutBar>> Client::fut_bars(const std::string &target) {
  const std::optional<std::string> body = fetch(target);
  if (!body)
    return std::nullopt;
  const size_t a = body->find("=("), b = body->rfind(')');
  if (a == std::string::npos || b == std::string::npos || b < a + 2)
    return fail("外盘 K 线回包不是 JSONP: " + netlog::clip(*body));
  yyjson_doc *doc = yyjson_read(body->data() + a + 2, b - a - 2, 0);
  if (!doc)
    return fail("外盘 K 线回包不是 JSON: " + netlog::clip(*body));
  yyjson_val *root = yyjson_doc_get_root(doc);
  std::vector<FutBar> out;
  if (yyjson_is_arr(root)) {
    out.reserve(yyjson_arr_size(root));
    size_t i, m;
    yyjson_val *o;
    yyjson_arr_foreach(root, i, m, o) {
      FutBar x;
      std::tie(x.date, x.minute) = stamp_of(json_str(o, "d"));
      x.open = static_cast<float>(num(json_str(o, "o")));
      x.high = static_cast<float>(num(json_str(o, "h")));
      x.low = static_cast<float>(num(json_str(o, "l")));
      x.close = static_cast<float>(num(json_str(o, "c")));
      x.volume = num(json_str(o, "v"));
      x.hold = num(json_str(o, "p"));
      out.push_back(x);
    }
  } else {
    assert(yyjson_is_null(root) && "sina: 外盘 K 线回包既非列表也非 null");
  }
  yyjson_doc_free(doc);
  return out;
}

std::optional<std::vector<FutBar>> Client::global_bars(std::string_view code, int type) {
  assert(type == 1 || type == 5 || type == 15 || type == 30 || type == 60);
  return fut_bars("/ft/api/jsonp.php/var%20t=/GlobalService.getMink?symbol=" + std::string(code) + "&type=" + std::to_string(type));
}

std::optional<std::vector<FutBar>> Client::day_bars(std::string_view json, const char *date, const char *open, const char *high, const char *low, const char *close,
                                                    bool wrapped) {
  yyjson_doc *doc = yyjson_read(json.data(), json.size(), 0);
  if (!doc)
    return fail("日 K 回包不是 JSON: " + netlog::clip(std::string(json)));
  yyjson_val *root = yyjson_doc_get_root(doc);
  yyjson_val *list = wrapped ? yyjson_obj_get(yyjson_obj_get(root, "result"), "data") : root;
  std::vector<FutBar> out;
  if (yyjson_is_arr(list)) {
    out.reserve(yyjson_arr_size(list));
    size_t i, m;
    yyjson_val *o;
    yyjson_arr_foreach(list, i, m, o) {
      FutBar x;
      x.date = misc::parse_ymd(json_str(o, date));
      assert(x.date > 0 && "sina: 日 K 的日期不是 YYYY-MM-DD");
      x.open = static_cast<float>(num(json_str(o, open)));
      x.high = static_cast<float>(num(json_str(o, high)));
      x.low = static_cast<float>(num(json_str(o, low)));
      x.close = static_cast<float>(num(json_str(o, close)));
      out.push_back(x);
    }
  } else {
    assert(yyjson_is_null(list) && "sina: 日 K 回包既非列表也非 null");
  }
  yyjson_doc_free(doc);
  return out;
}

namespace {
// JSONP "var t=(…);" 里的 JSON; 不是 → 空
std::string_view jsonp_body(const std::string &b) {
  const size_t a = b.find("=("), e = b.rfind(')');
  return a == std::string::npos || e == std::string::npos || e < a + 2 ? std::string_view{} : std::string_view(b).substr(a + 2, e - a - 2);
}
} // namespace

std::optional<std::vector<FutBar>> Client::global_daily(std::string_view code) {
  const std::optional<std::string> body = fetch("/futures/api/jsonp.php/var%20t=/GlobalFuturesService.getGlobalFuturesDailyKLine?symbol=" + std::string(code), kDailyTimeoutSeconds);
  if (!body)
    return std::nullopt;
  const std::string_view j = jsonp_body(*body);
  return j.empty() ? fail("外盘日 K 回包不是 JSONP: " + netlog::clip(*body)) : day_bars(j, "date", "open", "high", "low", "close", false);
}

std::optional<std::vector<FutBar>> Client::inner_daily(std::string_view code) {
  const std::optional<std::string> body = fetch("/futures/api/jsonp.php/var%20t=/InnerFuturesNewService.getDailyKLine?symbol=" + std::string(code), kDailyTimeoutSeconds);
  if (!body)
    return std::nullopt;
  const std::string_view j = jsonp_body(*body);
  return j.empty() ? fail("国内期货日 K 回包不是 JSONP: " + netlog::clip(*body)) : day_bars(j, "d", "o", "h", "l", "c", false);
}

std::optional<std::vector<FutBar>> Client::index_daily(std::string_view code) {
  const std::optional<std::string> body = fetch("/hq/daily?symbol=" + std::string(code), kDailyTimeoutSeconds);
  if (!body)
    return std::nullopt;
  return day_bars(*body, "d", "o", "h", "l", "c", true);
}

std::optional<std::vector<FutBar>> Client::inner_bars(std::string_view code, int type) {
  assert(type == 1 || type == 5 || type == 15);
  return fut_bars("/futures/api/jsonp.php/var%20t=/InnerFuturesNewService.getFewMinLine?symbol=" + std::string(code) + "&type=" + std::to_string(type));
}

// JSON {code, result: {data: [[时刻 "HH:MM", 价, 量, 额(, 日期, 昨收 — 只首行)], …]}}
std::optional<std::vector<FutBar>> Client::index_bars(std::string_view code) {
  const std::optional<std::string> body = fetch("/hq/min?symbol=" + std::string(code));
  if (!body)
    return std::nullopt;
  yyjson_doc *doc = yyjson_read(body->data(), body->size(), 0);
  if (!doc)
    return fail("指数分时回包不是 JSON: " + netlog::clip(*body));
  yyjson_val *data = yyjson_obj_get(yyjson_obj_get(yyjson_doc_get_root(doc), "result"), "data");
  assert(data && yyjson_is_arr(data) && "sina: 指数分时回包缺 result.data");
  std::vector<FutBar> out;
  out.reserve(yyjson_arr_size(data));
  misc::Ymd day = 0;
  size_t i, m;
  yyjson_val *row;
  yyjson_arr_foreach(data, i, m, row) {
    if (i == 0)
      day = misc::parse_ymd(json_str(row, 4));
    assert(day > 0 && "sina: 指数分时首行缺日期");
    const std::string_view hm = json_str(row, size_t{0});
    assert(hm.size() == 5u && hm[2] == ':' && "sina: 指数分时时刻不是 HH:MM");
    FutBar x;
    x.date = day;
    x.minute = static_cast<int>(num(hm.substr(0, 2))) * 60 + static_cast<int>(num(hm.substr(3, 2)));
    x.open = x.high = x.low = x.close = static_cast<float>(num(json_str(row, 1)));
    out.push_back(x);
  }
  yyjson_doc_free(doc);
  return out;
}

// JSON 列表 [{day, open, high, low, close, volume, amount}] (值皆字符串; day "YYYY-MM-DD HH:MM:SS"); 查无 → null
std::optional<std::vector<Bar>> Client::kline(std::string_view sym, int n) {
  assert(n > 0);
  const std::optional<std::string> body =
      fetch("/cn/api/json_v2.php/CN_MarketDataService.getKLineData?symbol=" + std::string(sym) + "&scale=1&ma=no&datalen=" + std::to_string(n));
  if (!body)
    return std::nullopt;
  yyjson_doc *doc = yyjson_read(body->data(), body->size(), 0);
  if (!doc) // 限流页等非 JSON 回包
    return fail("K 线回包不是 JSON: " + netlog::clip(*body));
  yyjson_val *root = yyjson_doc_get_root(doc);
  std::vector<Bar> out;
  if (yyjson_is_arr(root)) {
    out.reserve(yyjson_arr_size(root));
    size_t i, m;
    yyjson_val *o;
    yyjson_arr_foreach(root, i, m, o) {
      Bar b;
      std::tie(b.date, b.minute) = stamp_of(json_str(o, "day"));
      b.open = static_cast<float>(num(json_str(o, "open")));
      b.high = static_cast<float>(num(json_str(o, "high")));
      b.low = static_cast<float>(num(json_str(o, "low")));
      b.close = static_cast<float>(num(json_str(o, "close")));
      b.volume = num(json_str(o, "volume"));
      b.amount = num(json_str(o, "amount"));
      out.push_back(b);
    }
  } else {
    assert(yyjson_is_null(root) && "sina: K 线回包既非列表也非 null");
  }
  yyjson_doc_free(doc);
  return out;
}

} // namespace sina
