#include "data/engine/api/Sina.hpp"
#include "nlohmann/json.hpp"

#include <algorithm>
#include <cassert>
#include <charconv>
#include <chrono>
#include <cmath>
#include <optional>
#include <string>
#include <tuple>
#include <utility>

namespace data::api::sina {

using json = nlohmann::json;

namespace {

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
// 快照的时刻: "HH:MM:SS" / "HHMMSS" (国内商品) → 当日秒; 都不是 → 空
std::optional<int> tick_clock(std::string_view s) {
  if (s.size() != 6)
    return clock_of(s);
  const std::optional<double> h = num_of(s.substr(0, 2)), m = num_of(s.substr(2, 2)), c = num_of(s.substr(4, 2));
  if (!h || !m || !c)
    return std::nullopt;
  return static_cast<int>(*h) * 3600 + static_cast<int>(*m) * 60 + static_cast<int>(*c);
}
// 快照的日期: "YYYY-MM-DD" / "YYYY/MM/DD" (港股) → Ymd; 不是 → 0
base::Ymd tick_date(std::string_view s) {
  std::string d(s);
  std::ranges::replace(d, '/', '-');
  return base::parse_ymd(d);
}

std::string_view json_str(const json &o, const char *k) {
  const auto v = o.find(k);
  assert(v != o.end() && v->is_string() && "sina: K 线字段缺失");
  return v->get_ref<const std::string &>();
}
std::string_view json_str(const json &a, size_t i) {
  assert(a.is_array() && i < a.size() && a[i].is_string() && "sina: 分时字段缺失");
  return a[i].get_ref<const std::string &>();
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

// JSONP "var t=(…);" 里的 JSON; 不是 → 空
std::string_view jsonp_body(const std::string &b) {
  const size_t a = b.find("=("), e = b.rfind(')');
  return a == std::string::npos || e == std::string::npos || e < a + 2 ? std::string_view{} : std::string_view(b).substr(a + 2, e - a - 2);
}

// 回包里 JSON 的三形
enum class Form : uint8_t { Plain, // 回包即 JSON
                            Jsonp, // var t=(JSON);
                            Open   // openapi {result: {data: JSON}}
};
Form form_of(bool wrapped) { return wrapped ? Form::Open : Form::Jsonp; }

// 回包里的 JSON 值 (Open = result.data); 取不到 / 不是 JSON (限流页等) → 空
std::optional<json> json_of(const std::optional<std::string> &body, Form form) {
  if (!body)
    return std::nullopt;
  json j = json::parse(form == Form::Jsonp ? jsonp_body(*body) : std::string_view(*body), nullptr, false);
  if (j.is_discarded())
    return std::nullopt;
  if (form != Form::Open)
    return j;
  assert(j.contains("result") && j["result"].contains("data") && "sina: openapi 回包缺 result.data");
  return std::move(j["result"]["data"]);
}

// "YYYY-MM-DD HH:MM:SS" → (日, 标号分钟)
std::pair<base::Ymd, int> stamp_of(std::string_view s) {
  assert(s.size() == 19u && "sina: 分钟 K 标号不是 YYYY-MM-DD HH:MM:SS");
  const base::Ymd d = base::parse_ymd(s.substr(0, 10));
  assert(d > 0);
  return {d, clock_sec(s.substr(11)) / 60};
}

} // namespace

Client::Client(std::string host, Relay *relay) : host_(std::move(host)), relay_(relay), who_(relay ? relay->join() : 0), conn_(host_, false) {
  assert((!relay_ || host_ == kQuoteHost) && "sina: 经 Relay 的只有批量快照");
}

Client::~Client() {
  if (relay_)
    relay_->leave(who_);
}

template <class T>
std::optional<T> Client::judge(std::optional<T> r) {
  if (pend_)
    relay_->report(who_, std::exchange(pend_, 0), r ? Via::Ok : Via::Flaky);
  return r;
}

std::optional<std::string> Client::fetch(const std::string &target, int timeout) {
  assert(!pend_ && "sina: 上一次 200 的结局未判 (经 Relay 的调用须 judge)");
  std::optional<Hop> out; // 出口 (无 Relay = 直连)
  if (relay_ && !(out = relay_->hop()))
    return std::nullopt;
  const std::optional<base::http::Proxy> via = out ? out->via : std::nullopt;
  base::http::Res r = conn_.send({.target = target, .headers = {{"Referer", kReferer}}, .gzip = true, .timeout = timeout}, via);
  const unsigned s = r.ok() ? r.status : 0;
  assert((!via || s != 407) && "快代理 407: 代理用户名 / 密码不对 (kdl::kUser / kPass)");
  if (out && s == 200)
    pend_ = out->id;
  else if (out)
    relay_->report(who_, out->id,
                   s == 403 || s == 454 || s == 460   ? Via::Dead
                   : s == 440 || s == 441 || s == 467 ? Via::Busy
                                                      : Via::Flaky);
  return s == 200 ? std::optional(std::move(r.body)) : std::nullopt;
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
      q.bid_volume[i] = at(static_cast<size_t>(10 + 2 * i));
      q.bid[i] = static_cast<float>(at(static_cast<size_t>(11 + 2 * i)));
      q.ask_volume[i] = at(static_cast<size_t>(20 + 2 * i));
      q.ask[i] = static_cast<float>(at(static_cast<size_t>(21 + 2 * i)));
    }
    if (q.bid[0] > 0 && q.bid_volume[0] > 0 && q.ask[0] > 0 && q.ask_volume[0] > 0)
      q.price = static_cast<float>((q.ask[0] * q.bid_volume[0] + q.bid[0] * q.ask_volume[0]) / (q.ask_volume[0] + q.bid_volume[0]));
    q.date = base::parse_ymd(f[30]);
    const std::optional<int> sec = clock_of(f[31]);
    if (!ok || q.date <= 0 || !sec)
      return false;
    q.sec = *sec;
    out.push_back(std::move(q));
    return true;
  });
  return read ? std::optional(std::move(out)) : std::nullopt;
}

// 各族的字段位见 kFuts (TickAt); 族 = 前缀相符的 (最长前缀优先; 同前缀两族按首字段是否名称分); 无相符 → 不认识
std::optional<std::vector<Tick>> Client::parse_ticks(std::string_view body, size_t n) {
  std::vector<Tick> out;
  out.reserve(n);
  const bool read = each_hq(body, [&](std::string_view sym, const std::vector<std::string_view> &f) {
    const FutDef *d = nullptr;
    const bool named = !num_of(f[0]).has_value();
    for (const FutDef &x : kFuts)
      if (sym.starts_with(x.prefix) && (!d || std::string_view(x.prefix).size() > std::string_view(d->prefix).size() || (std::string_view(x.prefix) == d->prefix && x.named == named)))
        d = &x;
    if (!d)
      return false;
    const TickAt &a = d->at;
    bool ok = true;
    const auto at = [&](int i) {
      if (i < 0)
        return 0.0;
      const std::optional<double> x = static_cast<size_t>(i) < f.size() ? num_of(f[static_cast<size_t>(i)]) : std::nullopt;
      ok = ok && x.has_value();
      return x.value_or(0);
    };
    const auto price = [&](int i) { return static_cast<float>(at(i)); };
    const auto opt = [&](int i) { return static_cast<size_t>(i) < f.size() ? at(i) : 0.0; }; // 量 / 持仓: 短行 (伦敦金银 / 荷兰气等) 缺 = 0
    Tick t;
    t.sym = sym;
    t.price = price(a.price), t.open = price(a.open), t.high = price(a.high), t.low = price(a.low), t.last_close = price(a.ref), t.volume = opt(a.volume), t.hold = opt(a.hold);
    if (!ok || static_cast<size_t>(a.clock) >= f.size() || static_cast<size_t>(a.date) >= f.size())
      return false;
    std::string_view ds = f[static_cast<size_t>(a.date)], cs = f[static_cast<size_t>(a.clock)];
    if (a.date == a.clock) { // "日期 时刻"
      const size_t sp = ds.find(' ');
      if (sp == std::string_view::npos)
        return false;
      cs = ds.substr(sp + 1), ds = ds.substr(0, sp);
    }
    t.date = tick_date(ds);
    const std::optional<int> sec = tick_clock(cs);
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
  return body ? judge(parse_quotes(*body, syms.size())) : std::nullopt;
}

std::optional<std::vector<Tick>> Client::ticks(const std::vector<std::string> &syms) {
  const std::optional<std::string> body = fetch(list_target(syms));
  return body ? judge(parse_ticks(*body, syms.size())) : std::nullopt;
}

// JSONP = 一行注释 + var t=([...]); openapi = {result: {data: [...]}}; 查无 → null / 空列表; 量 v / 持仓 p 缺 = 0
std::optional<std::vector<FutBar>> Client::json_bars(const std::string &target, bool wrapped) {
  const std::optional<json> list = json_of(fetch(target), form_of(wrapped));
  if (!list)
    return std::nullopt;
  assert((list->is_array() || list->is_null()) && "sina: 外盘 K 线回包既非列表也非 null");
  const auto opt = [](const json &o, const char *k) { const auto v = o.find(k); return v != o.end() && v->is_string() ? num(v->get_ref<const std::string &>()) : 0.0; };
  std::vector<FutBar> out;
  out.reserve(list->size());
  for (const json &o : *list) {
    FutBar x;
    std::tie(x.date, x.minute) = stamp_of(json_str(o, "d"));
    x.open = static_cast<float>(num(json_str(o, "o")));
    x.high = static_cast<float>(num(json_str(o, "h")));
    x.low = static_cast<float>(num(json_str(o, "l")));
    x.close = static_cast<float>(num(json_str(o, "c")));
    x.volume = opt(o, "v");
    x.hold = opt(o, "p");
    out.push_back(x);
  }
  return out;
}

// 串 "日,开,低,高,收[,…]|日,…" (外汇 / 数字币日 K): JSONP 的串 / openapi 的 result.data 串; 空串 = 查无
std::optional<std::vector<FutBar>> Client::csv_daily(const std::string &target, bool wrapped) {
  const std::optional<json> s = json_of(fetch(target, kDailyTimeoutSecs), form_of(wrapped));
  if (!s)
    return std::nullopt;
  assert(s->is_string() && "sina: 日 K 串回包缺串");
  std::vector<FutBar> out;
  for (std::string_view rest(s->get_ref<const std::string &>()); !rest.empty();) {
    const size_t bar = rest.find('|');
    std::string_view row = rest.substr(0, bar);
    rest = bar == std::string_view::npos ? std::string_view{} : rest.substr(bar + 1);
    if (row.empty())
      continue;
    std::string_view f[5];
    for (int k = 0; k < 5; ++k) {
      const size_t c = row.find(',');
      f[k] = row.substr(0, c);
      row = c == std::string_view::npos ? std::string_view{} : row.substr(c + 1);
    }
    FutBar x;
    x.date = base::parse_ymd(f[0]);
    assert(x.date > 0 && "sina: 日 K 串的日期不是 YYYY-MM-DD");
    x.open = static_cast<float>(num(f[1])), x.low = static_cast<float>(num(f[2])), x.high = static_cast<float>(num(f[3])), x.close = static_cast<float>(num(f[4]));
    out.push_back(x);
  }
  return out;
}

// JSON {result: {data: [[{date, prevclose, m "HH:MM:SS", price, volume}, {m, price, volume}, …], …]}}: 一日一列 (首点带日期);
//   开盘前当日只一个占位点 (09:00:32, 价 / 昨收 / 量皆空串) = 还没有报价, 不出根
std::optional<std::vector<FutBar>> Client::hk_min(const std::string &target) {
  const std::optional<json> data = json_of(fetch(target), Form::Open);
  if (!data)
    return std::nullopt;
  assert(data->is_array() && "sina: 港股分时回包缺 result.data");
  std::vector<FutBar> out;
  for (const json &day : *data) {
    assert(day.is_array() && "sina: 港股分时一日不是列表");
    base::Ymd d = 0;
    for (size_t j = 0; j < day.size(); ++j) {
      const json &pt = day[j];
      if (j == 0)
        d = base::parse_ymd(json_str(pt, "date"));
      assert(d > 0 && "sina: 港股分时首点缺日期");
      const std::string_view price = json_str(pt, "price");
      if (day.size() == 1 && price.empty())
        continue;
      FutBar x;
      x.date = d, x.minute = clock_sec(json_str(pt, "m")) / 60;
      x.open = x.high = x.low = x.close = static_cast<float>(num(price));
      out.push_back(x);
    }
  }
  return out;
}

// JSONP 串 " 日,HH:MM:SS,量,额,价,昨收;HH:MM:SS,量,额,价;…;16:00:00,量,额,价 日,…" (美东本地钟; 日以空格起, 与前一日的末点同在一段)
std::optional<std::vector<FutBar>> Client::us_min(const std::string &target) {
  const std::optional<std::string> body = fetch(target);
  if (!body)
    return std::nullopt;
  std::string_view j = jsonp_body(*body);
  if (j.size() < 2 || j.front() != '"' || j.back() != '"')
    return std::nullopt;
  j = j.substr(1, j.size() - 2);
  std::vector<FutBar> out;
  base::Ymd d = 0;
  const auto put = [&](std::string_view pt) { // "HH:MM:SS,量,额,价[,昨收]" → 日 d 的一点
    assert(d > 0 && "sina: 美指数分时缺日期");
    std::string_view f[4];
    for (int k = 0; k < 4; ++k) {
      const size_t c = pt.find(',');
      f[k] = pt.substr(0, c);
      pt = c == std::string_view::npos ? std::string_view{} : pt.substr(c + 1);
    }
    FutBar x;
    x.date = d, x.minute = clock_sec(f[0]) / 60;
    x.open = x.high = x.low = x.close = static_cast<float>(num(f[3]));
    out.push_back(x);
  };
  for (std::string_view rest = j; !rest.empty();) {
    const size_t sc = rest.find(';');
    std::string_view pt = rest.substr(0, sc);
    rest = sc == std::string_view::npos ? std::string_view{} : rest.substr(sc + 1);
    if (const size_t sp = pt.find(' '); sp != std::string_view::npos) { // 一日之首 " 日,时刻,…" (空格前 = 前一日的末点)
      if (sp > 0)
        put(pt.substr(0, sp));
      pt = pt.substr(sp + 1);
      const size_t c = pt.find(',');
      d = base::parse_ymd(pt.substr(0, c));
      pt = pt.substr(c + 1);
    }
    put(pt);
  }
  return out;
}

namespace {

// 新浪 klc_kl.js 编码串的日 K 一支 (其前端 JS 的同名逻辑逐句移植: 6 位一字符的位流, 日序跳过周末)
class Klc {
public:
  explicit Klc(std::string_view s) {
    for (const char ch : s)
      i_.push_back(ch >= 'A' && ch <= 'Z' ? ch - 'A' : ch >= 'a' && ch <= 'z' ? ch - 'a' + 26
                                                   : ch >= '0' && ch <= '9'   ? ch - '0' + 52
                                                   : ch == '+'                ? 62
                                                   : ch == '/'                ? 63
                                                                              : -1);
  }
  // 日 K [日, 开, 高, 低, 收] (旧在前)
  std::vector<FutBar> daily() {
    const std::vector<double> u = w({12, 6});
    assert(u.size() == 2 && u[0] == 1479 && "sina: klc 串不是日 K 一支");
    assert((63 ^ static_cast<int>(u[1])) < 1 && "sina: klc 日 K 的版本不认识");
    const int p = static_cast<int>(w({6})[0]);
    d_ = static_cast<long>(w({18}, {1})[0]) - 1;
    const double m = std::pow(10.0, p);
    const std::vector<double> mm = w({3, 3});
    const long md = static_cast<long>(mm[0]), mv = static_cast<long>(mm[1]);
    long lv = 0, ld = 0;
    double cd = 0;
    std::vector<FutBar> out;
    for (std::vector<double> a = w({6}); !a.empty(); a = w({6})) {
      const int c = static_cast<int>(a[0]);
      long day = 1;
      std::optional<long> xd, xv, ud, uv;
      if (c & 32)
        while (true) {
          const int b = static_cast<int>(w({6})[0]);
          if ((16 | b) == 63) {
            const std::vector<double> q = w({3, 3});
            (b & 16 ? xd : ud) = static_cast<long>(q[0]) + md, (b & 16 ? xv : uv) = static_cast<long>(q[1]) + mv;
            break;
          }
          if (b & 32) {
            const long v = (b & 7) + (b & 8 ? md : mv);
            (b & 8 ? (b & 16 ? xd : ud) : (b & 16 ? xv : uv)) = v;
            break;
          }
          const int o = b & 15;
          if (o == 0)
            day = static_cast<long>(w({6})[0]);
          else if (o == 1)
            d_ = static_cast<long>(w({18})[0]), day = 0;
          else
            day = o;
          if (!(b & 16))
            break;
        }
      FutBar x;
      x.date = step(day);
      if (xv)
        lv = *xv;
      if (xd)
        ld = *xd;
      const long u_d = ud.value_or(ld), u_v = uv.value_or(lv);
      static constexpr int kM[16] = {0, 3, 5, 6, 9, 10, 12, 15, 17, 18, 20, 23, 24, 27, 29, 30};
      int l = kM[c & 15];
      if (u_v & 1)
        l = 31 - l;
      std::vector<int> ll = {static_cast<int>(u_d), static_cast<int>(u_d), static_cast<int>(u_d), static_cast<int>(u_d), static_cast<int>(u_v)};
      if (c & 16)
        ll[4] += 2;
      for (int e = 0; e < 5; ++e) {
        if (l & 1 << (4 - e))
          ++ll[static_cast<size_t>(e)];
        ll[static_cast<size_t>(e)] *= 3;
      }
      const std::vector<double> v = w(ll, {1, 0, 0, 1, 1});
      if (v.size() < 4)
        break;
      const double o = cd + v[0];
      x.open = static_cast<float>(o / m), x.high = static_cast<float>((o + v[1]) / m), x.low = static_cast<float>((o - v[2]) / m), x.close = static_cast<float>((o + v[3]) / m);
      cd = o + v[3];
      out.push_back(x);
    }
    return out;
  }

private:
  // 位宽 t[s] 依次读 (> 30 位拆成 30 + 余; sg[s] = 有符号); 读尽即截
  std::vector<double> w(const std::vector<int> &t, const std::vector<int> &sg = {}) {
    std::vector<double> l;
    for (size_t s = 0; s < t.size(); ++s) {
      int c = t[s];
      if (!c) {
        l.push_back(0);
        continue;
      }
      if (e_ >= i_.size())
        return l;
      const bool neg = s < sg.size() && sg[s];
      if (t[s] <= 30) {
        long u = 0;
        while (c > 0) {
          const int h = std::min(6 - o_, c);
          u |= static_cast<long>(i_[e_] >> o_ & ((1 << h) - 1)) << (t[s] - c);
          o_ += h;
          if (o_ >= 6)
            o_ -= 6, ++e_;
          c -= h;
        }
        if (neg && u >= 1L << (t[s] - 1))
          u -= 1L << t[s];
        l.push_back(static_cast<double>(u));
      } else {
        const std::vector<double> q = w({30, t[s] - 30}, {0, neg});
        l.push_back(q.size() < 2 ? 0 : q[0] + q[1] * static_cast<double>(1L << 30));
      }
    }
    return l;
  }
  // 日序前进 t 个交易日 (跳过周末) → 日
  base::Ymd step(long t) {
    for (long e = 0; e < t; ++e) {
      ++d_;
      if (const long n = d_ % 7; n == 3 || n == 4)
        d_ += 5 - n;
    }
    return base::from_days(std::chrono::sys_days(std::chrono::days(7657 + d_)));
  }

  std::vector<int> i_;
  size_t e_ = 0;
  int o_ = 0;
  long d_ = 0;
};

} // namespace

// var KLC_KL_<码>="<编码串>"
std::optional<std::vector<FutBar>> Client::klc_daily(const std::string &target) {
  const std::optional<std::string> body = fetch(target, kDailyTimeoutSecs);
  if (!body)
    return std::nullopt;
  const size_t a = body->find("=\""), b = body->rfind('"');
  if (a == std::string::npos || b == std::string::npos || b <= a + 2)
    return std::nullopt;
  return Klc(std::string_view(*body).substr(a + 2, b - a - 2)).daily();
}

std::optional<std::vector<FutBar>> Client::day_bars(const std::string &target, bool wrapped, const char *date, const char *open, const char *high, const char *low,
                                                    const char *close) {
  const std::optional<json> list = json_of(fetch(target, kDailyTimeoutSecs), form_of(wrapped));
  if (!list)
    return std::nullopt;
  assert((list->is_array() || list->is_null()) && "sina: 日 K 回包既非列表也非 null");
  std::vector<FutBar> out;
  out.reserve(list->size());
  for (const json &o : *list) {
    FutBar x;
    x.date = base::parse_ymd(json_str(o, date));
    assert(x.date > 0 && "sina: 日 K 的日期不是 YYYY-MM-DD");
    x.open = static_cast<float>(num(json_str(o, open)));
    x.high = static_cast<float>(num(json_str(o, high)));
    x.low = static_cast<float>(num(json_str(o, low)));
    x.close = static_cast<float>(num(json_str(o, close)));
    out.push_back(x);
  }
  return out;
}

// JSON {code, result: {data: [[时刻 "HH:MM", 价, 量, 额(, 日期, 昨收 — 只首行)], …] | null}}: 时刻回绕 = 过了零点 (全球指数 = 北京时间, 欧美盘的尾段在首行日期的次日;
//   国债 = 美东本地钟, 一日自前一日 19:00 起); lead = 首行的价所在列 (国债首行第 2 列是净价, 收益率在第 4 列); null = 查无 / 当日未开
std::optional<std::vector<FutBar>> Client::index_min(const std::string &target, size_t lead) {
  const std::optional<json> data = json_of(fetch(target), Form::Open);
  if (!data)
    return std::nullopt;
  assert((data->is_array() || data->is_null()) && "sina: 指数分时回包缺 result.data");
  std::vector<FutBar> out;
  out.reserve(data->size());
  base::Ymd day = 0;
  int last = 0; // 上一行的时刻
  for (size_t i = 0; i < data->size(); ++i) {
    const json &row = (*data)[i];
    if (i == 0)
      day = base::parse_ymd(json_str(row, 4));
    assert(day > 0 && "sina: 指数分时首行缺日期");
    const std::string_view hm = json_str(row, size_t{0});
    assert(hm.size() == 5u && hm[2] == ':' && "sina: 指数分时时刻不是 HH:MM");
    FutBar x;
    x.minute = static_cast<int>(num(hm.substr(0, 2))) * 60 + static_cast<int>(num(hm.substr(3, 2)));
    if (x.minute < last)
      day = base::add_days(day, 1);
    last = x.minute;
    x.date = day;
    x.open = x.high = x.low = x.close = static_cast<float>(num(json_str(row, i == 0 ? lead : size_t{1})));
    out.push_back(x);
  }
  return out;
}

std::optional<std::vector<FutBar>> Client::fut_bars(Fut f, std::string_view code, int minutes, int n) {
  assert(fut_has(f, minutes) && host_ == fut_def(f).bars && n > 0 && n <= kFutBars);
  const std::string c(code), m = std::to_string(minutes), sym = fut_def(f).prefix + c, len = std::to_string(n);
  switch (f) {
  case Fut::Global:
    return json_bars("/ft/api/jsonp.php/var%20t=/GlobalService.getMink?symbol=" + c + "&type=" + m, false);
  case Fut::Inner:
  case Fut::Commod: { // 夜盘 24:00 那根新浪记在次一交易日的 0 点 (周五夜盘 → 下周一 0 点): 改回其夜盘的次日
    std::optional<std::vector<FutBar>> got = json_bars("/futures/api/jsonp.php/var%20t=/InnerFuturesNewService.getFewMinLine?symbol=" + c + "&type=" + m, false);
    if (got)
      for (FutBar &x : *got) {
        if (x.minute != 0)
          continue;
        base::Ymd night = 0; // 0 点之前的末个夜盘日
        for (const FutBar &y : *got)
          if (y.minute >= 21 * 60 && y.date < x.date)
            night = std::max(night, y.date);
        if (night)
          x.date = base::add_days(night, 1);
      }
    return got;
  }
  case Fut::Index:
    return index_min("/hq/min?symbol=" + c);
  case Fut::Us:
  case Fut::UsIndex: { // 美指数的码前加 "."; 分钟 K 查无 (如金龙) → 1 分钟取 5 日分时
    const std::string s = (f == Fut::UsIndex ? "." : "") + c;
    std::optional<std::vector<FutBar>> got = json_bars("/usstock/api/jsonp.php/var%20t=/US_MinKService.getMinK?symbol=" + s + "&type=" + m, false);
    if (got && got->empty() && minutes == 1)
      got = us_min("/usstock/api/jsonp_v2.php/var%20t=/US_MinlineNService.getMinline?symbol=" + s + "&day=5");
    return got;
  }
  case Fut::Forex:
    return json_bars("/forex/api/jsonp.php/var%20t=/NewForexService.getMinKline?symbol=" + sym + "&scale=" + m + "&datalen=" + len, false);
  case Fut::Dollar:
    return json_bars("/forex/api/jsonp.php/var%20t=/NewForexService.getOldMinKline?symbol=" + sym + "&scale=" + m + "&datalen=" + len, false);
  case Fut::Hk:
    return hk_min("/hk/api/openapi.php/HK_MinlineService.getMinline?symbol=" + c);
  case Fut::Coin:
    return json_bars("/fx/api/openapi.php/BtcService.getMinKline?symbol=" + c + "&scale=" + m + "&datalen=" + len, true);
  case Fut::Bond:
    return index_min("/hq/gb/min?symbol=" + c, 3);
  }
  assert(false && "sina: 未知的外盘接口族");
  return std::nullopt;
}

std::optional<std::vector<FutBar>> Client::fut_daily(Fut f, std::string_view code) {
  assert(host_ == fut_def(f).daily);
  const std::string c(code), sym = fut_def(f).prefix + c;
  switch (f) {
  case Fut::Global:
    return day_bars("/futures/api/jsonp.php/var%20t=/GlobalFuturesService.getGlobalFuturesDailyKLine?symbol=" + c, false, "date", "open", "high", "low", "close");
  case Fut::Inner:
  case Fut::Commod:
    return day_bars("/futures/api/jsonp.php/var%20t=/InnerFuturesNewService.getDailyKLine?symbol=" + c, false, "d", "o", "h", "l", "c");
  case Fut::Index:
  case Fut::Bond:
    return day_bars((f == Fut::Bond ? "/hq/gb/daily?symbol=" : "/hq/daily?symbol=") + c, true, "d", "o", "h", "l", "c");
  case Fut::Us:
  case Fut::UsIndex: {
    const std::string s = (f == Fut::UsIndex ? "." : "") + c;
    return day_bars("/usstock/api/jsonp.php/var%20t=/US_MinKService.getDailyK?symbol=" + s, false, "d", "o", "h", "l", "c");
  }
  case Fut::Forex:
  case Fut::Dollar:
    return csv_daily("/forex/api/jsonp.php/var%20t=/NewForexService.getDayKLine?symbol=" + sym, false);
  case Fut::Hk:
    return klc_daily("/stock/hkstock/" + c + "/klc_kl.js");
  case Fut::Coin:
    return csv_daily("/fx/api/openapi.php/BtcService.getDayKLine?symbol=" + c, true);
  }
  assert(false && "sina: 未知的外盘接口族");
  return std::nullopt;
}

// JSON 列表 [{day, open, high, low, close, volume, amount}] (值皆字符串; day "YYYY-MM-DD HH:MM:SS"); 查无 → null
std::optional<std::vector<Bar>> Client::kline(std::string_view sym, int n) {
  assert(n > 0);
  const std::optional<json> list =
      json_of(fetch("/cn/api/json_v2.php/CN_MarketDataService.getKLineData?symbol=" + std::string(sym) + "&scale=1&ma=no&datalen=" + std::to_string(n)), Form::Plain);
  if (!list)
    return std::nullopt;
  assert((list->is_array() || list->is_null()) && "sina: K 线回包既非列表也非 null");
  std::vector<Bar> out;
  out.reserve(list->size());
  for (const json &o : *list) {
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
  return out;
}

} // namespace data::api::sina
