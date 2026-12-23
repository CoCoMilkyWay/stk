#include "data/engine/api/Kdl.hpp"
#include "lib/base/net/Http.hpp"
#include "lib/base/net/NetLog.hpp"
#include "nlohmann/json.hpp"

#include <cassert>
#include <utility>

namespace data::api::kdl {

using json = nlohmann::json;

namespace {

// 一次调用的结局: 回包的 data (成) ⇄ 失败的原因 (err 非空)
struct Reply {
  json data;
  std::string err;
};

// GET https://kHost/api/<api>/?secret_id&signature<args>; 回包 {"code": 0, "data": …}, code ≠ 0 = 失败 (msg 是原因)
Reply call(const std::string &id, const std::string &key, const char *api, const std::string &args) {
  const base::http::Res r = base::http::Conn(kHost, true).send({.target = std::string("/api/") + api + "/?secret_id=" + id + "&signature=" + key + args, .timeout = kTimeoutSecs});
  if (!r.ok())
    return {{}, r.why};
  if (r.status != 200)
    return {{}, "HTTP " + std::to_string(r.status) + " " + base::netlog::clip(r.body)};
  json j = json::parse(r.body, nullptr, false);
  assert(!j.is_discarded() && j.is_object() && j.contains("code") && "kdl: 回包不是 {code, …}");
  if (const int code = j["code"].get<int>(); code != 0)
    return {{}, std::string(api) + " code " + std::to_string(code) + ": " + base::netlog::clip(j.value("msg", ""))};
  return {std::move(j.at("data")), {}};
}

} // namespace

Client::Client(std::string id, std::string key) : id_(std::move(id)), key_(std::move(key)) { assert(!id_.empty() && !key_.empty()); }

Client::Client() : Client(kSecretId, kSecretKey) {}

std::nullopt_t Client::fail(std::string why) {
  base::netlog::fail("kdl", kHost, why);
  why_ = std::move(why);
  return std::nullopt;
}

// data = {"proxy_list": ["ip:port,可用秒"], 余量, …}
//   可用秒 = 该 IP 自提取起的实际可用时长 (固定时长 / 浮动时长的订单都照它); 余量 = order_left_count (按IP付费, 整张订单) / today_left_count (包月集中提取, 今日; daily) / 都没有 (均匀提取) = -1
std::optional<Got> Client::extract() {
  const Reply r = call(id_, key_, "getdps", "&num=1&format=json&f_et=1");
  if (!r.err.empty())
    return fail(r.err);
  const json &d = r.data;
  const json &list = d.at("proxy_list");
  assert(list.is_array() && list.size() == 1u && "kdl: getdps 提一个却回了别的个数");
  const std::string e = list[0].get<std::string>();
  const size_t c = e.find(','), colon = e.find(':');
  assert(colon != std::string::npos && c != std::string::npos && colon < c && "kdl: 提取结果不是 ip:port,可用秒");
  const int secs = std::stoi(e.substr(c + 1));
  assert(secs > 0);
  const bool daily = !d.contains("order_left_count") && d.contains("today_left_count");
  return Got{e.substr(0, c), secs, d.value(daily ? "today_left_count" : "order_left_count", -1), daily};
}

// data = {"balance": 余量}
std::optional<int> Client::left() {
  const Reply r = call(id_, key_, "getipbalance", "");
  if (!r.err.empty())
    return fail(r.err);
  const int n = r.data.at("balance").get<int>();
  assert(n >= 0 && "kdl: getipbalance 余量为负");
  return n;
}

// data = {"ip:port": 可用秒, …} (不认识 / 已过期 = 0)
std::optional<std::map<std::string, int>> Client::secs(const std::vector<std::string> &addrs) {
  assert(!addrs.empty() && "kdl: getdpsvalidtime 须给出 IP");
  std::string list;
  for (const std::string &a : addrs)
    list += (list.empty() ? "" : ",") + a;
  const Reply r = call(id_, key_, "getdpsvalidtime", "&proxy=" + list);
  if (!r.err.empty())
    return fail(r.err);
  std::map<std::string, int> out;
  for (const std::string &a : addrs) {
    const int s = r.data.at(a).get<int>();
    assert(s >= 0 && "kdl: getdpsvalidtime 可用秒为负");
    out[a] = s;
  }
  return out;
}

} // namespace data::api::kdl
