#include "data/engine/api/Tushare.hpp"
#include "lib/base/net/Http.hpp"
#include "lib/base/net/NetLog.hpp"
#include "lib/base/thread/Exec.hpp"
#include "nlohmann/json.hpp"

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/type.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>

namespace data::api::tushare {

using json = nlohmann::json;

namespace {

static_assert(kPort == 80, "tushare: Conn 走明文 HTTP");

// 按接口排发送时刻: 相邻两次至少隔 60s / per_min; 进程内全部 Client 共用 (限额按 token × 接口计)
void pace(std::string_view api, int per_min) {
  assert(per_min > 0);
  using Clock = std::chrono::steady_clock;
  static std::mutex mu;
  static std::map<std::string, Clock::time_point, std::less<>> next;
  const auto gap = std::chrono::microseconds(60'000'000 / per_min);
  Clock::time_point at;
  {
    std::lock_guard lk(mu);
    auto it = next.find(api);
    if (it == next.end())
      it = next.emplace(std::string(api), Clock::time_point{}).first;
    at = std::max(it->second, Clock::now());
    it->second = at + gap;
  }
  std::this_thread::sleep_until(at);
}

// 一次查询 → 回包的 data; 远端故障 → 置 down, 空 (down 已置 → 不发, 直接空)
std::optional<json> call(base::http::Conn &c, const std::string &token, const Query &q, std::atomic<bool> &down, int timeout = kTimeoutSecs) {
  json params = json::object();
  for (const auto &[k, v] : q.params)
    params[k] = v;
  const std::string body = json{{"api_name", q.api}, {"token", token}, {"fields", ""}, {"params", std::move(params)}}.dump();
  const auto fail = [&](const std::string &why) -> std::optional<json> {
    if (!down.exchange(true, std::memory_order_relaxed))
      base::netlog::fail("tushare", q.api, why + ", 本轮余下的请求跳过");
    return std::nullopt;
  };
  for (int attempt = 0;; ++attempt) {
    if (down.load(std::memory_order_relaxed))
      return std::nullopt;
    if (q.per_min > 0)
      pace(q.api, q.per_min);
    const base::http::Res r = c.send({.method = base::http::Verb::Post, .target = "/", .body = body, .timeout = timeout});
    if (!r.ok())
      return fail("网络 " + r.why);
    if (r.status >= 500) // 服务端故障 (502 / 503 / 504)
      return fail("HTTP " + std::to_string(r.status));
    json j = json::parse(r.body, nullptr, false);
    if (j.is_discarded()) // 网关错误页等非 JSON 回包
      return fail("回包不是 JSON: " + base::netlog::clip(r.body));
    assert(j.contains("code") && j["code"].is_number_integer());
    const std::int64_t code = j["code"].get<std::int64_t>();
    if (code == 0) {
      assert(j.contains("data") && "tushare response missing 'data'");
      return std::move(j["data"]);
    }
    const std::string msg = j.contains("msg") && j["msg"].is_string() ? j["msg"].get<std::string>() : std::string();
    if (code == 40203) { // 频率超限, 等窗口刷新恢复
      assert(attempt < kRetryMax);
      base::http::pause("tushare", q.api, "频率超限 " + msg, attempt, kRetryIntervalSecs);
      continue;
    }
    if (code >= 50000) // 服务端内部错误 (50101 "系统未知错误" / "指定数据不存在" 等)
      return fail("code=" + std::to_string(code) + " " + msg);
    base::netlog::fail("tushare", q.api, "code=" + std::to_string(code) + " " + msg);
    assert(false);
  }
}

// 两种列型逐项对仗: Arrow 类型 / builder / JSON 判型 / 取值
struct Num {
  using Builder = arrow::DoubleBuilder;
  static std::shared_ptr<arrow::DataType> type() { return arrow::float64(); }
  static bool is(const json &v) { return v.is_number(); }
  static arrow::Status put(Builder &b, const json &v) { return b.Append(v.get<double>()); }
};
struct Str {
  using Builder = arrow::StringBuilder;
  static std::shared_ptr<arrow::DataType> type() { return arrow::utf8(); }
  static bool is(const json &v) { return v.is_string(); }
  static arrow::Status put(Builder &b, const json &v) {
    const std::string &s = v.get_ref<const std::string &>();
    return b.Append(s.data(), static_cast<int32_t>(s.size()));
  }
};

// items 第 c 列 → Array. builder 调用不包在 assert 里 (NDEBUG 下 assert 整句被编译掉).
template <class K>
std::shared_ptr<arrow::Array> column(const json &items, std::size_t c) {
  typename K::Builder b;
  for (const json &item : items) {
    const bool null = c >= item.size() || item[c].is_null();
    assert((null || K::is(item[c])) && "tushare 列类型行间不一致");
    const arrow::Status st = null ? b.AppendNull() : K::put(b, item[c]);
    assert(st.ok());
  }
  std::shared_ptr<arrow::Array> arr;
  const arrow::Status st = b.Finish(&arr);
  assert(st.ok());
  return arr;
}

// data.{fields, items} → Table; 结构不符 → assert
std::shared_ptr<arrow::Table> to_table(const json &data, const std::vector<std::string> &num) {
  assert(data.contains("fields") && data.contains("items"));
  const json &fields = data["fields"], &items = data["items"];
  assert(fields.is_array() && items.is_array());

  std::vector<std::string> names;
  names.reserve(fields.size());
  for (const json &v : fields) {
    assert(v.is_string());
    names.push_back(v.get<std::string>());
  }
  for (const std::string &f : num)
    assert(std::find(names.begin(), names.end(), f) != names.end() &&
           "tushare num 声明的列不在响应里");

  std::vector<std::shared_ptr<arrow::Field>> out_fields;
  std::vector<std::shared_ptr<arrow::Array>> out_arrays;
  for (std::size_t c = 0; c < names.size(); ++c) {
    const bool is_num = std::find(num.begin(), num.end(), names[c]) != num.end();
    out_fields.push_back(arrow::field(names[c], is_num ? Num::type() : Str::type()));
    out_arrays.push_back(is_num ? column<Num>(items, c) : column<Str>(items, c));
  }
  return arrow::Table::Make(arrow::schema(out_fields), out_arrays);
}

} // namespace

Client::Client(std::string token) : token_(std::move(token)) {
  assert(!token_.empty());
}

Client::Client() : Client(kToken) {}

bool Client::alive() {
  std::call_once(probed_, [&] {
    base::http::Conn c(kHost, false);
    call(c, token_, {"trade_cal", {{"start_date", "20200102"}, {"end_date", "20200102"}}, {}}, down_, kProbeSecs);
  });
  return !down_.load(std::memory_order_relaxed);
}

std::shared_ptr<arrow::Table> Client::query(const Query &q) {
  if (!alive())
    return nullptr;
  base::http::Conn c(kHost, false);
  const std::optional<json> data = call(c, token_, q, down_);
  return data ? to_table(*data, q.num) : nullptr;
}

std::vector<std::shared_ptr<arrow::Table>> Client::batch(const std::vector<Query> &qs, const std::function<void(std::size_t)> &tick) {
  std::vector<std::shared_ptr<arrow::Table>> out(qs.size());
  if (qs.empty() || !alive())
    return out;
  std::atomic<std::size_t> done{0};
  base::exec::ForkJoin ex(std::min(kWidth, base::exec::fit(qs.size())));
  std::vector<base::http::Conn> conns;
  conns.reserve(static_cast<std::size_t>(ex.threads()));
  for (int t = 0; t < ex.threads(); ++t)
    conns.emplace_back(kHost, false);
  ex.tasks(static_cast<int>(qs.size()), [&](int i, int tid) {
    const Query &q = qs[static_cast<std::size_t>(i)];
    if (const std::optional<json> data = call(conns[static_cast<std::size_t>(tid)], token_, q, down_))
      out[static_cast<std::size_t>(i)] = to_table(*data, q.num);
    if (tick)
      tick(done.fetch_add(1, std::memory_order_relaxed) + 1);
  });
  return out;
}

} // namespace data::api::tushare
