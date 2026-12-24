#include "data/engine/api/Bigquant.hpp"

#include "lib/base/net/NetLog.hpp"
#include "nlohmann/json.hpp"

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/flight/client.h>
#include <arrow/flight/types.h>
#include <arrow/result.h>
#include <arrow/status.h>
#include <arrow/table.h>

#include <cassert>
#include <chrono>
#include <cstddef>
#include <iomanip>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>

namespace data::api::bigquant {

namespace flight = arrow::flight;
using json = nlohmann::json;

namespace {

constexpr int kAuthTries = 3; // 握手至多尝试次数
constexpr int kAuthWait = 1;  // 握手重试间隔 [s]

// DAI Flight ticket JSON {sql, full_db_scan, filters, params}
std::string build_ticket_json(std::string_view sql, const Filters &filters) {
  return json{{"sql", std::string(sql)}, {"full_db_scan", false}, {"filters", filters}, {"params", nullptr}}.dump();
}

// 任何 arrow::Status / arrow::Result 失败一律 assert; 错误信息经 netlog 写 stderr.
template <typename T>
T unwrap(arrow::Result<T> &&r, const char *what) {
  if (!r.ok()) {
    base::netlog::fail("bigquant", what, r.status().ToString());
    assert(false);
  }
  return std::move(r).ValueUnsafe();
}

// sql 的结果行收成一格: 一行一个 STRUCT, 全部行进一个 LIST
std::string pack(const Query &q) {
  return "SELECT LIST(q" + (q.order.empty() ? std::string() : " ORDER BY " + q.order) + ") AS p FROM (" + q.sql + ") q";
}

// 一格的响应 → sql 的结果表 (STRUCT 字段即列, 零拷贝)
std::shared_ptr<arrow::Table> unpack(const arrow::Table &packed) {
  assert(packed.num_rows() == 1 && packed.num_columns() == 1 &&
         packed.schema()->field(0)->type()->id() == arrow::Type::LIST && "DAI: 响应须为一格 LIST");
  const auto &item = static_cast<const arrow::ListType &>(*packed.schema()->field(0)->type()).value_type();
  assert(item->id() == arrow::Type::STRUCT && "DAI: LIST 元素须为 STRUCT");
  const auto schema = arrow::schema(item->fields());
  const arrow::ListArray *list = nullptr;
  for (const auto &chunk : packed.column(0)->chunks())
    if (chunk->length() == 1)
      list = static_cast<const arrow::ListArray *>(chunk.get());
  assert(list);
  if (list->IsNull(0))
    return unwrap(arrow::Table::MakeEmpty(schema), "Table::MakeEmpty");
  const auto rows = std::static_pointer_cast<arrow::StructArray>(list->value_slice(0));
  assert(rows->null_count() == 0 && "DAI: LIST 元素为 null");
  return arrow::Table::Make(schema, unwrap(rows->Flatten(), "StructArray::Flatten"), rows->length());
}

} // namespace

Client::Client(std::string ak, std::string sk)
    : ak_(std::move(ak)), sk_(std::move(sk)) {
  assert(!ak_.empty() && !sk_.empty());
}

Client::Client() : Client(kAk, kSk) {}

void Client::ensure_flight() {
  if (flight_)
    return;

  arrow::Result<flight::Location> loc_r =
      flight::Location::ForGrpcTcp(kHost, kPort);
  flight::Location loc = unwrap(std::move(loc_r), "Location::ForGrpcTcp");

  flight::FlightClientOptions opt = flight::FlightClientOptions::Defaults();
  // grpc.max_metadata_size: 与 SDK 一致 (默认 8KB 会被 JWT + custom headers 撑爆).
  opt.generic_options.emplace_back(
      std::string("grpc.max_metadata_size"),
      std::variant<int, std::string>(static_cast<int>(
          kGrpcMaxMetadataSize)));

  auto client_r = flight::FlightClient::Connect(loc, opt);
  flight_ = unwrap(std::move(client_r), "FlightClient::Connect");

  // ak 作 username, sk 作 password; server 返回 ("authorization", "Bearer <JWT>") 头对.
  // server 只验头即回 token 并收流, 偶抢在客户端 WritesDone 之前 → Internal "Could not finish writing before closing";
  // 故握手有限重试, 真故障 kAuthTries 次内照样 assert
  flight::FlightCallOptions empty;
  auto auth_r = flight_->AuthenticateBasicToken(empty, ak_, sk_);
  for (int i = 1; i < kAuthTries && !auth_r.ok(); ++i) {
    base::netlog::retry("bigquant", "AuthenticateBasicToken", auth_r.status().ToString(), i - 1, kAuthWait);
    std::this_thread::sleep_for(std::chrono::seconds(kAuthWait));
    auth_r = flight_->AuthenticateBasicToken(empty, ak_, sk_);
  }
  flight_auth_ = unwrap(std::move(auth_r), "AuthenticateBasicToken");
  assert(!flight_auth_.first.empty() && !flight_auth_.second.empty());
}

std::shared_ptr<arrow::Table> Client::query(const Query &q) {
  ensure_flight();

  std::string ticket_json = build_ticket_json(pack(q), q.filters);

  flight::FlightCallOptions opt;
  opt.headers.emplace_back(flight_auth_.first, flight_auth_.second);

  flight::Ticket ticket{ticket_json};
  auto reader_r = flight_->DoGet(opt, ticket);
  std::unique_ptr<flight::FlightStreamReader> reader =
      unwrap(std::move(reader_r), "DoGet");

  auto table_r = reader->ToTable();
  std::shared_ptr<arrow::Table> table = unwrap(std::move(table_r), "FlightStreamReader::ToTable");
  assert(table);
  return unpack(*table);
}

Quota Client::quota() {
  ensure_flight();

  flight::FlightCallOptions opt;
  opt.headers.emplace_back(flight_auth_.first, flight_auth_.second);

  flight::Action action{"quota", arrow::Buffer::FromString("")};
  auto stream_r = flight_->DoAction(opt, action);
  std::unique_ptr<flight::ResultStream> stream =
      unwrap(std::move(stream_r), "DoAction(quota)");

  auto res_r = stream->Next();
  std::unique_ptr<flight::Result> res =
      unwrap(std::move(res_r), "ResultStream::Next");
  assert(res && res->body && "DAI quota: 空响应");

  const json j = json::parse(std::string_view(reinterpret_cast<const char *>(res->body->data()), static_cast<std::size_t>(res->body->size())), nullptr, false);
  assert(!j.is_discarded() && "DAI quota: 响应 JSON 解析失败");
  if (!j.contains("weekly_quota") || !j.contains("used_quota") || !j["weekly_quota"].is_number_integer() || !j["used_quota"].is_number_integer()) {
    json detail = j.type_name();
    if (j.is_object()) {
      detail = json::object();
      for (const auto &[key, value] : j.items()) {
        if ((key == "weekly_quota" || key == "used_quota" || key == "code") && value.is_number())
          detail[key] = value;
        else if ((key == "msg" || key == "message" || key == "error") && value.is_string())
          detail[key] = value;
        else
          detail[key] = value.type_name();
      }
    }
    base::netlog::fail("bigquant", "quota", base::netlog::clip(detail.dump()));
    assert(false && "DAI quota: weekly_quota / used_quota 缺失或不是整数");
  }
  const Quota q{j["weekly_quota"].get<std::int64_t>(), j["used_quota"].get<std::int64_t>()};

  assert(q.weekly > 0 && "DAI quota: weekly_quota 非正");
  return q;
}

Quota preflight(Client &client) {
  const Quota q = client.quota();
  assert(q.used >= 0 && q.used <= q.weekly && "DAI quota: used 越界");
  const double left = 1.0 - static_cast<double>(q.used) / static_cast<double>(q.weekly);
  // ANSI: 绿 ≥ 50% / 黄 ≥ 20% / 红 < 20%; 阈值只管配色, 放行判定在调用方
  const char *color = left >= 0.5 ? "\033[32m" : left >= 0.2 ? "\033[33m"
                                                             : "\033[31m";
  std::cout << "[bigquant.quota] 本周剩余 " << color << std::fixed
            << std::setprecision(1) << left * 100.0 << "%\033[0m  (used "
            << q.used << " / weekly " << q.weekly << " cells)" << std::endl;
  return q;
}

} // namespace data::api::bigquant
