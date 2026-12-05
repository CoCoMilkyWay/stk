#include "api/bigquant/client.hpp"

#include "misc/netlog.hpp"
#include "yyjson/yyjson.h"

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/flight/api.h>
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

namespace bigquant {

namespace flight = arrow::flight;

namespace {

constexpr int kAuthTries = 3; // 握手至多尝试次数
constexpr int kAuthWait = 1;  // 握手重试间隔 [s]

// 构造 DAI Flight ticket JSON. yyjson 比手拼字符串安全 (escape 自动处理).
std::string build_ticket_json(std::string_view sql, const Filters &filters) {
  yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
  yyjson_mut_val *root = yyjson_mut_obj(doc);
  yyjson_mut_doc_set_root(doc, root);

  yyjson_mut_obj_add_strncpy(doc, root, "sql", sql.data(), sql.size());
  yyjson_mut_obj_add_bool(doc, root, "full_db_scan", false);

  yyjson_mut_val *fil_obj = yyjson_mut_obj(doc);
  for (auto &[k, vs] : filters) {
    yyjson_mut_val *arr = yyjson_mut_arr(doc);
    for (auto &v : vs) {
      yyjson_mut_arr_add_strncpy(doc, arr, v.data(), v.size());
    }
    yyjson_mut_obj_add_val(doc, fil_obj, k.c_str(), arr);
  }
  yyjson_mut_obj_add_val(doc, root, "filters", fil_obj);
  yyjson_mut_obj_add_null(doc, root, "params");

  size_t len = 0;
  char *out = yyjson_mut_write(doc, 0, &len);
  assert(out);
  std::string s(out, len);
  std::free(out);
  yyjson_mut_doc_free(doc);
  return s;
}

// 任何 arrow::Status / arrow::Result 失败一律 assert; 错误信息经 netlog 写 stderr.
template <typename T>
T unwrap(arrow::Result<T> &&r, const char *what) {
  if (!r.ok()) {
    netlog::fail("bigquant", what, r.status().ToString());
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

  flight::FlightClientOptions opts = flight::FlightClientOptions::Defaults();
  // grpc.max_metadata_size: 与 SDK 一致 (默认 8KB 会被 JWT + custom headers 撑爆).
  opts.generic_options.emplace_back(
      std::string("grpc.max_metadata_size"),
      std::variant<int, std::string>(static_cast<int>(
          kGrpcMaxMetadataSize)));

  auto client_r = flight::FlightClient::Connect(loc, opts);
  flight_ = unwrap(std::move(client_r), "FlightClient::Connect");

  // ak 作 username, sk 作 password; server 返回 ("authorization", "Bearer <JWT>") 头对.
  // server 只验头即回 token 并收流, 偶抢在客户端 WritesDone 之前 → Internal "Could not finish writing before closing";
  // 故握手有限重试, 真故障 kAuthTries 次内照样 assert
  flight::FlightCallOptions empty;
  auto auth_r = flight_->AuthenticateBasicToken(empty, ak_, sk_);
  for (int i = 1; i < kAuthTries && !auth_r.ok(); ++i) {
    netlog::retry("bigquant", "AuthenticateBasicToken", auth_r.status().ToString(), i - 1, kAuthWait);
    std::this_thread::sleep_for(std::chrono::seconds(kAuthWait));
    auth_r = flight_->AuthenticateBasicToken(empty, ak_, sk_);
  }
  flight_auth_ = unwrap(std::move(auth_r), "AuthenticateBasicToken");
  assert(!flight_auth_.first.empty() && !flight_auth_.second.empty());
}

std::shared_ptr<arrow::Table> Client::query(const Query &q) {
  ensure_flight();

  std::string ticket_json = build_ticket_json(pack(q), q.filters);

  flight::FlightCallOptions opts;
  opts.headers.emplace_back(flight_auth_.first, flight_auth_.second);

  flight::Ticket ticket{ticket_json};
  auto reader_r = flight_->DoGet(opts, ticket);
  std::unique_ptr<flight::FlightStreamReader> reader =
      unwrap(std::move(reader_r), "DoGet");

  auto table_r = reader->ToTable();
  std::shared_ptr<arrow::Table> table = unwrap(std::move(table_r), "FlightStreamReader::ToTable");
  assert(table);
  return unpack(*table);
}

Quota Client::quota() {
  ensure_flight();

  flight::FlightCallOptions opts;
  opts.headers.emplace_back(flight_auth_.first, flight_auth_.second);

  flight::Action action{"quota", arrow::Buffer::FromString("")};
  auto stream_r = flight_->DoAction(opts, action);
  std::unique_ptr<flight::ResultStream> stream =
      unwrap(std::move(stream_r), "DoAction(quota)");

  auto res_r = stream->Next();
  std::unique_ptr<flight::Result> res =
      unwrap(std::move(res_r), "ResultStream::Next");
  assert(res && res->body && "DAI quota: 空响应");

  yyjson_doc *doc =
      yyjson_read(reinterpret_cast<const char *>(res->body->data()),
                  static_cast<std::size_t>(res->body->size()), 0);
  assert(doc && "DAI quota: 响应 JSON 解析失败");
  yyjson_val *root = yyjson_doc_get_root(doc);
  yyjson_val *w = yyjson_obj_get(root, "weekly_quota");
  yyjson_val *u = yyjson_obj_get(root, "used_quota");
  assert(w && u && "DAI quota: 响应缺 weekly_quota / used_quota");
  Quota q{yyjson_get_sint(w), yyjson_get_sint(u)};
  yyjson_doc_free(doc);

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

} // namespace bigquant
