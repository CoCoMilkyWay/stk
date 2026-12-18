#pragma once

#include <arrow/table.h>

#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace data::api::tushare {

// 请求参数 {key, value}; 值一律字符串 (日期 "YYYYMMDD")
using Params = std::vector<std::pair<std::string, std::string>>;

// 一次查询 (值类型) — 与 bigquant::Query 对仗
//   api:    接口名 (api_name)
//   params: 请求参数
//   num:    声明为 double 的列, 其余 → string (见 Client::query)
//   per_min: 该接口每分钟至多发几次 (进程内同接口共用节拍); 0 = 不控速
struct Query {
  std::string api;
  Params params;
  std::vector<std::string> num;
  int per_min = 0;
};

// Tushare HTTP 客户端 — 与 bigquant::Client 对仗: 纯传输, 不知 Spec.
// pro token; *_vip 接口需 5000+ 积分
inline constexpr const char *kToken = "6b5ea435a4626b1eeedefb2115bcf9e84fc64a0d212d21cf2be03d54";
inline constexpr const char *kHost = "api.tushare.pro";
inline constexpr int kPort = 80;           // 明文 HTTP, 不走 TLS
inline constexpr int kTimeoutSeconds = 60; // 一次请求的限时 (base/Http); range 接口序列化耗时可达 20s
inline constexpr int kProbeSeconds = 5;    // 探活 (trade_cal 一日) 的整体时长: 网关挂着时 vip 接口要拖到 60s 才回 504, 探活先短路
inline constexpr int kRetryMax = 4;        // 频率超限的额外重试次数 (共 5 次尝试), 线性间隔
inline constexpr int kRetryIntervalSeconds = 30;
inline constexpr int kWidth = 8; // batch 并发路数 (单条 ~0.1s 为往返延迟; 分钟限额由 Query::per_min 控速, 偶发超限由重试吸收)

class Client {
public:
  // 缺省构造: token 取 kToken
  Client();
  // 显式指定 (测试 / 多账号切换)
  explicit Client(std::string token);

  // POST http://api.tushare.pro
  // body = {api_name, token, params, fields:""} — 始终拉默认显示列 (默认隐藏列无需求).
  // 响应 data.{fields, items} → arrow::Table (0 行 → 0 行表, schema 仍完整):
  //   num 内的列 → double, 其余 → string. 不按数据推断: 全 null 列无从推断, 同一列会跨调用漂移.
  //   num 声明的列必须出现在响应 fields 里 (拼错 / API 改名立刻暴露).
  // 本对象首个 query / batch 先探活 (kProbeSeconds 内一条 trade_cal), 不通即判远端挂了.
  // 远端故障 (解析不了域名 / 连不上 / 读写超时 / HTTP 5xx / 回包非 JSON / code ≥ 50000) 不重发不等 → nullptr, 且本对象从此判远端挂了:
  //   其后的 query / batch 不再发请求, 一律 nullptr (一轮同步一路一个对象, 下轮重试). 频率超限 (40203) 隔 kRetryIntervalSeconds 重试; 其它 code != 0 → assert.
  std::shared_ptr<arrow::Table> query(const Query &q);
  // 一批 query 至多 kWidth 路并发 (每工作线程复用一条 HTTP/1.1 keep-alive 连接), 结果按 qs 原序 (远端故障的位置为 nullptr); tick(已完成条数) 每完成一条调一次
  std::vector<std::shared_ptr<arrow::Table>> batch(const std::vector<Query> &qs, const std::function<void(std::size_t)> &tick = {});

private:
  bool alive(); // 首次调用探活 (此后只读 down_)
  std::string token_;
  std::once_flag probed_;
  std::atomic<bool> down_{false}; // 远端挂了 (见 query)
};

} // namespace data::api::tushare
