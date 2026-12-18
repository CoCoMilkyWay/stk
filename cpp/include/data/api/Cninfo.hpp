#pragma once

#include "base/Date.hpp"
#include "base/Http.hpp"

#include <arrow/table.h>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace data::api::cninfo {

// 巨潮资讯公告检索 hisAnnouncement — 与 bigquant / tushare::Client 对仗: 纯传输, 不知 Spec; 无凭据.
//   POST http://kHost/new/hisAnnouncement/query (表单), seDate = 一日, column=szse = 沪深京全市场; tabName = 栏 (fulltext 公告全文 / relation 投资者关系)
// 实测口径:
//   每页恒 kPage 条, 翻页序稳定; 总数按篇计 (announcementId); 一次查询至多翻 100 页 (kCap 条), 再往后不报错而是重复第 1 页
//   ⇒ 一栏一日 ≤ kCap 直接翻页; 否则按板块 (kPlates 互斥, 之和 = 全市场) → 板块 ≤ kCap 直接翻页;
//     否则按代码升序 / 降序各取前 kCap 条 (序单调稳定): 板块 ≤ 2·kCap 即齐; 仍有中段 → 中段代码的公司分批补
//     (stock = "码,orgId;…", 公司表 szse_stock.json 按 orgId 去重 (A / B 股共一个); 列表超 ~1000 字整个被忽略 ⇒ 一批 ≤ kStockChars 字);
//     公司表缺的 (纯 B 股 / 撤销的 B 股代码 / 公司债码) 代码都在两端, 由升 / 降序取到; 每级按篇去重后须恰等于该级总数 (断言)
//   同一篇在不同查询里 secCode 可能一短一长 (只股票码 ⇄ 股票 + 债券码): 留码多的那份, 其余字段须相同 (断言)
//   按 IP 限突发: 3 个请求几乎同时到即 403, 2 个不封; 全进程排成均匀的 24 req/s 跑 180s 不封; 封禁多为数秒, 连发不限速可封 ~10 分钟
//   ⇒ 节拍全进程共用 (各路各对象排同一队), 相邻请求至少隔 kGapMs; 任一请求失败, 全进程一起推迟 kRetrySeconds. 本客户端单连接
// 一行 = 一篇 (Ann): 响应原样 (名不改, 值不改), 去掉恒空的 (id / storageTime / important / batchNum / orgName / announcementTypeName /
//   secNameList / announcementContent), 逐行断言确是如此; 显示用的两列空即取所本列 (Field::orr; 空与等于所本列不分);
//   唯一解码 announcementTime (UTC 毫秒) → 北京时间 [ns] (与 BigQuant 表的 timestamp 同口径). 两栏由 announcementType 自明
//   (relation 每段都是 0120xx, 全文一段都不是; 逐行断言).
// 核对: seDate 取整月即回当月总数 (一次请求不翻页) ⇒ count 给 audit 当每栏篇数指纹.
inline constexpr const char *kHost = "www.cninfo.com.cn";
inline constexpr int kPort = 80;              // 明文 HTTP
inline constexpr int kTimeoutSeconds = 20;    // 一次请求的限时 (base/Http)
inline constexpr int kGapMs = 50;             // 全进程相邻请求的最小间隔 (20 req/s)
inline constexpr int kRetryMax = 12;          // 网络 / 非 200 / 非 JSON 的额外重试次数 (共 13 次尝试, 盖住 ~10 分钟的封禁), 之后判远端挂了
inline constexpr int kRetrySeconds = 60;      // 重试间隔
inline constexpr int kChecks = 3;             // 回包内容连续不符几次即断言 (远端口径变了)
inline constexpr int kPage = 30, kCap = 3000; // 每页条数 / 一次查询至多取到的条数 (100 页)
inline constexpr int kStockChars = 900;       // 一批公司的 stock 参数至多几字

// 一行的列 (列序 = 落盘列序): 串 / 整数 / 北京时间 [ns]; orr 非空 = 该列空即取此列
enum class Kind : std::uint8_t { Str,
                                 Int,
                                 Time };
struct Field {
  const char *name;
  Kind kind;
  const char *orr = nullptr;
};
inline constexpr Field kFields[] = {
    {"secCode", Kind::Str},                         // 挂的代码, 原样: 可为多码 ("002500,112197,112218") / 只挂债券码 / 空 (退市公司的发行人公告, orgId "-") ⇒ 对到公司走 orgId
    {"secName", Kind::Str},                         // 简称
    {"tileSecName", Kind::Str, "secName"},          // 显示名: 多为简称, 也可带标签 ("[券商公告]生物谷" = 券商代发的)
    {"orgId", Kind::Str},                           // 公司 id
    {"announcementId", Kind::Str},                  // 公告 id (唯一)
    {"announcementTitle", Kind::Str},               // 标题
    {"shortTitle", Kind::Str, "announcementTitle"}, // 短标题: 多为标题, 也可去掉首部的 "公司名：" / 尾部标点
    {"announcementTime", Kind::Time},               // 发布时刻 (历史多为 00:00)
    {"adjunctUrl", Kind::Str},                      // 附件路径 (http://static.cninfo.com.cn/ + 它)
    {"adjunctSize", Kind::Int},                     // 附件大小 [KB]
    {"adjunctType", Kind::Str},                     // 附件类型 (PDF / DOC / DOCX / …)
    {"columnId", Kind::Str},                        // 栏目码 (|| 分隔)
    {"pageColumn", Kind::Str},                      // 板块 (SZZB / SZCY / SHZB / …)
    {"announcementType", Kind::Str},                // 类型码 (|| 分隔; 巨潮的分类标签偶有错标, 只作参考)
    {"associateAnnouncement", Kind::Str},
};
inline constexpr std::size_t kFieldCount = std::size(kFields);
inline constexpr std::size_t kFieldId = 4, kFieldTime = 7, kFieldType = 13;
static_assert(std::string_view(kFields[kFieldId].name) == "announcementId" && std::string_view(kFields[kFieldTime].name) == "announcementTime" &&
              std::string_view(kFields[kFieldType].name) == "announcementType");

inline constexpr std::string_view kFulltext = "fulltext", kRelation = "relation"; // 栏: 公告全文 / 投资者关系

// 行的栏 (由类型码 announcementType 自明: 每段都是 0120xx = kRelation, 一段都不是 = kFulltext; 两样混着 → assert)
std::string_view tab_of(std::string_view type);

using Cell = std::variant<std::monostate, std::string, std::int64_t>; // null / 串 / 整数
struct Ann {
  std::array<Cell, kFieldCount> v;
  const std::string &id() const { return std::get<std::string>(v[kFieldId]); }
  std::int64_t time() const { return std::get<std::int64_t>(v[kFieldTime]); }
};

class Client {
public:
  Client();

  // 一栏一日的全部公告 (按篇去重; 逐页核对 + 逐级对总数); 远端故障 → 空, 且本对象从此判远端挂了: 其后不再发请求, 一律空 (一轮同步一路一个对象, 下轮重试).
  //   网络 / 非 200 / 非 JSON 隔 kRetrySeconds 重试 kRetryMax 次; 回包内容不符 (总数变了 / 条数不对 / 日不对 / 公司不在批内) 同一请求重发, 连续 kChecks 次 → assert
  std::optional<std::vector<Ann>> day(std::string_view tab, base::Ymd d);

  // 一栏 [lo, hi] (同月内) 的篇数: 一次请求只取总数, 不翻页 (核对用; 跨月的长区间远端静默回 0, 故限同月); 远端故障同 day
  std::optional<std::int64_t> count(std::string_view tab, base::Ymd lo, base::Ymd hi);

  using Firms = std::vector<std::pair<std::string, std::string>>; // 公司表 (代码, orgId)

private:
  // 一次请求 → 回包正文 (200 且是 JSON 对象); 全进程节拍 kGapMs, 传输失败全进程推迟 kRetrySeconds 重试, 仍不成 → 空 (判远端挂了)
  std::optional<std::string> send(base::http::Verb m, const char *target, const std::string &body);
  // 公司表 szse_stock.json (含退市), 按 orgId 去重, 代码升序; 首用才拉; 远端挂了 → nullptr
  const Firms *firms();

  base::http::Conn conn_;
  bool down_ = false;
  std::optional<Firms> firms_;
};

// 行 → 表 (列名 / 列序 / 列型 = kFields; Time = timestamp[ns])
std::shared_ptr<arrow::Table> table(const std::vector<Ann> &rows);

} // namespace data::api::cninfo
