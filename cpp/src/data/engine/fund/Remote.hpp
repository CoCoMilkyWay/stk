#pragma once

#include "data/engine/api/Bigquant.hpp"
#include "data/engine/api/Cninfo.hpp"
#include "data/engine/api/Tushare.hpp"
#include "data/engine/fund/Spec.hpp"
#include "lib/base/net/NetRx.hpp"

#include <arrow/table.h>

#include <memory>
#include <string>
#include <string_view>
#include <variant>

namespace data::fund {

// ============================================================================
// Remote — 一路一个 Client (轨号与 Spec::src 同序), 连接与远端故障判定各路自持。
//   fetch(client, task): 断言 Task 形状 → 远端查询 → Table → 剥 Spec::drop; Tushare / 巨潮远端故障 → nullptr
//
// 落盘行序: Bq Month / Meta 按 vd (按日成块), Daily 按 (资产键, vd) (日文件内逐资产成段), vd 空不定; Cn 按 (vd, announcementId)
// 配额: Bq 每条查询收成一格 (bigquant::Client::query), 1 cell / 条, 与行列数无关
// ============================================================================
using Client = std::variant<api::bigquant::Client, api::tushare::Client, api::cninfo::Client>;

struct Endpoint {
  base::netrx::Peer peer;
  Client (*connect)();
};
inline constexpr Endpoint kEndpoints[kTracks] = {
    {{api::bigquant::kHost, api::bigquant::kPort}, [] { return Client(std::in_place_index<kTrackBq>); }},
    {{api::tushare::kHost, api::tushare::kPort}, [] { return Client(std::in_place_index<kTrackTu>); }},
    {{api::cninfo::kHost, api::cninfo::kPort}, [] { return Client(std::in_place_index<kTrackCn>); }},
};

std::shared_ptr<arrow::Table> fetch(Client &c, const Task &t);

// ============================================================================
// DAI SQL 唯一构造点 — fetch 与 audit 只差 SELECT 什么、尾部接什么:
//   fetch  = select(s, "*", t.w)
//   schema = select(s, "*", w, " LIMIT 0")
//   指纹   = select(s, group_expr(g) AS g, .., w, " GROUP BY 1")
//
// 窗口谓词: vd ∈ [w.lo, w.hi]; Shape::Daily (vd 为分钟时间戳) 为 [w.lo, w.hi + 1);
//   Snap::Day 再只留每个分片窗口内 MIN (Month, 子查询按月分组) / MAX (Meta, 整窗) 那天.
// Prune::Partition 附服务端裁剪 filters {"date": [lo, hi]}; Where 空.
// ============================================================================
api::bigquant::Query select(const Spec &s, std::string_view cols, Window w, std::string_view tail = {});

// SQL 标识符加双引号 (select 与 audit 指纹列共用)
std::string ident(std::string_view c);

// g 级组键的 SQL 表达式 (INTEGER, 与本地 group_of 逐值同形)
std::string group_expr(const Spec &s, Grain g);

} // namespace data::fund
