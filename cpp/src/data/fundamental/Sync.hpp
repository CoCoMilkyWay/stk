#pragma once

#include "data/fundamental/Store.hpp"

#include <string>
#include <vector>

// ============================================================================
// sync — 写侧 (与 audit 逐项对仗: Task ↔ Unit, plan ↔ plan, put(fetch) ↔ run, label ↔ label, Store ↔ Book)
//   plan(s, round) : 一张表的纯本地判定 (零网络) → Task 列表 (at 升序; 空 = 已到水位)
//   每个 Task 落盘 = put(task, fetch(clients, task)); 远端故障 (fetch → nullptr) 不落盘, 下轮 plan 照旧排到
//   Task 另一来源 = audit::repair (差异组键 → 分片槽 Replace 任务), 同走 fetch / put.
// ============================================================================
namespace data::fundamental::sync {

std::vector<Task> plan(const Spec &s, const Round &r);

// "cn_stock_status 2024-05 +[20240510..]" / "cn_stock_basic_info _meta" / "bar1m 2026-10-09"
std::string label(const Task &t);

} // namespace data::fundamental::sync
