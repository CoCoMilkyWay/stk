// Marks — 当日警示表 (风控模型的日用件, 同成本模型: 模型随缘训练 ⇄ 警示表按日更新): 模型 (beta/risk/Model.hpp) × 近期事件 → 会挂出来的事件; 在挂与否按今日现算 (beta/app/hub/RiskHub.hpp)
//   近期 = 事件日不早于库末前 horizon (模型最长的解除日) 个交易日的事件 (含库末之后、还没有窗的); 只收模型里任一池挂的条件
//   落盘 output/run/beta/risk/marks.json; 日结 (beta/app/service/MarksService.hpp) 后台默认跑: 只扫近期的公告月件 + 只读近期的 all.bar 行;
//     指纹 (库末日 / 公告 / 个股事件 / 条件表 / 模型的挂法) 不变不重算
//   读回: 坏件 = 删件同无件 (等下次日结)
#pragma once

#include "beta/risk/Model.hpp"

#include <cstdint>
#include <vector>

namespace beta::risk {

struct MarkEvent {
  uint32_t id = 0; // 全局 A 轴 id (append-only, 跨次稳定)
  uint32_t cond = 0;
  base::Ymd d = 0; // 事件日
  bool operator==(const MarkEvent &) const = default;
};
struct MarkList {
  base::Ymd end = 0;             // 库末日
  uint64_t fp = 0;               // 指纹 (list_fp)
  std::vector<MarkEvent> events; // 近期事件 (条件序)
  bool operator==(const MarkList &) const = default;
};

// 模型里最长的解除日 (交易日; 无挂的条件 = 0)
int horizon(const Model &m);
// 警示表的指纹: 库末日 × 事件源 (公告 + 个股事件 = source_fp) × 条件表 × 模型的挂法 (各池各条件的档有无 / 解除日)
uint64_t list_fp(base::Ymd end, uint64_t source, const Model &m);
// 警示表: 事件日 ≥ since 且模型里任一池挂的事件
MarkList mark_list(base::Ymd end, uint64_t fp, const Events &ev, base::Ymd since, const Model &m);

void save_list(const MarkList &l);
bool load_list(MarkList &l); // 无件 / 坏 → false

} // namespace beta::risk
