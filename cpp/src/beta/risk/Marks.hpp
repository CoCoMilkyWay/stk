// Marks — 风控标志簿 (Board / NAV / ASSET 标的前风控标志的底): 各池的标定 + 近期事件; 在挂与否按今日现算 (beta/app/RiskHub.hpp)
//   标定 (一池一份, 取自实验报告里该池的全期统计): 条件 → 档 / 次日危险 / 最大跌幅 / 解除日; 全市场计入不足 kMinEvents 或强度弱的条件不挂 (tier = −1)
//     解除日 = 事件日后第几个交易日风险解除 (CondStat::release 的期限; 期限末仍未解除 = kMaxDays)
//   近期事件 = 事件日不早于库末前 kMaxDays 个交易日的全部事件 (含库末之后、还没有窗的)
//   落盘 output/run/beta/risk/marks.json: Risk 页算完报告即写; 开程序读回 (坏件 / 条件表变了 = 删件同无件, 等下次 Risk 页重算)
#pragma once

#include "beta/risk/Study.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace beta::risk {

struct MarkCond {
  int tier = -1;       // Strength (−1 = 不挂)
  bool danger = false; // 次日危险
  float drop = 0.0f;   // 最大跌幅 (挂的才有)
  int release = 0;     // 解除日: 事件日后第几个交易日
  bool operator==(const MarkCond &) const = default;
};
struct MarkPool {
  std::string pool;            // 池名 (features::store::PoolDef::name)
  std::vector<MarkCond> conds; // [条件]
  bool operator==(const MarkPool &) const = default;
};
struct MarkEvent {
  uint32_t id = 0; // 全局 A 轴 id (append-only, 跨次稳定)
  uint32_t cond = 0;
  base::Ymd d = 0; // 事件日
  bool operator==(const MarkEvent &) const = default;
};
struct MarkBook {
  std::vector<std::string> conds; // 条件名 (读回时与条件表对不上 = 作废)
  std::vector<MarkPool> pools;    // [0] = 全市场
  std::vector<MarkEvent> events;  // 近期事件 (条件序)
  bool operator==(const MarkBook &) const = default;
};

// 池 pool 的标定 ← 该池的全期统计
MarkPool mark_pool(std::string pool, const Study &st);
// 簿: 各池标定 + 事件日 ≥ since 的事件
MarkBook mark_book(std::vector<MarkPool> pools, const Events &ev, base::Ymd since);
void save_marks(const MarkBook &b);
bool load_marks(MarkBook &b); // 无件 / 坏 / 条件表变了 → false

} // namespace beta::risk
