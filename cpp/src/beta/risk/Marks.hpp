// Marks — 风控标志 (Board / NAV / ASSET 标的前) 的两件底, 同 Alpha 的成本模型: 模型随缘更新 ⇄ 当日警示表按日更新; 在挂与否按今日现算 (beta/app/RiskHub.hpp)
//   模型 MarkModel (output/run/beta/risk/model.json): 各池的标定 —— 条件 → 档 / 次日危险 / 最大跌幅 / 解除日, 取自实验报告里该池的全期统计;
//     全市场计入不足 kMinEvents 或强度弱的条件不挂 (tier = −1); 解除日 = 事件日后第几个交易日风险解除 (CondStat::release 的期限; 期限末仍未解除 = kMaxDays).
//     Risk 页算完报告即写
//   警示表 MarkList (output/run/beta/risk/marks.json): 近期事件 = 事件日不早于库末前 kMaxDays 个交易日的全部事件 (含库末之后、还没有窗的);
//     日结 (beta/app/MarksService.hpp) 后台默认跑: 只扫近期的公告月件 + 只读近期的 all.bar 行; 指纹 (库末日 / 公告 / 个股事件 / 条件表) 不变不重算
//   两件读回: 坏件 / 条件表变了 = 删件同无件 (模型等下次 Risk 页重算, 警示表等下次日结)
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
struct MarkModel {
  std::vector<std::string> conds; // 条件名 (读回时与条件表对不上 = 作废)
  std::vector<MarkPool> pools;    // [0] = 全市场
  bool operator==(const MarkModel &) const = default;
};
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

// 池 pool 的标定 ← 该池的全期统计
MarkPool mark_pool(std::string pool, const Study &st);
MarkModel mark_model(std::vector<MarkPool> pools);
// 警示表的指纹: 库末日 × 事件源 (公告 + 个股事件 = source_fp) × 条件表
uint64_t list_fp(base::Ymd end, uint64_t source);
// 警示表: 事件日 ≥ since 的事件
MarkList mark_list(base::Ymd end, uint64_t fp, const Events &ev, base::Ymd since);

void save_model(const MarkModel &m);
bool load_model(MarkModel &m); // 无件 / 坏 / 条件表变了 → false
void save_list(const MarkList &l);
bool load_list(MarkList &l); // 无件 / 坏 → false

} // namespace beta::risk
