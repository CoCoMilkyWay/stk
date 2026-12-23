// 风控模型 — 各池的标定: 条件 → 档 / 次日危险 / 最大跌幅 / 解除日 (标的前的牌 beta/gui/RiskBadge.hpp 按它画)
//   训练 (beta/risk/Fit.hpp): 各池的全期事件研究 (beta/risk/Study.hpp) → 标定; 全市场计入不足 kMinEvents 或强度弱的条件不挂 (tier = −1);
//     解除日 = 事件日后第几个交易日风险解除 (CondStat::release 的期限; 期限末仍未解除 = kMaxDays)
//   日用 (beta/risk/Marks.hpp): 模型 × 近期事件 → 当日警示表; 在挂与否按今日现算 (beta/app/hub/RiskHub.hpp)
//   落盘 output/beta/risk.json (disk::RiskModel): 条件名 (读回时与条件表对不上 = 作废) + 各池标定 + 训练样本
#pragma once

#include "beta/risk/Study.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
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
struct Model {
  std::vector<std::string> conds; // 条件名
  std::vector<MarkPool> pools;    // [0] = 全市场, 其后池表序
  struct Sample {
    base::Ymd first = 0, last = 0; // 库区间
    std::size_t docs = 0, events = 0;
    bool operator==(const Sample &) const = default;
  } sample;
  bool operator==(const Model &) const = default;
};

// 池 pool 的标定 ← 该池的全期统计
MarkPool mark_pool(std::string pool, const Study &st);
Model model(std::vector<MarkPool> pools, Model::Sample sample);

std::optional<Model> load(); // 无件 / 坏 / 条件表变了 → 无
void save(const Model &m);
// 盘上当前的模型 (件的有无 / 写时刻变即重读; 训练落盘后下一次取即新); 无件 / 读不成 → 空
std::shared_ptr<const Model> cur();
// 当前模型的代号 (件每变一次 +1; 进程内): 依风控模型的结果把它放进键, 重训即失效
uint64_t cur_gen();

} // namespace beta::risk
