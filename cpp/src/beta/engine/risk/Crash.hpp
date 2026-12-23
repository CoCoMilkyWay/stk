// Crash — 暴跌段 (反向看风控: 先找出全部暴跌, 再看暴跌之前有哪些条件触发过)
//   暴跌起点 s (行) = 下两判据任一首次成立之处 (s − 1 在市):
//     连跌停 = 行 s, s + 1 连续两个交易日收盘封跌停 (Tape kLimitDown; 中间停牌不算连续)
//     超额跌 = 行 s − 1 收盘 → s + kDropDays − 1 收盘的后复权收益 − 同期全A在市成员的中位 ≤ kDropExcess
//   同股一段起跌后 kDedupDays 个交易日内不另起; 段的类 = 起点起 kDropDays 日内成立过的判据; 深度 = 自 s − 1 收盘起 kAhead 日内后复权累计收益的谷底 (不减基准)
//   条件 × 暴跌 (事件的基准行 b, 见 beta/engine/risk/Study.hpp; 同股):
//     精度 = 计入的事件里 [b + 1, b + kAhead] 内起跌的占比; 基率 = 池内 (资产, 行) 里其后 kAhead 日内起跌的占比; 提升 = 精度 / 基率
//     召回按事件相对起点分三类: 预警 b ∈ [s − kLead, s − 2] (反应日在起跌之前) / 同步 b = s − 1 (反应日即起跌日) / 期内 b ∈ [s, s + kDropDays − 1]
//     暴跌的覆盖 = 任一条件的最早一类; 都没有 = 未覆盖 (找新条件的线索)
//   组合 (一组条件当风控): 各条件的事件起其标记日数 hold (Cond.hpp) 内 (行 b + 1 … b + hold) 标为回避 → 暴跌的回避率 (预警窗 b ∈ [s − hold, s − 2]) / 同步率
//     ⇄ 代价 = 池内被标行占比 + 被标行的前瞻 kAhead 日超额均值
//   池 / 期: 暴跌按起点前一行 s − 1 的池成员 (同 Study 的池筛) 与起点日所在期计; 事件不按池筛 (同股的事件都算)
#pragma once

#include "beta/engine/risk/Fact.hpp"
#include "beta/engine/risk/Study.hpp"
#include "lib/base/container/Csr.hpp"

#include <array>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

namespace beta::risk {

inline constexpr int kDropDays = 5;
inline constexpr float kDropExcess = -0.20f;
inline constexpr int kAhead = 20;
inline constexpr int kLead = 60;

enum CrashKind : uint8_t { kCrashLimit = 1,  // 连跌停
                           kCrashDrop = 2 }; // 超额跌
struct Crash {
  uint16_t a = 0;   // all.bar 轴下标
  int32_t s = 0;    // 起点行
  uint8_t kind = 0; // CrashKind 位
  float depth = 0.0f;
};
struct Crashes {
  std::shared_ptr<const Tape> tape;
  std::vector<Crash> list; // (资产, 起点) 升序
};
std::shared_ptr<const Crashes> crashes(std::shared_ptr<const Tape> tp);

// 召回的类
enum Lead : int { kLeadWarn, // 预警
                  kLeadSync, // 同步
                  kLeadIn,   // 期内
                  kLeads };

// 单池全期的条件表
struct CondCrash {
  uint32_t events = 0, hit = 0; // 计入的事件 / 其后 kAhead 日内起跌的
  uint32_t lead[kLeads] = {};   // 召回: 各类里有本条件事件的暴跌数
};
struct Guard {                  // 组合的回避
  uint32_t avoid = 0, sync = 0; // 暴跌: 预警窗 (各条件的 hold) 内有组内事件 / 只有同步
  uint64_t rows = 0, flagged = 0;
  double fwd = 0.0; // 被标行的前瞻 kAhead 日收益 − 同行池内均值, 之和 (/ fwd_n = 均值)
  uint64_t fwd_n = 0;
};
struct CrashStat {
  uint32_t n = 0, limit = 0, drop = 0; // 暴跌 / 其中连跌停 / 超额跌
  uint64_t rows = 0, pre = 0;          // 池内行 / 其后 kAhead 日内起跌的行 (基率 = pre / rows)
  uint32_t cover[kLeads] = {};         // 最早一类
  uint32_t bare() const { return n - cover[kLeadWarn] - cover[kLeadSync] - cover[kLeadIn]; }
  Guard selected, every; // 样本内选 ⇄ 全部
  float base() const { return rows ? static_cast<float>(static_cast<double>(pre) / static_cast<double>(rows)) : kNaN; }
};

// 训练期共用: 逐格前瞻与全条件标记, 各暴跌的去重 (条件, 召回类)。
struct CrashIndex {
  std::vector<uint8_t> flags;
  base::Csr<std::pair<CondId, Lead>> leads;
};
struct CrashReport {
  std::array<CrashStat, kPeriodN> by_period;
  std::vector<CondCrash> conds; // 条件表只读全期
  std::vector<uint32_t> bare;   // 只留全市场全期未覆盖的暴跌下标, 深度升序
};
CrashIndex crash_index(const Crashes &cr, const Windows &w);
CrashReport crash_report(const Crashes &cr, const Windows &w, const CrashIndex &index, const Study &full, const std::vector<bool> &pick,
                         const features::pool::Picks *pk, features::PoolId p);

} // namespace beta::risk
