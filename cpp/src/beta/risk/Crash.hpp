// Crash — 暴跌段 (反向看风控: 先找出全部暴跌, 再看暴跌之前有哪些条件触发过)
//   暴跌起点 s (行) = 下两判据任一首次成立之处 (s − 1 在市):
//     连跌停 = 行 s, s + 1 连续两个交易日收盘封跌停 (Tape kLimitDown; 中间停牌不算连续)
//     超额跌 = 行 s − 1 收盘 → s + kDropDays − 1 收盘的后复权收益 − 同期全A在市成员的中位 ≤ kDropExcess
//   同股一段起跌后 kDedupDays 个交易日内不另起; 段的类 = 起点起 kDropDays 日内成立过的判据; 深度 = 自 s − 1 收盘起 kAhead 日内后复权累计收益的谷底 (不减基准)
//   条件 × 暴跌 (事件的基准行 b, 见 beta/risk/Study.hpp; 同股):
//     精度 = 计入的事件里 [b + 1, b + kAhead] 内起跌的占比; 基率 = 池内 (资产, 行) 里其后 kAhead 日内起跌的占比; 提升 = 精度 / 基率
//     召回按事件相对起点分三类: 预警 b ∈ [s − kLead, s − 2] (反应日在起跌之前) / 同步 b = s − 1 (反应日即起跌日) / 期内 b ∈ [s, s + kDropDays − 1]
//     暴跌的覆盖 = 任一条件的最早一类; 都没有 = 未覆盖 (找新条件的线索)
//   组合 (一组条件当风控): 各条件的事件起其标记日数 hold (Cond.hpp) 内 (行 b + 1 … b + hold) 标为回避 → 暴跌的回避率 (预警窗 b ∈ [s − hold, s − 2]) / 同步率
//     ⇄ 代价 = 池内被标行占比 + 被标行的前瞻 kAhead 日超额均值
//   池 / 期: 暴跌按起点前一行 s − 1 的池成员 (同 Study 的池筛) 与起点日所在期计; 事件不按池筛 (同股的事件都算)
#pragma once

#include "beta/risk/Fact.hpp"
#include "beta/risk/Study.hpp"

#include <cstdint>
#include <memory>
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
  base::Csr<uint32_t> of;  // [资产] → list 下标 (起点升序)
};
std::shared_ptr<const Crashes> crashes(std::shared_ptr<const Tape> tp);

// 召回的类
enum Lead : int { kLeadWarn, // 预警
                  kLeadSync, // 同步
                  kLeadIn,   // 期内
                  kLeads };

// 一个 (池, 期) 的统计
struct CondCrash {
  uint32_t events = 0, hit = 0; // 计入的事件 / 其后 kAhead 日内起跌的
  uint32_t lead[kLeads] = {};   // 召回: 各类里有本条件事件的暴跌数
};
struct Guard {                  // 组合的回避
  uint32_t avoid = 0, sync = 0; // 暴跌: 预警窗 (各条件的 hold) 内有组内事件 / 只有同步
  uint64_t rows = 0, flagged = 0;
  double fwd = 0.0; // 被标行的前瞻 kAhead 日收益 − 同行池内均值, 之和 (/ flagged = 均值)
  uint64_t fwd_n = 0;
};
struct CrashStat {
  uint32_t n = 0, limit = 0, drop = 0; // 暴跌 / 其中连跌停 / 超额跌
  uint64_t rows = 0, pre = 0;          // 池内行 / 其后 kAhead 日内起跌的行 (基率 = pre / rows)
  uint32_t cover[kLeads] = {};         // 最早一类
  std::vector<uint32_t> bare;          // 未覆盖的暴跌 (list 下标, 深度升序)
  std::vector<CondCrash> conds;        // [条件]
  float base() const { return rows ? static_cast<float>(static_cast<double>(pre) / static_cast<double>(rows)) : kNaN; }
};
// 各资产的事件 (基准行, 条件), 基准行升序; 不在库内的不收 (crash_stat / guard 共用, 一份窗建一次)
using AssetEvents = base::Csr<std::pair<int32_t, CondId>>;
AssetEvents asset_events(const Windows &w);
// 池 p (pk 空 = 全市场) 期 [lo, hi] (事件日 / 起点日; 0 = 不限); 精度只数 st 计入的事件 (同池同期的 Study)
CrashStat crash_stat(const Crashes &cr, const Windows &w, const AssetEvents &evs, const Study &st, const features::pool::Picks *pk, features::PoolId p, base::Ymd lo,
                     base::Ymd hi);
// 条件组 in [条件] 当风控的回避 (池 / 期同上)
Guard guard(const Crashes &cr, const Windows &w, const AssetEvents &evs, const std::vector<bool> &in, const features::pool::Picks *pk, features::PoolId p, base::Ymd lo,
            base::Ymd hi);

} // namespace beta::risk
