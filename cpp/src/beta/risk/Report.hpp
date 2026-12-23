// Report — 公告风控的实验报告 (markdown, output/run/beta/risk/report.md; 每次原料 / 费率换了重写): 研究者读它挑条件 / 调关键词 / 定全文缓存
//   期 = 全期 / 样本内 (事件日 < kSplit) / 样本外 (≥ kSplit); 池 = 全市场 + 池表各子池 (features/store/Lib.hpp feature_pools)
//   一 · 各池的条件表 (按全期谷底升序): 事件数 (全 / 内 / 外) · 毛超额中位 (T+1开 / T+5 / T+20 / T+60) · 谷底 · 内外各自的谷底 · 判 (内外是否同向) ·
//        T+20 的 25% 分位与负占比 · 次日可卖 · 最优卖出的净 · 暴跌的 精度 / 提升 / 召回 (预警 · 同步 · 期内) (口径 beta/risk/Crash.hpp)
//      各池各期的暴跌: 段数 (连跌停 / 超额跌) · 基率 · 覆盖 (预警 / 同步 / 期内 / 未覆盖)
//      组合: 样本内选出的条件 (事件 ≥ kPickMin ∧ 谷底 ≤ kMidDrop) 在样本外当风控 ⇄ 全部条件当风控: 暴跌回避率 / 同步率 / 被标行占比 / 被标行前瞻超额
//   二 · 找新条件 (全市场全期): 标题模板 (去公司名前缀 / 数字 → #) 在暴跌窗里相对全体公告的提升: 未覆盖暴跌的 [s − 20, s + kDropDays − 1] ⇄ 全部暴跌的预警窗 [s − kLead, s − 2]
//      + 最深的未覆盖暴跌逐个列窗内标题
//   三 · 全文缓存候选: 标题条件里事件间分歧大 (T+20 毛超额 25% 分位远低于中位) 的 —— 标题分不开轻重, 正文才分得开
//   末尾 = 各段用时 (统计 / 暴跌 / 组合 / 找新条件)
//   顺带出各池的风控标志标定 (beta/risk/Marks.hpp mark_pool; 取各池的全期统计, 不另算)
//   算法: 每池只算一次全期路径 (页面所选池沿用页面的统计), 样本内外由 restrict 取子集重做分布; 各池各期的暴跌 / 组合共用一份资产事件索引; 公告月件只读一遍 (全体模板数按模板串指纹计)
#pragma once

#include "beta/risk/Crash.hpp"
#include "beta/risk/Marks.hpp"

#include <functional>

namespace beta::risk {

inline constexpr base::Ymd kSplit = 20210101; // 样本内外的分界 (事件日)
inline constexpr uint32_t kPickMin = 30;      // 组合入选: 样本内事件数下限

struct ReportIn {
  const Windows &w;
  const Crashes &cr;
  const features::pool::Picks *pk; // 选股表 (子池用)
  const Facts &facts;
  rule::Fee fee;
  std::function<const Bench &(features::PoolId)> bench; // 池 → 基准 (服务留存)
  const Study *have = nullptr;                          // 已算好的全期统计 (页面所选池, 同费率; 空 = 无), 其池 = have_pool
  features::PoolId have_pool = features::kAllPool;
};
// 算并写出 (进度: 步数) + 各池的标志标定 → marks ([0] = 全市场, 其后池表序); 取消 → false
bool report(const ReportIn &in, std::vector<MarkPool> &marks, const features::pool::Cancel *cancel, const features::pool::Tick &tick);

} // namespace beta::risk
