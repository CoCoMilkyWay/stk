// LiveFactor — 实盘因子 (Live → Board 各因子缓冲本的来源): 一池所选组合在今日盘中的打分与各权重的调仓名单; 回测因子引擎的同一份件, 只差源与调度
//   一池一份 LivePool, 池的 Bar 库由日内特征库 intraday::Bar (features/engine/compute/intraday/Bar.hpp) 逐分钟推进:
//     条目 = Resolver (Market 组合同一份); 实盘另不计: 叶在 Lob 库 (无逐笔) / N 元回归 (目标叶 = 标签)
//     森林 = 池内 LiveRoot 去重 → plant_forest 按层一张; CPU walk 到根即评 (同 BackendBase::eval)
//     平面 = 尾窗 W 日 (库日期轴 + 临时整日的末 W 日) + 今日已收行 拼成 [W · seg + 已收][A] (算子因果: 只走到末收行, 今日未收的行不占算力);
//       W = ⌈回看 / seg⌉ (Roots::look, 同回测前带) 且 ≥ 1 (今日尚无收行时取前一交易日末行)
//     装载 = Load 的日核 leaf_day / gate_day × 视图函数 PlanAt::of: 尾窗日 = 盘上 disk_day (同回测块 read_days) ⇄ 临时整日 = 内存 intraday::Bar (建时一次) /
//       今日 = 内存 intraday::Bar (逐拍只装新收的行; 重放即整日重装)
//     门控因果 (gate_day) ⇒ 平面每行逐位同回测; 秩 = Stat rank_x_row: 各根本层末收行 (level_closed − 1) → 已定向 r16
//   池根秩 eval ⇄ 组合打分 score 两拍: 根秩 = 池级 (各根末收行的秩 + 可成交码 + 池内有缺口的只数); 打分 = 组合级 (有秩的腿之 r16 / kRankMax 均值 = 等权分 → rank_row 池内秩;
//     实盘独有的合成, 回测各权重分账)
//   调仓名单 live_book = 一个权重 (因子, 各自的缓冲本) 的回测调仓缓冲单行核 buf_row (持仓率 M × 缓冲率 N, 满仓 K 只, 留仓优先, 封板不动):
//     前一批 = 此刻持有, 秩 = 该权重的池内秩, 可成交码 = 此刻 (intraday::Bar::tradable; 回测 = 建仓价点的 lb_entry_ok, 是标签, 盘中不可知)
//   每拍只重走今日有新收行 / intraday::Bar 重放过且今日已有收行的层; 推进 / 重放 / 缺口都没变 = 上一份 (同一指针)
#pragma once

#include "alpha/engine/portfolios/model/Entry.hpp"
#include "lib/base/thread/Exec.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace features {
struct Feature;
}
namespace features::intraday {
class Bar;
}

namespace alpha::portfolios {

using factor::stat::BufAt;
using factors::FactorLevelId;

// 一池此刻的根秩 (不可变发布)
struct LiveRanks {
  size_t rows = 0;                          // 已推进的 L_1min 行 (各层末收行 = level_closed(层, rows) − 1; −1 = 前一交易日末行)
  uint64_t replays = 0;                     // 日内特征库有重放的拍数
  size_t holes = 0;                         // 池内当日有缺口的只 (快照没盯住、分钟 K 未补到: 缺的根当无成交算, 补到即重放)
  std::vector<uint32_t> ids;                // [A] 全局 id (池 Bar 库轴, 升序)
  std::vector<std::vector<uint16_t>> r16;   // [根][A] 本层末收行的已定向秩 (kRankNone = 无)
  std::vector<std::vector<uint16_t>> order; // [根][有效资产] 秩降序, 同根各腿共用
  std::vector<uint8_t> eo;                  // [A] 此刻可成交码 (kEoBuy | kEoSell, 已按 eo_no_limit 改码)
};

// 池内根秩只依赖层与定向表达式。持有期、调仓时刻、收益口径、缓冲本不参与定秩。
struct LiveRoot {
  FactorLevelId lv;
  std::string expr;
  factor::stat::Frame frame;
  auto operator<=>(const LiveRoot &) const = default;
};
struct LiveLeg {
  std::string key, why;
  int root = -1;
  bool operator==(const LiveLeg &) const = default;
};
struct LivePortfolio {
  std::string name, pool, why;
  std::vector<LiveLeg> legs;
  bool operator==(const LivePortfolio &) const = default;
};

// 一个组合此刻的打分 (不可变发布)
struct LiveScore {
  std::string name, pool; // 组合名 / 池名
  std::string why;        // 整组合不可实时 (跨池 / 池的库不可实盘 / 无可实时权重); 空 = 可用
  std::vector<LiveLeg> legs;
  std::shared_ptr<const LiveRanks> at; // 所据的池根秩 (推进 / 轴 / 可成交码 / 缺口都在它)
  std::vector<float> score;            // [A] 等权分 (NaN = 无)
  std::vector<uint16_t> rank;          // [A] score 的池内秩 (kRankNone = 无分)
  size_t A() const { return at->ids.size(); }
  size_t find(uint32_t id) const;         // 全局 id → 下标; 不在 → A()
  float pct(size_t a) const;              // 池内分位 (1 = 最好; NaN = 无分)
  float part(size_t leg, size_t a) const; // 权重 leg 的定向分位 (NaN = 无)
};

// 组合 es 整组合不可实时的原因 (空 / 跨池 / 池不在池表); 可 → 空
std::string live_why(const std::vector<portfolios::PortfolioEntry> &es);

// 一池的实盘因子 (实盘服务的 worker 独占): 建时登记根、读好各层尾窗, 之后每拍 eval (池根秩) → 各组合 score (打分)
class LivePool {
public:
  LivePool(const features::Feature &feature, const features::intraday::Bar &bar, std::vector<LiveRoot> roots);
  ~LivePool();
  LivePool(const LivePool &) = delete;
  LivePool &operator=(const LivePool &) = delete;

  const std::vector<LiveRoot> &roots() const { return roots_; }
  // 按 bar 此刻 (holes = 池内有缺口的只) 重评; 都没变 = 上一份
  std::shared_ptr<const LiveRanks> eval(base::exec::ForkJoin &ex, size_t holes);
  std::shared_ptr<const LiveScore> score(const LivePortfolio &port, std::shared_ptr<const LiveRanks> at) const;

  struct Layer; // 一层一张森林 (实现件, 定义在 .cpp)

private:
  const features::intraday::Bar &bar_;
  std::vector<std::unique_ptr<Layer>> layers_;
  std::vector<LiveRoot> roots_; // 按层有序，根号即下标
  std::shared_ptr<const LiveRanks> last_;
};

// 实时权重 leg 的缓冲本: 此刻持有 → 满仓只数 (池内有秩只数 × M) 与调仓名单。
struct LiveBook {
  int cap = 0;
  std::vector<uint32_t> members; // 池轴下标升序
};
LiveBook live_book(const LiveScore &s, size_t leg, BufAt b, std::span<const uint32_t> held);

} // namespace alpha::portfolios
