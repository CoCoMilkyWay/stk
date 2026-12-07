// LiveFactor — 实盘因子 (Live → Board 的因子列 / 因子名单的来源): 一个组合在今日盘中的打分; 回测因子引擎的同一份件, 只差源与调度
//   一组合 = 一池 (各条目同池, 否则整组合不可实时); 池的 Bar 库由实盘特征 LiveBar (worker/live/LiveBar.hpp) 逐分钟推进
//   与回测逐件同形:
//     条目 = ResolvePortfolio (Market 组合同一份: 文件 / 权重已不在 / 持有期不在该层 → 不计); 实盘另不计: 叶在 Lob 库 (无逐笔) / N 元回归 (目标叶 = 标签)
//     森林 = Roots (规范串 × 口径去重) → plant_forest, 按层一张; CPU walk 到根即评 (同 BackendBase::eval)
//     平面 = 尾窗 W 日 (盘上, 建时一次读好) + 今日 (已收的行; 未收的行无效) 拼成 [(W + 1) · seg][A];
//       W = ⌈回看 / seg⌉ (Roots::look, 同回测前带) 且 ≥ 1 (今日尚无收行时取前一交易日末行): 今日各行与整段历史上算的逐位相同
//     装载 = Load 的日核 leaf_day / gate_day: 尾窗日 view = PlanAt::disk (同回测块装载) ⇄ 今日 view = LiveBar::col (as-of 落前一交易日 → 库末日格)
//     门控 = cs_valid ∧ 已有成交行 (gate_day): 今日只看到此刻 (回测看整日: 首笔成交之前的行可能不同, 停牌整日的两者同)
//     秩 = Stat 的 rank_x_row (KeyX{根值, 有效位, 门控} × 口径 × 方向): 各权重本层末收行 → 已定向 r16 (CS 池内精确并列均秩 / TS 直接量化; 全并列或不足 2 只 = 无分)
//   打分: 有分的权重之 r16 / kRankMax 均值 = 等权分 → 再 rank_row → 池内分位 rank (1 = 最好; 进 / 出阈值都按它)
//   每拍只重走今日有新收行 / LiveBar 重放过的层; 都没变 = 上一份 (同一指针)
#pragma once

#include "gui/engine/services/PortfolioService.hpp" // PortfolioEntry / PortfolioItem
#include "misc/date.hpp"
#include "misc/exec.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

struct Feature;
class LiveBar;

namespace GUI::Engine {

// 一个权重 (组合条目) 的实盘口径
struct LiveLeg {
  PortfolioItem it; // 条目解析 (missing = 不计的原因; 空 = 参与打分)
  int row = -1;     // 取的是本层今日第几行 (-1 = 前一交易日末行)
};

// 一个组合此刻的打分 (不可变发布)
struct LiveScore {
  std::string name, pool; // 组合名 / 池名
  std::string why;        // 整组合不可实时 (跨池 / 池的库不可实盘 / 无可实时权重); 空 = 可用
  std::vector<LiveLeg> legs;
  misc::Ymd date = 0;
  size_t rows = 0;            // 已推进的 L_1min 行
  uint64_t replays = 0;       // 实盘特征重放次数
  std::vector<uint32_t> ids;  // [A] 全局 id (池 Bar 库轴, 升序)
  std::vector<float> part;    // [legs × A] 各权重的定向分位 (NaN = 无: 不在池 / 无值 / 不计)
  std::vector<float> score;   // [A] 等权分 (NaN = 无)
  std::vector<float> rank;    // [A] score 的池内分位 (1 = 最好; NaN = 无分)
  size_t find(uint32_t id) const; // 全局 id → 下标; 不在 → ids.size()
  float part_of(size_t leg, size_t a) const { return part[leg * ids.size() + a]; }
};

// 组合 es 整组合不可实时的原因 (空 / 跨池); 可 → 空
std::string live_why(const std::vector<PortfolioEntry> &es);

// 一个组合的实盘评估 (实盘服务的 worker 独占): 建时读好尾窗, 之后每拍 eval
class LivePortfolio {
public:
  // es 须 live_why 为空, bar 是该池 Bar 库的实盘特征 (活过本对象)
  LivePortfolio(const Feature &feature, std::string name, const std::vector<PortfolioEntry> &es, const LiveBar &bar);
  ~LivePortfolio();
  LivePortfolio(const LivePortfolio &) = delete;
  LivePortfolio &operator=(const LivePortfolio &) = delete;

  // 按 bar 此刻重评; 都没变 = 上一份
  std::shared_ptr<const LiveScore> eval(misc::exec::ForkJoin &ex);

  struct Layer; // 一层一张森林 (实现件, 定义在 .cpp)

private:
  const LiveBar &bar_;
  LiveScore base_; // 名 / 池 / 权重 (含各层末收行) / 轴: 每份打分由它抄
  std::vector<std::unique_ptr<Layer>> layers_;
  std::vector<float> part_; // [legs × A]
  std::shared_ptr<const LiveScore> last_;
};

} // namespace GUI::Engine
