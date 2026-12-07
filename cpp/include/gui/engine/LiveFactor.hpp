// LiveFactor — 实盘因子 (Live → Board 的因子列 / 因子调仓的来源): 一个组合在今日盘中的打分
//   一组合 = 一池 (各条目同池, 否则整组合不可实时); 池的 Bar 库由实盘特征 LiveBar (worker/live/LiveBar.hpp) 逐分钟推进
//   按因子层分组, 一层一张森林 (build_forest keep_roots; CPU 后端, 与 Run / Inspect 同一份 walk)
//   平面 = 尾窗日 (盘上, 建时一次读好) + 今日 (LiveBar 张量, 已收的行) 拼成 [(W + 1) · seg][A]; 今日未收的行无效
//     尾窗日数 W = 各根回看行数 (沿 DAG 的最长回看链: ROLL d + 1 / EXPO kMaxD / EXPAND 一段) 折日 + 1: 今日各行与整段历史上算的逐位相同
//     每拍 (该层今日有新收行 / LiveBar 重放过) 整段重走一遍, 取各根末收行 (今日尚无收行 = 前一交易日末行)
//   叶 = 同 load_x: 源 (库, 层, 盘后) 按 level_asof 投影到本层行, keep(门控, vt, 值); as-of 落前一交易日 → LiveBar 的库末日格
//   门控 (CS 算子的池 g) = 同 load_y gate_day: cs_valid ∧ 当日有成交行; 今日只看到此刻 (回测看整日: 首笔成交之前的行可能不同, 停牌整日的两者同)
//   打分: 各权重末收行的值 → 定向分位 (CS 口径 = 池内精确并列均秩分位, TS 口径 = 根 TsRankRoll 的值本身; sign = −1 → 1 − 分位)
//     → 等权分 = 有分位的权重之均值 → 池内分位 rank (1 = 最好; 进 / 出阈值都按它)
//   不可实时 (该权重不计): 叶在 Lob 库 (实盘无逐笔) / 有 N 元回归 (要标签) / 规范串在因子文件里已不在
#pragma once

#include "factor/Stat/Contract.hpp"
#include "gui/engine/services/PortfolioService.hpp" // PortfolioEntry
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
  PortfolioEntry e;
  std::string name; // 因子文件名 (不带 .json)
  factor::stat::Frame frame = factor::stat::Frame::CS;
  std::string why; // 不可实时的原因; 空 = 参与打分
  int row = -1;    // 取的是本层今日第几行 (-1 = 前一交易日末行)
};

// 一个组合此刻的打分 (不可变发布)
struct LiveScore {
  std::string name, pool; // 组合名 / 池名
  std::string why;        // 整组合不可实时 (跨池 / 库未续算到前一交易日 / 无可实时权重); 空 = 可用
  std::vector<LiveLeg> legs;
  misc::Ymd date = 0;
  int sec = 0;                // 行情时刻 [当日秒]
  size_t rows = 0;            // 已推进的 L_1min 行
  uint64_t replays = 0;       // 实盘特征重放次数
  std::vector<uint32_t> ids;  // [A] 全局 id (池 Bar 库轴, 升序)
  std::vector<float> part;    // [legs × A] 各权重的定向分位 (NaN = 无: 不在池 / 无值)
  std::vector<float> score;   // [A] 等权分 (NaN = 无)
  std::vector<float> rank;    // [A] score 的池内分位 (1 = 最好; NaN = 无分)
  size_t find(uint32_t id) const; // 全局 id → 下标; 不在 → ids.size()
  float part_of(size_t leg, size_t a) const { return part[leg * ids.size() + a]; }
};

// 一个组合的实盘评估 (实盘服务的 worker 独占): 建时读好尾窗, 之后每拍 eval
class LivePortfolio {
public:
  // es 各条目须同池, 且 bar 是该池 Bar 库的实盘特征 (活过本对象)
  LivePortfolio(const Feature &feature, std::string name, const std::vector<PortfolioEntry> &es, const LiveBar &bar);
  ~LivePortfolio();
  LivePortfolio(const LivePortfolio &) = delete;
  LivePortfolio &operator=(const LivePortfolio &) = delete;

  // 按 bar 此刻重评 (各层今日有新收行 / 重放过才重走); 返回本拍的打分 (没变 = 上一份)
  std::shared_ptr<const LiveScore> eval(misc::exec::ForkJoin &ex, int sec);

  struct Layer; // 一层一张森林 (实现件, 定义在 .cpp)

private:
  const LiveBar &bar_;
  LiveScore base_; // 名 / 池 / 权重 / 轴 (每份打分由它抄)
  std::vector<std::unique_ptr<Layer>> layers_;
  std::vector<float> value_; // [legs × A] 各根末收行的定向分位
  std::shared_ptr<const LiveScore> last_;
};

// 组合 es 不可实时的整组合原因 (跨池 / 空); 可 → 空
std::string live_why(const std::vector<PortfolioEntry> &es);

} // namespace GUI::Engine
