#pragma once

#include "lib/base/time/Date.hpp"
#include "lib/factor/stat/model/Buffer.hpp"
#include "lib/factor/stat/model/Lines.hpp"
#include "lib/factor/stat/model/Pnl.hpp"
#include "lib/factor/stat/model/Roll.hpp"
#include "lib/factor/stat/model/View.hpp"
#include "lib/math/distribution/PdfSnap.hpp"
#include <cassert>
#include <cstdint>
#include <string>
#include <vector>

namespace alpha::factors {

// 期线矩阵 / 一组账线 (森林探针 ⇄ 篮子账同一份, Beta 选池账亦然)
using factor::stat::BookLines;
using factor::stat::LedgerLines;

// 一个因子 (Inspect 请求 / Portfolio 条目同一份): 具体规范串 (含方向; 已校验, worker 用 scope.ft->reparse 再解析) + 口径 + 收益口径 (文件 type) + 调仓时刻 (缺省每行一批)
struct FactorRef {
  std::string expr;
  factor::stat::Frame frame = factor::stat::Frame::Cs;
  factor::stat::Ret ret = factor::stat::Ret::Excess;
  rule::HoldRows at; // 各持有期的调仓时刻 (评估口径 Mode::at); Inspect 请求里 = 钉住的档 (≥ 0; 择时口径日内 rIC 上手点的)
};
// 择时口径 (因子表 / Inspect 的展示口径): CS 因子在日内层各持有期只在日内 rIC 均值最高的时刻调仓 (TS 自身按时序分位择机, 日层一日一行, 都照每行一批);
//   = 同一作业两趟 (Engine.hpp): 每行一批 → 日内 rIC 定调仓时刻 → 按它再一趟. Search 打分 / Agent 判优仍按每行一批; 组合账按条目 peak 的调仓时刻 (PortfolioItem::ref)
inline bool timed(factor::stat::Frame f, int seg) { return f == factor::stat::Frame::Cs && seg > 1; }

// 本地时间 "YYYY-MM-DD HH:MM" (StatScope::time: Inspect 结果的评估时刻)
std::string now_str();

// 块内串行调度处计时, 并行核不写。DAG 按实际走过的节点计, 不按根重复计共享子树。
struct StageMs {
  double load = 0, transfer = 0, dag = 0, turn = 0, buf = 0;
  factor::stat::StatTime eval;
  void merge(const StageMs &m) {
    load += m.load, transfer += m.transfer, dag += m.dag;
    eval.rank += m.eval.rank, eval.stat += m.eval.stat;
    turn += m.turn, buf += m.buf;
  }
};

// 一件因子共用的计算耗时, 不含排队和权重落盘。Run 含择时趟。
struct JobMs : StageMs {
  double search = 0, run = 0;
  double total() const { return search + run; }
};

// ---- 评估结果 (Run 行 / Inspect 结果同一份) ----
struct StatScope {
  std::string pool, backend, time;
  base::Ymd start_date = 0, end_date = 0; // 评估期首末 (所用库落盘日交集的最近 years 年)
  int years = 0;                          // = FactorScope::years (0 = 全期)
  int days = 0, T = 0, A = 0;
  double cost_top = 0.0; // 冲击封顶 (Config::cost.top, 账集逐格生效)
};
// 一个持有期的换手 = TurnP 逐日流水之和: 层级 l (0 = 整组, 1 + j = 尾部 j) 的多空本 = 两端两本的均:
// 两端按 Δw 记两侧成交量; 两侧量 + 不可成交量, 各金额段另各一份模型冲击 (Config::cost.top 封顶, 输入不可用 / 卖不出 = 封顶); 已实现 (÷ h̄, 记建仓日, 与 Realize 同约);
// 账目 / 年换手由 Pnl.hpp 的派生量按口径段与 Fee 现算 (整组 lv[0] 落 stat.turn; Inspect 期限结构净线从它算)
struct TurnStat {
  rule::TurnFlow lv[factor::stat::kLevels];
  void merge(const TurnStat &o) {
    for (int l = 0; l < factor::stat::kLevels; ++l)
      lv[l].merge(o.lv[l]);
  }
};
// 一个持有期的调仓缓冲 (BufGridP): 持仓率行 kBufRatios × 缓冲率档 buf_n 各一本做多账 (留仓守偏离带 kRebalBand),
//   收益和 (按收益口径) + 两侧流水 都已实现 (÷ h̄, 与 TurnStat 同约) + 日均持仓只数; 账目由 pnl 按口径段与 Fee 现算.
//   锚点型持有期从不交接: 各缓冲率档同一份
using factor::stat::BufAt;
struct BufTotal {
  double ret = 0;
  rule::TurnFlow flow;
  float hold = 0;
};
struct BufStat {
  BufTotal c[factor::stat::kBufRowN][factor::stat::kBufs];
  const BufTotal &at(BufAt b) const { return c[b.r][b.n]; }
};
inline constexpr double kBufMinHold = 5.0; // 日均持仓不足此只数的本不参与比较 (因子表 / Inspect 的名次与最优格, Agent 的缓冲多头最优本)
// 因子表迷你 PDF: Inspect 同款 Kll PDF (AggPdf) 线性插值到 [lo, hi] 上等距 kMiniPdfPts 点, y 按峰值归一到 [0, 1]; lo == hi → 无 (不画)
inline constexpr int kMiniPdfPts = 32;
struct MiniPdf {
  float lo = 0.f, hi = 0.f;
  float y[kMiniPdfPts] = {};
  bool has() const { return hi > lo; }
};
// 因子表日内 rIC 小图: 全部开仓行的逐行 rIC 按段内行沿交易日取均值, 每 tod_bin(S) 行并一点 (L_1min 5 行 = 5 分钟一点; 其余层一行一点); y 无样本 = NaN
inline constexpr int kMiniTodPts = 51;
constexpr int tod_bin(int S) { return (S + kMiniTodPts - 1) / kMiniTodPts; }
struct MiniTod {
  int n = 0; // 点数 = ⌈S / tod_bin(S)⌉ (0 = 无)
  float y[kMiniTodPts] = {};
  bool has() const { return n > 0; }
};
// 尾部分层 (Stat 契约【尾部】, Row::tail): 两端组内更极端的一截, 占该组 tail_frac(j)
using factor::stat::kTails;
// 分层净值线表 (Probe NavP 出, Inspect 左上 / agent eval_factor 的分层图): 分层 = 20 组 + 两端各 kTails 级尾部, LS = 整组 + 各级尾部;
// 一份 kNavSet = 分层 | LS; 全量 kNavLines = 绝对 | 超额
inline constexpr int kNavLayers = factor::stat::kGroups + factor::stat::kEnds * kTails;
inline constexpr int kNavLs = 1 + kTails;
inline constexpr int kNavSet = kNavLayers + kNavLs;
inline constexpr int kNavLines = 2 * kNavSet;
inline constexpr int layer_tail(int e, int j) { return factor::stat::kGroups + e * kTails + j; }
// alpha 分布 (Inspect 左下右半图 / Run 落因子表小图, 同一份 Probe alpha_dist): 样本 = 池内有效格 (rx 有效 ∧ alpha 有效), 组号 = group_of(rx)
// (与 Stat 同一组); 取值 = 规范串的值 (前导 '-' 即 −alpha, 组随之倒序, 与 oriented 同读法). 与持有期无关
inline constexpr float kAlphaTail = 0.004f; // 截尾分位: [P0.4, P99.6]
struct AlphaDist {
  math::distribution::AggPdf pdf;                     // 截尾 [lo, hi] 内样本的 PDF (255 点全落在主体上, 重尾不压扁); 只画图, 矩不用它
  uint64_t n = 0;                                     // 全体样本数 (不截尾, 下同)
  float mean = 0.f, sd = 0.f, skew = 0.f, kurt = 0.f; // 全体矩
  float lo = 0.f, hi = 0.f;                           // 截尾范围 = 全体的 kAlphaTail / 1 − kAlphaTail 分位
  float bound[factor::stat::kGroups - 1] = {};        // G_k | G_{k+1} 边界 = 逐行 (G_k 最大值 + G_{k+1} 最小值) / 2 的行平均 (TS 口径组间交叠, 仅示意)
  float share[factor::stat::kGroups] = {};            // 组占全体比例
  float gmean[factor::stat::kGroups] = {};            // 组均值
  std::vector<float> series;                          // 逐行截面均值 (有样本的行, 时序)
};
// 一个持有期一个自然年的分层统计 (Probe years_of: 年内逐日 Sum / 流水之和, 与全期同一 Sum::finish / turn_ann; 已定向, 毛收益): 只取判稳定性的几项
struct YearStat {
  int year = 0, n = 0, wins = 0;         // 年 / 年内有统计 (ok) 的行数 / 年内收尾的滚动窗数
  float mono = 0.f, ls = 0.f, ric = 0.f; // 分层单调性 / 每期毛多空均值 / rIC 均值
  float med = 0.f;                       // 年内收尾的滚动窗 mono 的中位 (wins = 0 → 0)
  float turn = 0.f;                      // 年换手 (倍, 整组两端单边均; turn_ann 同式, 不足一年的年同样年化)
};
enum class BufMetric : uint8_t { Turn,
                                 Gross,
                                 Net,
                                 Hold };
struct BufCell {
  factor::stat::Pnl pnl;
  float hold = 0;
  bool ok() const { return hold >= kBufMinHold; }
  double value(BufMetric metric) const {
    switch (metric) {
    case BufMetric::Turn:
      return pnl.turn();
    case BufMetric::Gross:
      return pnl.gross * pnl.ppy;
    case BufMetric::Net:
      return pnl.ann();
    case BufMetric::Hold:
      return hold;
    }
    assert(false);
    return 0;
  }
};
struct BufGrid {
  BufCell c[factor::stat::kBufRowN][factor::stat::kBufs];
  const BufCell &at(BufAt b) const { return c[b.r][b.n]; }
  BufAt best(BufMetric metric = BufMetric::Net) const;
};

// 计算按探针分平面, 发布按持有期聚合。择时与逐行共用同一份账目读法。
struct HoldEval : factor::stat::HoldStat {
  TurnStat turn;
  BufStat buf;
  MiniPdf ic_pdf;
  MiniTod tod;
  std::vector<YearStat> years;
  factor::stat::Roll roll;

  factor::stat::Pnl ls_pnl(rule::AmountId amount, const rule::Fee &fee) const {
    return factor::stat::pnl(*this, factor::stat::ls_period(*this), turn.lv[0], amount, fee);
  }
  factor::stat::Pnl buf_pnl(BufAt b, rule::AmountId amount, const rule::Fee &fee) const {
    const BufTotal &x = buf.at(b);
    return factor::stat::pnl(*this, factor::stat::per_period(*this, x.ret), x.flow, amount, fee);
  }
  BufGrid grid(rule::AmountId amount, const rule::Fee &fee) const;
};

// 一个根的评估结果 (Run / Inspect / Agent 观察)。by_hold 与作业的持有期轴同序。
struct EvalStat {
  StatScope scope;                       // stat 的作用域 (Load stat_scope)
  double eval_ms = 0;                    // 子树算子节点 wall 之和 (与 hold 无关: 因子平面只算一遍, Stat 按持有期复用它)
  float valid_pct = 0.f, rank_pct = 0.f; // 池内有效率 / 可秩率 (CoverP)
  std::vector<HoldEval> by_hold;
  MiniPdf alpha_pdf;  // alpha 分布 (截尾; Probe AlphaP; 与持有期无关)
  bool trial = false; // 会话单档判优: 只含逐行统计、流水、分年与滚动窗
  int n_hold() const { return static_cast<int>(by_hold.size()); }
  int index_of(rule::HoldId id) const {
    for (int i = 0; i < n_hold(); ++i)
      if (by_hold[static_cast<size_t>(i)].hold == id)
        return i;
    return -1;
  }
  const HoldEval *find_hold(rule::HoldId id) const {
    const int i = index_of(id);
    return i < 0 ? nullptr : &by_hold[static_cast<size_t>(i)];
  }
};

} // namespace alpha::factors
