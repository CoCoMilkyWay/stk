#pragma once

#include "agent/base/Config.hpp"
#include "agent/tools/view/Chart.hpp"
#include "agent/tools/view/Scan.hpp"
#include "agent/tools/view/View.hpp"
#include "lib/factor/stat/Book.hpp"

#include <array>
#include <map>
#include <random>
#include <string>
#include <vector>

namespace agent::view::detail {

namespace st = factor::stat;

// 要点的影子 / 条件只看 |rIC| 过此数的 (rIC ≈ 0 时掉了几成 / 差几倍都没有意义)
inline constexpr double kRicFloor = 0.005;
inline constexpr int kMonthDays = 10;

struct CellRec {
  int a, u;
  float ex;
  uint32_t mk;
};
struct EvRec {
  int d0;
  std::array<float, 8> v;
};

inline constexpr Tag kShowTags[] = {Tag::NearUp, Tag::NearDn, Tag::Up, Tag::Down, Tag::High, Tag::Low, Tag::Surge};
struct EndStats {
  struct TagStat {
    double share = kNaN, with = kNaN, without = kNaN;
  };
  struct EventStat {
    double mean, se;
  };
  size_t count = 0;
  double mean = 0, median = 0, p10 = 0, p90 = 0, right = 0;
  double worst = kNaN, best = kNaN;
  std::array<TagStat, kTagCount> tags;
  std::vector<EventStat> path;
};

// ============================================================================
// 1) 因子作业: 全部持有期的 EvalStat (与 Run 同一份) + 本持有期的超额日净值线 + 逐行 rIC → 期限表
// ============================================================================
// 一个持有期在期限表里的一行: 多空本 ⇄ 缓冲多头 (净年化最高的有效本) 各一份账目; 统计行 < 3 的不评
struct Horizon {
  const alpha::factors::HoldEval *x = nullptr;
  st::Pnl ls, buf;
  int br = -1, bn = -1; // 缓冲多头的本 (br < 0 = 无有效本)
};

struct Eval {
  Eval() = default;
  Eval(const Eval &) = delete;
  Eval &operator=(const Eval &) = delete;
  alpha::factors::BufGrid grid; // 仅会话持有期的全格, 与调仓表同一份
  alpha::factors::EvalStat est;
  std::vector<base::Ymd> dates;             // 评估期交易日
  std::vector<float> ls;                    // [日] 本持有期整组超额 LS 的日收益 (毛)
  Acc ric;                                  // 本持有期的逐行 rIC
  const alpha::factors::HoldEval *H = nullptr;
  std::array<Horizon, rule::kHoldCount> hs; // 各持有期
  int best_h = -1, best_b = -1;             // 年化最高的多空 / 缓冲多头所在持有期
};

// 对照的累加 (抽样行; 线程内各一份, 块后并起)
struct Contrast {
  math::MeanSd fric, r2, rric;                                // 同抽的因子 rIC / 全部一起扣的 R² / 全部一起剥后 rIC
  std::vector<math::MeanSd> corr, bric, sric;                 // [参照] 与因子 ρ / 自身 rIC / 剥后 rIC
  std::vector<std::array<math::MeanSd, 3>> third, top3, bot3; // [参照][三等分] rIC / G20 端每期超额 / G1 端每期超额
  st::Sum orig, rest;                                         // 剥前 / 全部一起剥后的近似分层
  explicit Contrast(size_t M = 0) : corr(M), bric(M), sric(M), third(M), top3(M), bot3(M) {}
  void merge(const Contrast &q) {
    fric.merge(q.fric), r2.merge(q.r2), rric.merge(q.rric), orig.merge(q.orig), rest.merge(q.rest);
    for (size_t j = 0; j < corr.size(); ++j) {
      corr[j].merge(q.corr[j]), bric[j].merge(q.bric[j]), sric[j].merge(q.sric[j]);
      for (size_t th = 0; th < 3; ++th)
        third[j][th].merge(q.third[j][th]), top3[j][th].merge(q.top3[j][th]), bot3[j][th].merge(q.bot3[j][th]);
    }
  }
};

struct FactorScan {
  const ViewEnv &env;
  const Eval &ev;
  const FactorSpec &factor;
  const std::string cut; // 截取用的参数 (空 = 不截)
  const int seg;
  Scan s; // 根的输入 + exprs
  // 时段 / 月份
  std::vector<Slot> ps;
  std::vector<int> pr;
  st::Sum all;
  std::vector<st::Sum> by_tod;
  std::map<int, st::Sum> by_month;
  // 对照: exprs + 内置参照
  std::vector<std::string> b_names;
  std::vector<int> ret_lags;
  std::vector<size_t> refs; // 进对照的 exprs (s.features 下标)
  std::vector<std::string> names;
  const int lag; // 对照行往前要够: 近 30 行 / 前 5 日 (日层前 20 日)
  Contrast ct;
  // 持仓: 两端真持有的格 + 段首事件 (开仓前后的时点) + 池内格的盘面标签 (抽样)
  std::array<std::vector<CellRec>, 2> cells;
  std::array<std::vector<EvRec>, 2> evs;
  const int hold_rows;
  std::vector<std::pair<std::string, int>> pts;
  std::array<size_t, kTagCount> base_tags{};
  size_t nb = 0;
  std::mt19937_64 rng{7};
  // 例图的持仓口径: 本会话的缓冲多头 (没有有效本取 前 5% · N 0 = G20) 逐票滞回; 目标段长按该本的年换手
  const Horizon &me;
  const int cr, cn;
  const double cturn;
  const HoldBook hb;
  const int strong;
  std::array<Picks, 2> picks{Picks{kCharts / 2}, Picks{kCharts / 2}};
  std::array<size_t, 2> n_seg{};
  const uint64_t salt;
  // 收尾 (settle): 各节共用的量与判断
  std::array<EndStats, 2> ends;
  double mono = 0, med = 0, ric = 0;
  st::Pnl ls;                 // 多空本的每期账目 (会话口径段)
  std::vector<double> groups; // 20 组每期超额
  double sg = 1.0;            // 判断方向: 非候选名 (按原样排序) 的 mono < 0 时各门槛反向判
  std::string weak;           // mono 远弱于全期的时段
  std::vector<std::pair<int, const st::Sum *>> months;
  std::vector<int> tails; // 两端每行只数与上一截不同的截
  double t2 = 0, t3 = 0;  // 次极端 / 最极端一截的毛多空

  FactorScan(const ViewEnv &env, const Eval &ev, const FactorSpec &factor, const std::vector<std::string> &exprs, std::string cut);
  StreamCfg cfg();
  void chunk(const ChunkView &cv, alpha::factors::Lease &F);
  void settle();
  double tail_ls(int j) const { return (all.tail_of(0, j) - all.tail_of(1, j)) / 2; }
  bool split(size_t j) const; // 条件: 参照 j 的三等分高 / 低 rIC 差 2 倍
  void overview(ViewRes &R) const;
  void returns(ViewRes &R) const;
  void contrast(ViewRes &R) const;
  void holdings(ViewRes &R) const;
};

} // namespace agent::view::detail
