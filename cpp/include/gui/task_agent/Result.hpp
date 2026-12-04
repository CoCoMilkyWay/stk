#pragma once

// =============================================================================
// Result — 候选的回测统计与结局 (值类型, 均已按所评方向) + 入库门槛 Gate + 结局成文 (工具原文与界面同一份)
// =============================================================================
//   一个候选 Result = 若干权重 Weight (逐个 = 一个具体式在本持有期的统计 + 分年 Year) + 结局 Verdict
//   本进程内存里另挂: Search 的全部参数点 Sweep / 最佳权重的逐日序列 DayTrace (共享不可变; 载入的会话没有)
// =============================================================================

#include "define/Fee.hpp"
#include "factor/Stat/Contract.hpp"  // Ret
#include "gui/task_agent/Config.hpp" // kGateMin / kGateName
#include "gui/task_agent/Enum.hpp"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace factor::stat {
struct HoldStat;
struct Ends;
} // namespace factor::stat

namespace GUI::Agent {

struct Year {
  int year = 0;
  double ric = 0.0;   // 年内 rIC (ok 行均值; 与 Weight::ric 同口径)
  double score = 0.0; // 年内收尾的滚动窗目标的中位 (与 Weight::score 同口径; 年内无窗 NaN)
  double turn = 0.0;  // 年换手 (倍, 两端单边均; 按年内行数年化, 不足一年的同样)
};
struct Weight {
  std::string expr;
  int sign = 1;
  int hold_src = -1;             // HoldId; −1 = 手填
  bool has = false;              // 有该持有期的统计且有滚动窗
  double score = 0.0;            // 中位窗 mono (滚动窗 = 评估期 / kRollParts; factor/Stat/Roll.hpp)
  double ric = 0.0;              // rIC (评估期 ok 行均值)
  double mono = 0.0;             // 全期 mono (20 组整期均值对组号的 Spearman)
  double lng = 0.0, sht = 0.0;   // 每期毛多 / 毛空 (超额; 做多端 G20 / 做空端 −G1; 毛多空 = 两者之半)
  double gross = 0.0, net = 0.0; // 每期毛 / 净多空 (净 = 扣固定冲击的换手成本)
  double cost = 0.0;             // 每期成本 (= 毛多空 − 净多空 = 两侧量 × 费率 (冲击 + 税佣))
  double buy = 0.0, sell = 0.0;  // 每期单边换手: 增仓量 / 平仓量 ÷ 一批资金 (两端均; 不交接的批整开整平 = 1 / 1)
  double impact = 0.0;           // 固定冲击 (Config::fee.impact)
  double turn = 0.0;             // 年换手 (倍, 两端单边均) = buy × 每年满仓轮数
  double inpool = 0.0;           // 每行在池 (有标签) 只数的均值 (= 满仓 × 组数)
  std::vector<double> grp;       // 20 组每期毛收益 (减组间均值)
  std::vector<Year> years;
};

enum class Verdict : uint8_t { Unstaged,
                               Broken,
                               Weights,
                               Null,
                               Pending };
struct VerdictDef {
  const char *id, *cn;
  const char *out; // 结局一词 (工具结果的结局 / 候选列表): 有权重 / 无权重 / 未评完 / 没做成
  bool ok;         // 算做成了 (没落文件 / 出错不算)
};
inline constexpr VerdictDef kVerdicts[] = {{"unstaged", "未落文件", "没做成", false},
                                           {"broken", "出错", "没做成", false},
                                           {"weights", "有权重", "有权重", true},
                                           {"null", "无权重", "无权重", true},
                                           {"pending", "未评完", "未评完", true}};
AGENT_ROWS(Verdict, kVerdicts, Pending);

// Search 评过的一个参数点 (按写进的权重的符号读: 符号相反的点 score 为负; 各量与 Weight 同名同口径)
struct Point {
  std::vector<double> v;         // 各自由参数的取值 (Sweep::slots 同序)
  double score = 0.0;            // 中位窗目标
  double mono = 0.0, ric = 0.0;  // 全期 mono / rIC
  double lng = 0.0, sht = 0.0;   // 每期毛多 / 毛空
  double gross = 0.0, net = 0.0; // 每期毛 / 净多空
  double cost = 0.0;             // 每期成本
  double buy = 0.0, sell = 0.0;  // 每期单边换手
  double turn = 0.0;             // 年换手 (倍)
  std::vector<float> line;       // [日] 窗目标线 (Sweep::dates 同长; 不计入的窗 NaN)
};
// 一趟 Search 的全部点
struct Sweep {
  std::vector<std::string> slots;
  std::vector<int> dates;              // 评估期交易日 YYYYMMDD
  std::vector<Point> pts;              // score 降序
  double mean(double Point::*f) const; // 各点一量的均值 (没有点 = NaN)
};
// 一个权重在本持有期的逐日序列 (Run 顺带): 已按权重方向
struct DayTrace {
  std::string expr; // 哪个权重 (Weight::expr / sign)
  int sign = 1;
  std::vector<int> dates;                  // 评估期交易日 YYYYMMDD
  std::vector<float> cum;                  // [日] 累计 rIC (逐日 rIC = 当日 ok 行均值, 逐日累加; 无 ok 行的日持平)
  double ir = 0.0;                         // 逐日 rIC 的年化 IR (mean / sd × √kDaysPerYear; 累计线的夏普)
  std::vector<std::vector<float>> lay, ls; // [线][日] 超额日收益: 分层 (20 组 + 两端尾部) / LS (整组 + 尾部); 线序同 Inspect
  std::vector<float> turn;                 // [LS 线] 年换手 (倍)
};

struct Result {
  std::string file, name, name_cn, tmpl, twin, note, error;
  std::string hay; // 检索面: 英文名 / 中文名 / 模板 / 思路 (小写, find.tried / find.library 的 query 查它)
  Verdict verdict = Verdict::Pending;
  std::vector<Weight> ws;
  std::shared_ptr<const Sweep> sweep;                // 空 = 没有 (共享不可变: 候选台 / 调用结果 / 列表拷 Result 不拷它)
  std::shared_ptr<const DayTrace> daily;             // 最佳权重的; 空 = 没有 (同上)
  int ops = 0;                                       // 规模 (expr::distinct_ops)
  factor::stat::Ret ret = factor::stat::Ret::Excess; // 文件 type; agent 只评超额, 绝对口径的不可见
  bool visible = true;
  bool stale = false; // 统计读不出 (口径换了) 或不在当前评估期上, 其余都可见: 按原权重在当前评估期上重算 (Desk::recalc; 已试候选回写, 正式库只读)
  const Weight *best() const;
  double gate() const; // 候选的门槛量 = 各权重 (有该持有期统计的) 门槛量之最 (没有 = NaN): 入库与否唯一按它
};

// 入库门槛: 门槛量 (Config.hpp kGateName, 随 Search 目标) 的下限
struct Gate {
  double min = kGateMin;
  bool operator==(const Gate &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Gate, min)
inline double gate_of(const Weight &w) { return w.mono; } // 一个权重的门槛量

// 一个具体式在本持有期的收益与换手 (三级 h × 整组两端流水 c, 已按所评方向; 成本按口径段 amt 与费率): 填 T (Weight / Point) 的
// lng / sht / gross / net / cost / buy / sell / turn —— 候选权重与 Search 参数点同一式
template <class T>
void FillMoney(T &x, const factor::stat::HoldStat &h, const factor::stat::Ends &c, AmtId amt, const Fee &fee);

// ---- 结局成文 ----
std::string Text(const Weight &w);                                   // 一个权重的统计一行
std::string Formula(const Weight &w);                                // 具体式 (方向为负的负号前置)
std::string Fills(const std::string &tmpl, const std::string &expr); // 具体式相对模板只写自由参数的取值
std::string SignLine(const Result &r);                               // "符号: 正 / 负" (最佳权重; 无权重 → 空)
std::string Brief(const Result &r);                                  // 结局一句
std::string Detail(const Result &r);                                 // 结局逐行: 有权重先一行符号, 再逐权重一行 (与最佳权重符号不同的才另标)
std::string GateCmp(const Gate &g, const Result &r);                 // 门槛量对门槛: "全期 mono 0.912 ≥ 门槛 0.9" / "… < 门槛 0.9"
std::string GateMiss(const Gate &g, const Result &r);                // 未达入库门槛的原因 (空 = 达)

} // namespace GUI::Agent
