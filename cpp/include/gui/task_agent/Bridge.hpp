#pragma once

// =============================================================================
// Bridge — 右翼 · agent 与因子引擎的桥: 候选台 Desk (GUI 线程) + 单线程异步工作台 Lab (与左翼 Chat 同形)
// =============================================================================
//   agent 会话层与界面只认这里的值类型, 不碰 FactorRow / EvalStat / SearchResult / LimitOrderBook:
//     catalog   无状态作用域目录 (池 / 因子层 / 持有期 / GPU 可用 / 就绪判据 / 落盘键)
//     Desk      作用域上下文 Context + 候选目录四拍 (stage / absorb / adopt / discard) + 观察口径快照 env (共享不可变 ViewEnv, 跨线程零拷贝)
//     Lab       纯传输: Async<LabReq, LabStep, Commit> + 进度面, worker 跑 LabTask → 交回 GUI 线程的收尾 Commit (结果, Desk)
//   左右两翼同形: Chat (大模型) ⇄ Lab (数据 / 引擎) 都是 Async 管道 + 与 worker 共享的活面 (流 ⇄ 进度), send / poll / live / busy / cancel 逐字同构;
//     有状态的一侧 (对话 Link ⇄ 候选台 Desk) 各自在管道外
// =============================================================================

#include "define/Fee.hpp"
#include "define/Label.hpp"
#include "disk/Disk.hpp"
#include "gui/task_agent/Async.hpp"
#include "gui/task_agent/Config.hpp" // kGateMin / kGateName
#include "gui/task_agent/Enum.hpp"

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

struct SharedData;
struct Progress;

namespace GUI::Engine {
struct FactorScope;
}

namespace GUI::Agent {

// 特征来源: bar = Bar 档 (因子池 Bar 库, 含基本面 / 估值的 Fund 族), 恒开放; lob = Lob 档 (因子池 Lob 库), 可选
enum class Src : uint8_t { Bar,
                           Lob };
struct SrcDef {
  const char *id;
};
inline constexpr SrcDef kSrcs[] = {{"bar"}, {"lob"}};
AGENT_ROWS(Src, kSrcs, Lob);

// 人开放给 agent 的一类 (特征叶 / 算子): all = 全开 (此后新加的也开); 否则只开 on 里的
struct Open {
  bool all = true;
  std::set<std::string> on;
  bool has(const std::string &k) const { return all || on.contains(k); }
  bool operator==(const Open &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Open, all, on)

inline constexpr int kEvalYears = 1;
struct Scope {
  std::string pool;
  int level = -1;                     // 因子层下标
  HoldId hold = kHoldT1;              // 持有期
  bool lob = true;                    // 开放 lob 叶
  int years = kEvalYears;             // 评估期只留最近几年 (≥ 1)
  std::map<std::string, Open> leaves; // 因子层名 → 该层开放的叶; 没有该层 = 全开
  Open ops;                           // 开放的算子
  bool has(Src s) const { return s == Src::Bar || lob; }
  const Open &leaves_of(const std::string &lv) const {
    static const Open kAll;
    const auto it = leaves.find(lv);
    return it == leaves.end() ? kAll : it->second;
  }
  bool operator==(const Scope &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Scope, pool, level, hold, lob, years, leaves, ops)

struct Choice {
  int key = 0; // 池 / 层下标, 或 HoldId
  std::string name;
};

// ---- 特征叶与算子说明 ----
struct Leaf {
  std::string code, name_cn, formula, desc;
  std::string name_en, kind, cat1, cat2; // 英文名 / TS · CS / 一级分类 (节点目录) / 二级分类 (字段表人工赋值; AUTO = 空, 由数据探测)
  std::string tf, tf_def;
  std::string family;
  Src src = Src::Bar;
  std::string kin, hay; // 同组键 (计量词换成 * 的叶名 + "|" + tf) / 小写检索串
};
std::pair<std::string, std::vector<std::string>> LeafWords(const std::string &code);
std::string LeafCol(const std::string &code);                                          // 叶名去掉 档.层. 的列名
std::vector<std::vector<const Leaf *>> KinGroups(const std::vector<const Leaf *> &ls); // 按同组键分组 (组序 = 首见序)
std::string KinName(const std::vector<const Leaf *> &g);                               // 一组叶写成花括号式 (不成积的逐个列)

struct Op {
  std::string name, name_cn, sig, out, tex, note;
};

// ---- 回测统计与候选结局 (均已按所评方向) ----
struct Year {
  int year = 0;
  double ric = 0.0;  // 年内 rIC (ok 行均值; 与 Weight::ric 同口径)
  double med = 0.0;  // 年内收尾的滚动窗目标的中位 (年内无窗 NaN)
  double turn = 0.0; // 年换手 (倍, 两端单边均; 按年内行数年化, 不足一年的同样)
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
  bool ok;         // 算做成了 (没落文件 / BROKEN 不算)
};
inline constexpr VerdictDef kVerdicts[] = {{"unstaged", "未落文件", "没做成", false},
                                           {"broken", "BROKEN", "没做成", false},
                                           {"weights", "有权重", "有权重", true},
                                           {"null", "无权重", "无权重", true},
                                           {"pending", "未评完", "未评完", true}};
AGENT_ROWS(Verdict, kVerdicts, Pending);

// Search 评过的一个参数点 (按写进的权重的符号读: 符号相反的点 score 为负)
struct Point {
  std::vector<double> v;                  // 各自由参数的取值 (Sweep::slots 同序)
  double score = 0.0;                     // 中位窗目标
  double mono = 0.0, ls = 0.0, ric = 0.0; // 全期 mono / 每期毛多空 / rIC (同按写进的权重的符号读)
  std::vector<float> line;                // [日] 窗目标线 (Sweep::dates 同长; 不计入的窗 NaN)
};
// 一趟 Search 的全部点 (本进程内存里; 载入的会话没有)
struct Sweep {
  std::vector<std::string> slots;
  std::vector<int> dates; // 评估期交易日 YYYYMMDD
  std::vector<Point> pts; // score 降序
};
// 一个权重在本持有期的逐日序列 (Run 顺带, 本进程内存里; 载入的会话没有): 已按权重方向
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
  Verdict verdict = Verdict::Pending;
  std::vector<Weight> ws;
  std::shared_ptr<const Sweep> sweep;    // 空 = 没有 (共享不可变: 候选台 / 调用结果 / 列表拷 Result 不拷它)
  std::shared_ptr<const DayTrace> daily; // 最佳权重的; 空 = 没有 (同上)
  int ops = 0;
  factor::stat::Ret ret = factor::stat::Ret::Excess; // 文件 type; agent 只评超额, 绝对口径的不可见
  bool visible = true;
  const Weight *best() const;
};

struct Context {
  std::string pool, pool_cn, level, hold, hold_key, hold_desc;
  std::string srcs;
  bool has_lob = false;
  int years = kEvalYears;
  std::string window;
  int first = 0, last = 0;
  int seg = 1, open = 0;
  std::vector<std::string> clock;
  int ts_root_d = 0, max_d = 0;
  int roll_parts = 0; // 滚动窗 = 评估期 / roll_parts
  int search_pts = 0; // Search 单个自由参数时的采样点数 (P 个 = × (1 + log2 P))
  std::vector<Leaf> leaves, all_leaves;
  std::vector<Op> ops, all_ops;
  std::vector<Result> library;
  std::vector<int> days;          // 评估期交易日 YYYYMMDD (工作台随机输入的取材)
  std::vector<std::string> codes; // 池轴上的代码 (同上)
  std::vector<uint8_t> traded;    // [days × codes] 当日有逐笔帧 (逐笔目录里没有的日子全记 0; 同上)
  std::string grid;               // 网格层在叶名里的层段 (档.<层>.列; 同上: 因子须含本层的叶)
};

// 入库门槛: 门槛量 (Config.hpp kGateName, 随 Search 目标) 的下限
struct Gate {
  double min = kGateMin;
  bool operator==(const Gate &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Gate, min)
inline double gate_of(const Weight &w) { return w.mono; } // 一个权重的门槛量

// ---- 候选结局成文 (工具原文与界面同一份) ----
std::string Text(const Weight &w);                                   // 一个权重的统计一行
std::string Formula(const Weight &w);                                // 具体式 (方向为负的负号前置)
std::string Fills(const std::string &tmpl, const std::string &expr); // 具体式相对模板只写自由参数的取值
std::string SignLine(const Result &r);                               // "符号: 正 / 负" (最佳权重; 无权重 → 空)
std::string Brief(const Result &r);                                  // 结局一句
std::string Detail(const Result &r);                                 // 结局逐行: 有权重先一行符号, 再逐权重一行 (与最佳权重符号不同的才另标)
std::string GateMiss(const Gate &g, const Result &r);                // 未达入库门槛的原因 (空 = 达)
std::string HayOf(const Result &r);                                  // 检索面: 英文名 / 中文名 / 模板 / 思路 (小写, find.tried / find.library 的 query 查它)
std::string HoldRows(HoldId h, int seg);                             // 持有期一格: "15m (1 行)" / "close (至当日收盘)" / "T+1O (至次日开盘)" / "T+2 (34 行)"
std::string HoldWhere(HoldId h, int seg);                            // 持有期一句: "T+2 (34 行, 2 日后同一行平)"
std::string RowsOf(const std::string &level, int seg, int open);     // 层的行一句: "15m 层, 竞价 1 + 连续 16" / "1d 层, 每天 1 行 (收盘)" (张量头的 "行" 维)

struct Cand {
  std::string name, name_cn, expr, note;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Cand, name, name_cn, expr, note)
struct Staged {
  Cand cand;
  std::string file;
  Result res;
  bool ok() const { return !file.empty(); }
};
struct Adopted {
  std::string name, error;
  bool ok() const { return error.empty(); }
};

// ---- 无状态作用域目录 ----
namespace catalog {
std::vector<Choice> pools();
struct PoolRow {
  int key = 0;
  std::string name, name_cn;
  Per<Src, bool> built{};
  size_t factors = 0;
};
std::vector<PoolRow> pool_rows(int level);
bool pool_movable(int at);
void move_pool(SharedData &data, int from, int to);
std::string pool_cn(const std::string &pool);
std::vector<Choice> levels();
std::vector<Choice> holds(const SharedData &data, int level);
std::string hold_desc(HoldId hold, int level);
void fit(const SharedData &data, Scope &sc); // 池 / 层 / 持有期不在目录里的取首个 (该层无可搜持有期则持有期不动)
bool gpu();
bool ready(const SharedData &data, const Scope &sc, bool gpu);
std::string hold_miss(const SharedData &data, const Scope &sc); // 持有期在该层不可搜的原因 (空 = 可搜)
std::string open_miss(const SharedData &data, const Scope &sc); // 没有开放的叶或算子时的原因 (空 = 都有)
std::string label(const Scope &sc);
disk::Key key(const Scope &sc, bool test);
} // namespace catalog

// ---- 候选台 Desk (GUI 线程; 删文件 discard 须在 Lab 闲着时, 见 Rig::flush) ----
struct ViewEnv;

class Desk {
public:
  Desk();
  ~Desk();
  Desk(const Desk &) = delete;
  Desk &operator=(const Desk &) = delete;

  void bind(const SharedData &data, const Scope &sc, bool test);
  const Scope &scope() const;
  bool test() const;
  const Context &ctx() const;
  const std::vector<Result> &results() const;
  const Result *tried(std::string_view name) const;
  const Result &result(const std::string &file) const; // 候选目录里按文件取 (不论可见)
  std::string search_log(const std::string &file) const;

  std::string vet(const Cand &c) const;             // stage 落文件前的全部查验 (空 = 可落; 不写盘)
  std::string vet_root(const std::string &x) const; // 观察工具的 factor 写成具体根式时的查验 (同 vet 的式子部分, 另须无自由参数; 空 = 可用)
  Staged stage(Cand c);
  const Result &absorb(const std::string &file, bool ok, const std::string &err, Sweep sweep, std::vector<DayTrace> days);
  Adopted adopt(std::string name, const Gate &g, bool dry); // dry = 只查门槛不拷进正式库 (工作台; 自检会话恒不拷)
  void discard(const std::string &file);

  std::shared_ptr<const ViewEnv> env();             // 观察口径快照 (作用域 / 候选变了才重建)
  Fee fee() const;                                  // 费率 (Config::fee; 成本拆分的成文)
  Engine::FactorScope factor_scope(bool gpu) const; // 本作用域的评估域 (eval_factor 备料)

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

// ---- 工作台 Lab (与左翼 Chat 同形: send / poll / live / busy / cancel) ----
enum class LabStep : uint8_t { Search, // eval_factor 的两段 (其余后台工具只有 End)
                               Run,
                               End };
struct LabStepDef {
  const char *id, *name;
};
inline constexpr LabStepDef kLabSteps[] = {{"search", "Search"}, {"run", "Run"}, {"end", "End"}};
AGENT_ROWS(LabStep, kLabSteps, End);

struct Res;
struct Bay;
using Commit = std::function<void(std::shared_ptr<Res> &, Desk &)>; // 后台做完交回: GUI 线程把结果收进调用 (可动候选台); 空 = 取消了
using LabTask = std::function<Commit(Bay &)>;                       // 后台计算

struct LabReq {
  bool batch = false;                 // 计算权优先级: 批量 (回测) / 交互 (其余)
  std::shared_ptr<const ViewEnv> env; // 观察口径 (研报库不要 = 空)
  LabTask task;
};
struct LabLive {
  double frac = 0.0;
};

class Lab : public Async<LabReq, LabStep, Commit> {
public:
  Lab();
  void live(LabLive &dst) const; // 在跑那件此刻的进度 (worker 写的进度面)

private:
  explicit Lab(std::shared_ptr<Progress> prog);
  std::shared_ptr<Progress> prog_;
};

} // namespace GUI::Agent
