#pragma once

// =============================================================================
// Desk — agent 与因子引擎的桥 · 候选台 (GUI 线程): 绑作用域 → 上下文 Context + 已试候选 ⇄ 正式库 + 候选四拍 + 观察口径快照
// =============================================================================
//   agent 会话层与界面只认这里与 Result.hpp 的值类型, 不碰 Factor / EvalStat / SearchTrace / LimitOrderBook
//   Context   绑上即定的作用域上下文 (不可变, 共享: 观察口径 ViewEnv 与调参结果直接持着它)
//   候选      已试候选 results (本作用域候选目录) ⇄ 正式库 library (本作用域正式因子目录); 四拍 stage → absorb → adopt / discard
//   env       观察口径快照 (共享不可变 ViewEnv, 作用域 / 候选变了才重建; 随 LabReq 跨线程零拷贝, 见 Lab.hpp)
//   删文件 discard 须在 Lab 闲着时 (见 Rig::flush)
// =============================================================================

#include "app/agent/Result.hpp"
#include "app/agent/Scope.hpp"
#include "rule/Fee.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace state {
struct SharedData;
}
namespace features { struct ColMeta; }

namespace alpha::engine {
struct FactorScope;
}

namespace agent::app {

struct Res;
struct Bay;
class Desk;

// ---- 交右翼 Lab 的一件活 (Lab.hpp): 后台计算 (只读台面 Bay) → 交回 GUI 线程的收尾 ----
using Commit = std::function<std::shared_ptr<Res>(std::shared_ptr<Res>, Desk &)>; // 备料的结果 → 收尾的结果 (可动候选台; 不属调用的活两头都空); 空 = 取消了
using LabTask = std::function<Commit(Bay &)>;

// ---- 特征叶与算子说明 ----
struct Leaf {
  std::string code, name_cn, formula, desc;
  std::string name_en, kind, cat2; // 英文名 / TS · CS / 二级分类 (字段表人工赋值; AUTO = 空, 由数据探测)
  std::string tf;
  std::string family;
  Src src = Src::Bar;
  std::string kin, hay; // 同组键 (计量词换成 * 的叶名 + "|" + tf) / 小写检索串
};
std::pair<std::string, std::vector<std::string>> LeafWords(const std::string &code);
std::string LeafCol(const std::string &code);                                          // 叶名去掉 档.层. 的列名
std::string FamilyOf(const features::ColMeta &m);                                        // 特征族 = 节点文件 features/node/<族>.hpp (族卡 prompt/families.md)
std::vector<std::vector<const Leaf *>> KinGroups(const std::vector<const Leaf *> &ls); // 按同组键分组 (组序 = 首见序)
std::string KinName(const std::vector<const Leaf *> &g);                               // 一组叶写成花括号式 (不成积的逐个列)

struct Op {
  std::string name, name_cn, sig, out, tex, note;
};

struct Context {
  std::string pool, pool_cn, level, hold_desc;
  rule::HoldId hold = rule::kHoldT1;
  rule::Fee fee;       // 费率 (Config::fee; 成本按金额段的成文)
  rule::CostSpec cost; // 成本口径 (Config::cost: 金额段 + 冲击封顶)
  std::string srcs;
  bool has_lob = false;
  int years = kEvalYears;
  std::string window;
  int first = 0, last = 0;        // 评估期首末日 YYYYMMDD
  int seg = 1, open = 0;          // 层每日行数 / 开头集合竞价行数
  std::vector<std::string> clock; // [seg] 行末时刻 HH:MM
  std::vector<Leaf> leaves, all_leaves;
  std::vector<Op> ops, all_ops;
  std::vector<int> days;          // 评估期交易日 YYYYMMDD
  std::vector<std::string> codes; // 池轴上的代码
  std::vector<uint8_t> traded;    // [days × codes] 当日有逐笔帧 (逐笔目录里没有的日子全记 0; 工作台随机输入的取材)
  std::string grid;               // 网格层在叶名里的层段 (档.<层>.列; 同上: 因子须含本层的叶)
};

// ---- 候选四拍的值 ----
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
Result Unstaged(const Cand &c, std::string why); // 没落文件的候选 (查验不过 / 落盘失败 / 作废)
// 提交的结局: 不是可见的候选 / 正式库已有同名文件 (前次会话入的) / 与正式库的因子同式 (前两项自检会话 / dry 不查) / 未达门槛 / 达门槛只查不拷 (自检会话 / dry) /
// 达门槛并拷进正式库
enum class Adopt : uint8_t { Absent,
                             Shelved,
                             Twin,
                             Missed,
                             Passed,
                             Kept };
struct Adopted {
  Adopt is = Adopt::Absent;
  std::string why;           // Absent / Twin / Missed 的原因
  const Result *r = nullptr; // 可见的候选 (Absent = 空)
};

struct ViewEnv;

class Desk {
public:
  Desk();
  ~Desk();
  Desk(const Desk &) = delete;
  Desk &operator=(const Desk &) = delete;

  void bind(const state::SharedData &data, const Scope &sc, bool test);
  const Scope &scope() const;
  bool test() const;
  const std::shared_ptr<const Context> &ctx() const;
  const std::vector<Result> &results() const;          // 已试候选 (score 降序)
  const std::vector<Result> &library() const;          // 正式库 (score 降序)
  const Result *tried(std::string_view name) const;    // 可见的已试候选按英文名取
  const Result &result(const std::string &file) const; // 已试候选按文件取 (不论可见)
  // 统计读不出或不在当前评估期上的 (Result::stale) 按原权重重算的后台任务 (Rig::refresh 交 Lab; 空 = 没有要算的): 已试候选回写候选文件,
  // 正式库只把行收进候选台 (不动研究员的文件, 盘上权重换了即作废); seen = 本次绑定交过的文件路径 (算不成的不再交), 交了的并进去
  LabTask recalc(std::set<std::string> &seen) const;
  void rescan(); // 候选目录与正式库重扫 (重算取消时收已算完的)
  std::string search_log(const std::string &file) const;

  std::string vet(const Cand &c) const;             // stage 落文件前的全部查验 (空 = 可落; 不写盘)
  std::string vet_root(const std::string &x) const; // 观察工具的 factor 写成具体根式时的查验 (同 vet 的式子部分, 另须无自由参数; 空 = 可用)
  Staged stage(Cand c);
  const Result &absorb(const std::string &file, bool ok, const std::string &err, Sweep sweep, std::vector<DayTrace> days);
  Adopted adopt(const std::string &name, const Gate &g, bool dry); // dry = 只查门槛不拷进正式库 (工作台; 自检会话恒不拷)
  void discard(const std::string &file);

  std::shared_ptr<const ViewEnv> env();                    // 观察口径快照 (作用域 / 候选变了才重建)
  alpha::engine::FactorScope factor_scope(bool gpu) const; // 本作用域的评估域 (eval_factor 备料)

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

} // namespace agent::app
