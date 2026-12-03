#pragma once

// =============================================================================
// Lab — 右翼 · 问数据 / 引擎的单线程异步管道 (与左翼 Llm.hpp 的 Chat 逐字同构: send / poll / live / busy / cancel)
// =============================================================================
//   左右两翼同形: Chat = Async<ChatReq, ChatStep, Reply> + 流面 ChatLive ⇄ Lab = Async<LabReq, LabStep, Commit> + 进度面 LabLive;
//     请求带的不可变上下文: system + Turns ⇄ 观察口径 ViewEnv; 有状态的一侧 (对话 Link ⇄ 候选台 Desk) 各自在管道外
//   ViewEnv  观察口径不可变快照 (Desk 缓存 shared_ptr<const ViewEnv>, 仅作用域 / 候选变动时刷新, 跨线程零拷贝); 作用域上下文直接持 Context
//   Bay      worker 上的只读台面: 全部后台工具统一收 env / flow / pipe (分段 step · 取消 cancelled; 无单工具专属字段); 与当场工具的会话台面 Seat (tools/Kit.hpp) 对仗
//   Lab      worker 跑 LabTask → 交回 GUI 线程的收尾 Commit (结果, Desk)
//   Opened   稠密下标位表 ([LeafId] / [OpId]), O(1) 判开放; 候选台的查验与观察核同一份
// =============================================================================

#include "gui/engine/Table.hpp"
#include "gui/task_agent/Async.hpp"
#include "gui/task_agent/Desk.hpp"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

struct OrdersCatalog;
struct Progress;

namespace GUI::Engine {
struct FactorFlow;
}

namespace GUI::Agent {

inline Src src_of(const Engine::FeatCol &c) { return c.tier == TierId::Lob ? Src::Lob : Src::Bar; }

struct CandRef {
  std::string expr, error;
  int sign = 1;
};

struct Opened {
  std::vector<uint8_t> leaves; // [LeafId]
  std::vector<uint8_t> ops;    // [OpId]
  bool lob_open = true, has_lob = false;

  static Opened of(const Engine::FeatureTable &ft, const Scope &sc, bool has_lob); // 作用域在该层开放的 (本层退化的算子不开放)
  bool has(const Engine::FeatureTable &ft, const factor::expr::Node &n) const {
    if (n.target)
      return true;
    return n.op >= 0 ? ops[static_cast<size_t>(n.op)] != 0 : leaves[ft.x.index.at(n.feat)] != 0;
  }
  bool all_open(const Engine::FeatureTable &ft, const factor::expr::Expr &e) const {
    return std::ranges::all_of(e.nodes, [&](const factor::expr::Node &n) { return has(ft, n); });
  }
  std::string closed_err(const Engine::FeatureTable &ft, const factor::expr::Expr &e) const;
};

struct ViewEnv {
  std::shared_ptr<const Context> ctx; // 作用域上下文 (持有期 / 层 / 行末时刻 / 竞价行数 / 评估期首末日与全段交易日)
  Engine::FactorScope fsc;
  Fee fee; // 费率 (成本按金额段的成文)
  Opened opened;
  std::unordered_map<std::string, CandRef> cands;
  std::shared_ptr<const OrdersCatalog> orders;
  std::vector<L2::ExchangeType> exchanges; // [asset_id]
};

// ---- 管道 ----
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

struct Bay {
  const ViewEnv &env;
  Engine::FactorFlow &flow;
  const Async<LabReq, LabStep, Commit>::Pipe &pipe;
  void step(LabStep s) const { pipe.step(s); }
  bool cancelled() const { return pipe.cancel.load(std::memory_order_relaxed); }
};
// 在跑那件此刻的进度 (界面镜像)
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
