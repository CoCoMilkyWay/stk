#pragma once

// =============================================================================
// Lab — 右翼 · 问数据 / 引擎的单线程异步管道 (与左翼 Llm.hpp 的 Chat 逐字同构: send / poll / live / busy / cancel)
// =============================================================================
//   左右两翼同形: Chat = Async<ChatReq, ChatStep, Reply, ChatStream> → 镜像 ChatLive ⇄ Lab = Async<LabReq, LabStep, Commit, Progress> → 镜像 LabLive;
//     请求带的不可变上下文: system + Turns ⇄ 观察口径 ViewEnv; 有状态的一侧 (对话 Link ⇄ 候选台 Desk) 各自在管道外
//   ViewEnv  观察口径不可变快照 (Desk 缓存 shared_ptr<const ViewEnv>, 仅作用域 / 候选变动时刷新, 跨线程零拷贝); 作用域上下文直接持 Context, 开放位表 Opened 见 Scope.hpp
//   Bay      worker 上的只读台面: 全部后台工具统一收 env / flow / pipe (分段 step · 取消 cancelled; 无单工具专属字段); 与当场工具的会话台面 Seat (tools/Kit.hpp) 对仗
//   Lab      worker 跑 LabTask → 交回 GUI 线程的收尾 Commit (备料的结果, Desk) → 收尾的结果; 两者的类型与候选台同处 (Desk.hpp: 重算任务 Desk::recalc 同形, 两头的结果都空)
// =============================================================================

#include "rule/Sec.hpp"
#include "alpha/engine/Table.hpp"
#include "app/agent/Async.hpp"
#include "app/agent/Desk.hpp"
#include "base/Progress.hpp"

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace data::orders {
struct OrdersCatalog;
}

namespace alpha::engine {
struct FactorFlow;
}

namespace agent::app {

struct CandRef {
  std::string expr, error; // 最佳权重的具体式 (含方向) / 用不了的原因
};

struct ViewEnv {
  std::shared_ptr<const Context> ctx; // 作用域上下文 (持有期 / 费率 / 层 / 行末时刻 / 竞价行数 / 评估期首末日与全段交易日)
  alpha::engine::FactorScope fsc;
  Opened opened;
  std::unordered_map<std::string, CandRef> cands;
  std::shared_ptr<const data::orders::OrdersCatalog> orders;
  std::vector<rule::Exch> exchs; // [asset_id]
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

struct LabReq {
  bool batch = false;                 // 计算权优先级: 批量 (回测) / 交互 (其余)
  std::shared_ptr<const ViewEnv> env; // 观察口径 (研报库不要 = 空)
  LabTask task;
};

struct Bay {
  const ViewEnv &env;
  alpha::engine::FactorFlow &flow;
  const Async<LabReq, LabStep, Commit, base::Progress>::Pipe &pipe;
  void step(LabStep s) const { pipe.step(s); }
  bool cancelled() const { return pipe.cancel.load(std::memory_order_relaxed); }
};
// 在跑那件此刻的进度 (界面镜像)
struct LabLive {
  double frac = 0.0;
};

class Lab : public Async<LabReq, LabStep, Commit, base::Progress> {
public:
  Lab();
  void live(LabLive &dst) const; // 在跑那件此刻的进度
};

} // namespace agent::app
