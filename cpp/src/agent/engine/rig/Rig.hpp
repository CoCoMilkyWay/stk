//   Rig  实验台底座 (Desk + Lab + Notes + 时间线 + doomed + 钟 Watch): bind 绑作用域 (会话 / 工作台 / 输出样例 / Mine 页浏览同一处);
//        末步调用的一生 open → pump (Lab) / answer (Human) → 收尾; abort 随时作废; restore 存档复原
//        时段一律按 Rig 自己的钟落 (会话的钟可定格, 工作台恒走), 调用方不传时刻
#pragma once

#include "agent/engine/lab/Lab.hpp"
#include "agent/engine/rig/Action.hpp"
#include <set>
#include <string>
#include <vector>

namespace agent {

// ---- 统一调用底座 Rig (Mine / Bench 共用): 只驱动末步的调用 ----
struct Rig {
  Desk desk;
  Lab lab;
  Notes notes;
  std::vector<Step> timeline;
  std::vector<std::string> doomed;
  Watch watch;

  double now() const { return watch.now(); }
  int step() const { return static_cast<int>(timeline.size()); }
  Tally tally() const { return tally_of(timeline, now()); }
  const Act *acting() const; // 末步在跑或待做的调用 (没有 = 空)
  bool asking() const;       // 末步的调用在等研究员答 (问卷已交出, 未收尾)
  bool busy() const { return acting() || lab.busy(); }
  bool refreshing() const { return refreshing_; }

  Seat seat(const Gate &gate, std::string_view session, bool gpu); // 本调用 = 末步的
  void bind(const Ground &g, const Scope &sc, bool test);          // 绑作用域 (须 Lab 闲着): 候选台重绑 + 全局记录按目录载入; 时间线不动
  void flush();
  bool refresh(); // 统计不在当前评估期上的已试候选 / 正式库按原权重在当前评估期上重算 (Desk::recalc 交 Lab, 每个每次绑定至多一回); true = 在算

  bool open_act(Seat &s); // 开拍; true = 当场做完 (Sync, 或备料即收尾的 Lab)
  bool pump_act();        // 收 Lab 的 tick (分段 / 收尾; 重算收尾即重扫候选); true = 末步调用刚做完
  void answer_act();      // 交 ask_human 的答案
  void abort_act();       // 作废在跑的 (落了文件的回测删候选)
  void restore(Seat &s);  // 读回的各结果在当前台面上复原 (bind + redo)

private:
  bool refreshing_ = false;
  std::set<std::string> refreshed_; // 本次绑定里交过重算的 (Desk::recalc 的 seen; 算不成的不再重交)
};

} // namespace agent
