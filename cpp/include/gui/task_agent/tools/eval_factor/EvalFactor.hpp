#pragma once

// =============================================================================
// eval_factor — 调参: Lab 形: 核验落盘 (GUI 备料) → Search + Run (Lab) → 入表封存 (GUI 收尾 Commit)
// =============================================================================
//   三种结局: 有权重 (最佳式 · 判优表 · 累计分层 · 分年) / 无权重 (一行原因 + 先看什么) / 没做成 (没落文件或 BROKEN)
//   账本作用 = 落下的候选文件 + 结局; 作废 = 删候选记未落; 存档复原; 以上随候选的结局由 redo 重排
//   原文 ⇄ 展示同一份 Page (page()); 展示另画参数点窗目标线 / 累计 rIC / 分层图 (ui/eval_factor/EvalFactor.cpp); 说明 tools/eval_factor/README.md
// =============================================================================

#include "gui/task_agent/tools/Kit.hpp"

#include <memory>
#include <string>

namespace GUI::Layer {
struct LayerDerived;
}

namespace GUI::Agent {

struct TrialRes final : Res {
  Staged st;
  Gate gate;
  Fee fee;
  HoldId hold = kHoldT1;
  int seg = 1, open = 0, days = 0, assets = 0;      // 层每日行数 / 竞价行数 / 评估期日数 / 池轴只数
  std::string level;                                // 因子层名
  bool hollow = false;                              // 输出样例的后门 (测试目录): 跳过了 Search, 按无权重收尾
  mutable int hot = -1;                             // 展示: 上帧悬停的参数点 (Sweep::pts 下标; 图 ↔ 表联动)
  mutable int cursor = -1;                          // 展示: 分层图的光标日
  mutable std::shared_ptr<Layer::LayerDerived> lay; // 展示: st.res.daily 派生的分层线 (首画时建)
  Verdict outcome() const;                          // 结局 (跳过了 Search 的 = 无权重, 否则 = 候选的)
  const Weight *shown() const;                      // 可展示统计的最佳权重 (有权重且在当前评估期上; 否则空)
  Page page() const;                                // 按候选此刻的结局成版
  void redo() override;                             // 候选的结局变了 (备料 / 收尾 / 作废 / 复原): 做成与否 · 版式 · 结局 · 一行 · 折叠 (达门槛与否 + 最佳一行) · 账本作用
  bool abort() override;
  nlohmann::ordered_json save() const override;
  static ResPtr load(const Call &c, const nlohmann::ordered_json &j, Seat &s); // 候选的结局取候选台此刻的
  void draw() const override;
};

} // namespace GUI::Agent
