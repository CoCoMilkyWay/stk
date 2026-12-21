#pragma once

// =============================================================================
// eval_factor — 调参: Lab 形: 核验落盘 (GUI 备料) → Search + Run (Lab) → 入表封存 (GUI 收尾 Commit)
// =============================================================================
//   三种结局 = 三个模式: 有权重 (最佳式 · 判优表 · 累计分层 · 分年) / 无权重 (一行原因 + 先看什么) / 没做成 (没落文件 / BROKEN / 复原时文件已不在或统计不在当前评估期上)
//   账本作用 = 落下的候选文件 + 结局; 作废 = 删候选记未落; 存档复原; 以上随候选的结局由 redo 重排
//   原文 ⇄ 展示同一份 Page (page()); 展示另画参数点窗目标线 / 累计 rIC / 分层图 (agent/gui/tools/eval_factor/EvalFactor.cpp); 说明 tools/eval_factor/README.md
// =============================================================================

#include "agent/app/tools/Rig.hpp"

#include <memory>

namespace alpha::gui::layers {
struct LayerDerived;
}

namespace agent::app {

struct TrialRes final : Res {
  Staged st;
  std::shared_ptr<const Context> ctx; // 作用域上下文 (持有期 / 费率 / 层的行 / 评估期日数 / 池轴只数)
  Gate gate;
  mutable int hot = -1;                                          // 展示: 上帧悬停的参数点 (Sweep::pts 下标; 图 ↔ 表联动)
  mutable int cursor = -1;                                       // 展示: 分层图的光标日
  mutable std::shared_ptr<alpha::gui::layers::LayerDerived> lay; // 展示: st.res.daily 派生的分层线 (首画时建)
  const Weight *shown() const;                                   // 可展示统计的最佳权重 (有权重且在当前评估期上; 否则空)
  Page page() const;                                             // 按候选此刻的结局成版
  void redo() override;                                          // 候选的结局变了 (备料 / 收尾 / 作废 / 复原): 模式 · 做成与否 · 版式 · 一行 · 折叠 (达门槛与否 + 最佳一行) · 账本作用
  bool abort() override;
  nlohmann::ordered_json save() const override;
  static ResPtr load(const Call &c, const nlohmann::ordered_json &j);
  void bind(Seat &s) override; // 候选的结局取候选台此刻的
  void draw() const override;
};

} // namespace agent::app
