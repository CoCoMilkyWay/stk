#pragma once

// =============================================================================
// ask_human — 问研究员: Human 形: 交出问卷 (已按推荐预选) → 研究员逐题点选 + 附言, 交答案时成文; 折叠后原文照留; 存档复原
// =============================================================================
//   问卷 Asked = 问题 (调用的 questions, 协议层已校验) + 逐题的作答 Pick + 附言; 点选界面 ui::edit_asked (Mine 与 Bench 同一份)
//   说明 tools/ask_human/README.md; 实现 tools/ask_human/AskHuman.cpp
// =============================================================================

#include "gui/task_agent/tools/Kit.hpp"

#include <string>
#include <utility>
#include <vector>

namespace GUI::Agent {

struct Pick {
  std::vector<bool> on;
  bool other = false;
  std::string text;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Pick, on, other, text)

struct Asked {
  Questions qs;
  std::vector<Pick> picks; // 开拍即按推荐预选
  std::string note;
  Asked() = default;
  explicit Asked(Questions q);
};

struct AskRes final : Res {
  Asked asked;
  AskRes() = default;
  explicit AskRes(Questions q) : asked(std::move(q)) {}
  void redo() override; // 按此刻的作答重排: 每题一节 (选了 · 是否照推荐) + 附言; 折叠后原文照留
  nlohmann::ordered_json save() const override;
  static ResPtr load(const Call &c, const nlohmann::ordered_json &j, Seat &s);
};

void AutoAnswer(Asked &a); // 输出样例的后门: 首题照推荐, 其余题挑一个没推荐的, 附一句言

} // namespace GUI::Agent
