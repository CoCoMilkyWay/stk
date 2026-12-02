#pragma once

// =============================================================================
// ask_human — 问研究员: Human 形: 交出问卷 (已按推荐预选) → 研究员逐题点选 + 附言, 交答案时成文; 折叠后原文照留; 存档复原
// =============================================================================
//   说明 tools/ask_human/README.md; 实现 tools/ask_human/AskHuman.cpp
// =============================================================================

#include "gui/task_agent/tools/Page.hpp"

#include <utility>

namespace GUI::Agent {

struct AskRes final : Res {
  Asked asked;
  AskRes() = default;
  explicit AskRes(Questions q) : asked(std::move(q)) {}
  Page page() const;
  std::string text() const override { return page().text(); }
  std::string fold(const Call &c) const override;
  std::string title() const override;
  nlohmann::ordered_json save() const override;
  static ResPtr load(const Call &c, const nlohmann::ordered_json &j, Seat &s);
  void draw() const override;
};

void AutoAnswer(Asked &a); // 输出样例的后门: 首题照推荐, 其余题挑一个没推荐的, 附一句言

} // namespace GUI::Agent
