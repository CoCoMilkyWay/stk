// ask_human — 问研究员: questions → 研究员逐题点选 + 附言 → 每题一节 (选了 · 是否照推荐) + 附言
#include "gui/task_agent/tools/ask_human/AskHuman.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/ui/Widgets.hpp"

#include <cassert>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

constexpr size_t kAskChars = 40; // 一行结论里首个问题的字数

Page AskRes::page() const {
  assert(asked.picks.size() == asked.qs.size());
  Page p;
  p.h3("回答");
  for (size_t i = 0; i < asked.qs.size(); ++i) {
    const Question &q = asked.qs[i];
    const Pick &k = asked.picks[i];
    const std::string got = Answered(q, k);
    const bool same = k.on == q.recommended && !(k.other && !k.text.empty());
    std::vector<Item> v{"选了: " + (got.empty() ? std::string("(未选, 你自定)") : got) + (same && !got.empty() ? " (照你的推荐)" : "")};
    if (!same)
      v.emplace_back("没照你的推荐: " + Picked(q, q.recommended));
    p.h4(std::to_string(i + 1) + ". " + q.prompt).bullets(std::move(v));
  }
  p.h4("附言").bullets({asked.note.empty() ? std::string("(无)") : text::flat(asked.note)});
  return p;
}

std::string AskRes::fold(const Call &c) const { return c.text() + " — 原文照留 (问答不折)\n\n" + text(); }

std::string AskRes::title() const { return std::to_string(asked.qs.size()) + " 个问题 · " + text::head(asked.qs.front().prompt, kAskChars); }

json AskRes::save() const { return {{"picks", asked.picks}, {"note", asked.note}}; }

ResPtr AskRes::load(const Call &c, const json &j, Seat &) {
  auto q = std::make_shared<AskRes>(QuestionsOf(c));
  j.at("picks").get_to(q->asked.picks);
  j.at("note").get_to(q->asked.note);
  assert(q->asked.picks.size() == q->asked.qs.size());
  return q;
}

void AskRes::draw() const { ui::draw_asked(asked); }

ToolOut AskHuman(const Call &c, Seat &) { return {.res = std::make_shared<AskRes>(QuestionsOf(c))}; }
std::string HeadAskHuman(const Call &c) { return c.text(); }

void AutoAnswer(Asked &a) {
  for (size_t i = 0; i < a.qs.size(); ++i) {
    const Question &q = a.qs[i];
    Pick &p = a.picks[i];
    p.on = q.recommended;
    if (i == 0)
      continue;
    for (size_t j = 0; j < q.options.size(); ++j)
      if (!q.recommended[j]) {
        p.on.assign(q.options.size(), false), p.on[j] = true;
        break;
      }
  }
  a.note = "先把已试最好的候选弄清楚, 再考虑新方向";
}

Draw SampleAskAnswered(Feed &p) {
  return {.tool = Tool::AskHuman,
          .args = {{"questions",
                    json::array({{{"prompt", "从哪个方向起步?"}, {"options", json::array({"接着做已试最好的候选", "新起一个 " + p.leaf() + " 方向", "先查研报再定"})}, {"recommended", json::array({0})}},
                                 {{"prompt", "换手与净多空怎么取舍?"}, {"options", json::array({"要净多空最高的", "换手压到年 30 倍以内"})}, {"recommended", json::array({0})}}})}}};
}

} // namespace GUI::Agent
