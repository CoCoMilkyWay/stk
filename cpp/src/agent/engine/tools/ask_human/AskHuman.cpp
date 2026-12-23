// ask_human — 问研究员: questions → 研究员逐题点选 + 附言 → 每题一节 (选了 · 是否照推荐) + 附言
#include "agent/engine/tools/ask_human/AskHuman.hpp"
#include "agent/engine/base/Text.hpp"
#include "agent/engine/rig/Feed.hpp"
#include "lib/disk/Disk.hpp" // need

#include <cassert>

namespace agent {

using json = nlohmann::ordered_json;

namespace {

constexpr size_t kTitleChars = 40; // 一行结论里首个问题的字数

// 选中的选项 "a; b"
std::string picked(const Question &q, const std::vector<bool> &mask) {
  assert(mask.size() == q.opt.size());
  std::string s;
  for (size_t j = 0; j < q.opt.size(); ++j)
    if (mask[j])
      s += (s.empty() ? "" : "; ") + q.opt[j];
  return s;
}

// 一题的作答: 选中的选项 [+ "其他: 附言"]
std::string answered(const Question &q, const Pick &p) {
  std::string s = picked(q, p.on);
  if (p.other && !p.text.empty())
    s += (s.empty() ? "" : "; ") + ("其他: " + p.text);
  return s;
}

} // namespace

Asked::Asked(Questions q) : qs(std::move(q)) {
  for (const Question &x : qs)
    picks.push_back({x.recommended, false, {}});
}

void AskRes::redo() {
  assert(asked.picks.size() == asked.qs.size());
  mode = Mode::AskAnswered;
  Page &p = pg = {};
  p.h3("回答");
  for (size_t i = 0; i < asked.qs.size(); ++i) {
    const Question &q = asked.qs[i];
    const Pick &k = asked.picks[i];
    const std::string got = answered(q, k);
    const bool same = k.on == q.recommended && !(k.other && !k.text.empty());
    std::vector<Item> v{"选了: " + (got.empty() ? std::string("(未选, 你自定)") : got) + (same && !got.empty() ? " (照你的推荐)" : "")};
    if (!same)
      v.emplace_back("没照你的推荐: " + picked(q, q.recommended));
    p.h4(std::to_string(i + 1) + ". " + q.prompt).bullets(std::move(v));
  }
  p.h4("附言").bullets({asked.note.empty() ? std::string("(无)") : base::str::flat(asked.note)});
  title = std::to_string(asked.qs.size()) + " 个问题 · " + base::str::head(asked.qs.front().prompt, kTitleChars);
  gist = "原文照留 (问答不折)", keep = true;
}

json AskRes::save() const { return {{"picks", asked.picks}, {"note", asked.note}}; }

ResPtr AskRes::load(const Call &c, const json &j) {
  auto q = std::make_shared<AskRes>(questions_of(c));
  j.at("picks").get_to(q->asked.picks);
  j.at("note").get_to(q->asked.note);
  const Asked &a = q->asked;
  disk::need(a.picks.size() == a.qs.size(), "存档: 问卷作答题数不符");
  for (size_t i = 0; i < a.qs.size(); ++i)
    disk::need(a.picks[i].on.size() == a.qs[i].opt.size(), "存档: 问卷作答选项数不符");
  return q;
}

ResPtr run_ask_human(const Call &c, Seat &) { return std::make_shared<AskRes>(questions_of(c)); }

void auto_answer(Asked &a) {
  for (size_t i = 0; i < a.qs.size(); ++i) {
    const Question &q = a.qs[i];
    Pick &p = a.picks[i];
    p.on = q.recommended;
    if (i == 0)
      continue;
    for (size_t j = 0; j < q.opt.size(); ++j)
      if (!q.recommended[j]) {
        p.on.assign(q.opt.size(), false), p.on[j] = true;
        break;
      }
  }
  a.note = "先把已试最好的候选弄清楚, 再考虑新方向";
}

template <>
Draw sample<Mode::AskAnswered>(Feed &p) {
  return {.tool = Tool::AskHuman,
          .args = {{"questions",
                    json::array({{{"prompt", "从哪个方向起步?"}, {"options", json::array({"接着做已试最好的候选", "新起一个 " + p.leaf() + " 方向", "先查研报再定"})}, {"recommended", json::array({0})}},
                                 {{"prompt", "换手与净多空怎么取舍?"}, {"options", json::array({"要净多空最高的", "换手压到年 30 倍以内"})}, {"recommended", json::array({0})}}})}}};
}

// 没做成只由研究员取消落出: 取材同已答 (输出样例自动作答, 记 "造不出")
template <>
Draw sample<Mode::AskFail>(Feed &p) { return sample<Mode::AskAnswered>(p); }

} // namespace agent
