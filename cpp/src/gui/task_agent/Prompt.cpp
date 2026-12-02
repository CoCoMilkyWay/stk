// Prompt — 见头文件
#include "gui/task_agent/Prompt.hpp"
#include "disk/Disk.hpp"
#include "gui/task_agent/Config.hpp"
#include "gui/task_agent/Text.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <sstream>
#include <string_view>
#include <utility>
#include <vector>

namespace GUI::Agent {

// =============================================================================
// 内部辅助
// =============================================================================
namespace {

using text::cell;
using text::num;
using KV = std::vector<std::pair<std::string_view, std::string>>;

constexpr size_t kTitleChars = 40;
constexpr size_t kWhyChars = 80;
constexpr std::string_view kFamilies = "prompt/families.md";

std::string slurp(const std::filesystem::path &p) {
  std::ifstream f(p, std::ios::binary);
  assert(f && "task_agent 原文不在");
  return {std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>()};
}

std::string fill(Msg m, const KV &kv) {
  return text::fill(LoadPrompt(m), [&](std::string_view key) -> std::string {
    if (const auto it = std::find_if(kv.begin(), kv.end(), [&](const auto &p) { return p.first == key; }); it != kv.end())
      return it->second;
    const ConstDef *c = const_of(key);
    if (!c)
      std::fprintf(stderr, "[agent] %s.md: 未知占位 {{%.*s}}\n", def(m).id, static_cast<int>(key.size()), key.data());
    assert(c && "模板占位键未知");
    return c->str();
  });
}

std::string remark_text(const std::string &r) {
  return r.empty() ? "" : "\n## 研究员对本会话的要求\n\n" + r + "\n\n只对这一段会话; 与上文的做法冲突处以它为准, 调用协议照旧.\n";
}

int visible(const std::vector<Result> &rs) {
  return static_cast<int>(std::count_if(rs.begin(), rs.end(), [](const Result &r) { return r.visible; }));
}

struct Family {
  std::string key, title, card;
};

std::vector<Family> families() {
  std::istringstream f(LoadText(kFamilies));
  std::vector<Family> out;
  for (std::string line; std::getline(f, line);) {
    if (line.starts_with("# ")) {
      const size_t sp = line.find(' ', 2);
      assert(sp != std::string::npos && "族卡标题 = # <族> <族名>");
      out.push_back({line.substr(2, sp - 2), line.substr(sp + 1), ""});
      continue;
    }
    assert((!out.empty() || line.empty()) && "族卡文件以 # <族> <族名> 起头");
    if (!out.empty())
      out.back().card += line + "\n";
  }
  for (Family &x : out)
    while (x.card.ends_with("\n\n"))
      x.card.pop_back();
  return out;
}

std::string leaves_text(const std::vector<Leaf> &leaves) {
  const std::vector<Family> fams = families();
  std::vector<std::string> order;
  for (const Leaf &l : leaves)
    if (std::find(order.begin(), order.end(), l.family) == order.end())
      order.push_back(l.family);
  std::string s;
  for (const std::string &k : order) {
    const auto f = std::find_if(fams.begin(), fams.end(), [&](const Family &x) { return x.key == k; });
    if (f == fams.end())
      std::fprintf(stderr, "[agent] %s: 族 %s 没有卡\n", TextPath(kFamilies).c_str(), k.c_str());
    assert(f != fams.end() && "特征族缺卡");
    std::vector<std::pair<std::string, std::vector<const Leaf *>>> groups;
    int n = 0;
    for (const Leaf &l : leaves) {
      if (l.family != k)
        continue;
      ++n;
      const std::string g = LeafWords(l.code).first;
      auto it = std::find_if(groups.begin(), groups.end(), [&](const auto &x) { return x.first == g; });
      if (it == groups.end())
        groups.push_back({g, {}}), it = groups.end() - 1;
      it->second.push_back(&l);
    }
    s += (s.empty() ? "## " : "\n## ") + f->title + " (" + std::to_string(n) + " 个)\n\n" + f->card;
    for (const auto &[g, ls] : groups) {
      s += "\n### " + g + ".*\n";
      for (const std::vector<const Leaf *> &kin : KinGroups(ls)) {
        const Leaf &l = *kin.front();
        s += "- " +
             (kin.size() == 1 ? LeafCol(l.code) + " " + cell(l.name_cn)
                              : KinName(kin) + " (" + std::to_string(kin.size()) + " 个; 首个 " + LeafCol(l.code) + " " + cell(l.name_cn) + ")") +
             (l.tf.empty() ? "" : " [" + l.tf + "]") + "\n";
      }
    }
  }
  return s;
}

std::string rows_of(const Context &c) {
  if (c.seg == 1)
    return "本层 (" + c.level + ") 每天 1 行: 15:00 算因子, 按当日收盘撮合价开仓 (同上表末行).";
  const size_t o = static_cast<size_t>(c.open);
  const std::string open = o == 1 ? "第 0 行 = 集合竞价段 [09:15, 09:30)"
                                  : "第 0.." + std::to_string(o - 1) + " 行 = 集合竞价段 [09:15, 09:30) 逐分钟一行 (行末 " + c.clock[0] + " … " + c.clock[o - 1] + ")";
  std::string tail;
  HoldId hold = kHoldT1;
  [[maybe_unused]] const bool known = hold_parse(c.hold_key, hold);
  assert(known && "Context::hold_key 须是持有期 token");
  for (int k = 0; k < c.seg; ++k)
    if (!hold_on(hold, geo_of(c.seg)).opens(k))
      tail += (tail.empty() ? "" : " / ") + c.clock[static_cast<size_t>(k)];
  return "本层 (" + c.level + ") 每天 " + std::to_string(c.seg) + " 行: " + open + "; 第 " + std::to_string(o) + " 行起连续竞价 (行末 " + c.clock[o] + ", " + c.clock[o + 1] +
         " … " + c.clock.back() + ", 午休不占行; 末行含收盘竞价)." +
         (tail.empty() ? ""
                       : "\n- **不开仓的行**: 持有期 " + c.hold + " 下, 行末 " + tail +
                             " 的行持有期越过 14:57 收盘竞价 (持有期被截短或建仓即平), 不开仓: 回测与观察都不统计这些行 (\"有统计\" 的行数因此少于总行数, 时段表里这几行写 —), 因子在这些行上的值不影响结果.");
}

// ---- 折叠成结论 (透明无黑盒) ----
std::string under(std::string_view s) {
  std::string o;
  for (size_t i = 0; i < s.size();) {
    const size_t e = std::min(s.find('\n', i), s.size());
    if (e > i)
      o += "  " + std::string(s.substr(i, e - i)) + "\n";
    i = e + 1;
  }
  return o;
}

std::string why_of(const Act &a) { return text::head(std::string_view(a.out.text).substr(0, a.out.text.find('\n')), kWhyChars); }

std::string first_line(const std::string &s) { return text::head(std::string_view(s).substr(0, s.find('\n')), kWhyChars); }

// 折叠后留的结论: 回测留模板与结局, 观察留关键数, 记录 / 问答留原文, 查询只留调用一行
std::string brief_of(const Act &a, int step) {
  if (!a.out.ok)
    return "- " + CallTitle(a, step) + ": " + why_of(a) + "\n";
  if (def(a.call.tool).keep)
    return "- " + CallTitle(a, step) + "\n" + under(a.out.text);
  return "- " + CallTitle(a, step) + (a.out.gist.empty() ? std::string() : ": " + a.out.gist) + "\n";
}

// 第 i 条消息 (i ≥ 1) 折成结论: 上一步的调用一行 (或重交要求一行) + 原样的插话
std::string folded(Steps ss, size_t i) {
  const Step &prev = ss[i - 1];
  const std::string body = prev.act ? brief_of(*prev.act, static_cast<int>(i)) : "- (上一条回复不合协议: " + first_line(prev.error) + ")\n";
  return "(已折叠, 只留结论)\n" + body + (ss[i].memo.empty() ? "" : MemoText(ss[i].memo));
}

// result 消息末尾的 "下一步" 提示, 按刚做完的调用给 (left = 本段预算还剩多少, 空 = 不限)
std::string next_step(const Act &a, bool test, const std::string &left) {
  const std::string budget = left.empty() ? "" : "\n\n本段预算还剩 " + left + "; 用完会话即停下, 收手前留出 finish 的一步.";
  if (test)
    return "按自检的做法接着调还没调过的工具与取值; 对照工具说明查上面的结果, 有问题即 note.issue. 全部调过后 note.issue 写总评, 再 finish." + budget;
  if (a.out.ok && a.call.tool == Tool::EvalFactor)
    return "先用观察看这个变体说明了什么 (分层在哪个时段 / 条件段变了、剥掉基准还剩多少、预期的方向是否兑现), 再决定下一步; 研究透了按 \"判优\" 挑最好的版本 finish 收尾." + budget;
  return "根据结果继续推进: 观察诊断机制、记录关键发现 / 缺口、或回测下一个变体; 研究透了按系统提示 \"判优\" 挑最好的版本 finish 收尾." + budget;
}

// 第 2..fold 条消息 (下标 [1, fold)) 折成结论, 0 = 不折; 原样留着的 = 第 fold 条起的消息与回复 (首条恒原样, 不计); fold 取 kFoldSteps 的倍数里使之不超 kCtxChars 的最小者, 末条恒原样
size_t fold_of(Steps ss) {
  const size_t n = ss.size();
  std::vector<size_t> tail(n + 1, 0);
  for (size_t i = n; i-- > 1;)
    tail[i] = tail[i + 1] + text::chars(TextOf(ss[i])) + text::chars(ss[i].reply.text);
  constexpr size_t kJump = kFoldSteps;
  size_t fold = 0;
  while (fold + kJump <= n - 1 && tail[std::max<size_t>(fold, 1)] > static_cast<size_t>(kCtxChars))
    fold += kJump;
  return fold;
}

} // namespace

// =============================================================================
// 公开函数
// =============================================================================
std::string CallTitle(const Act &a, int step) { return "[" + StepTag(step) + "] " + a.call.text(kTitleChars) + (a.out.ok ? "" : " — 没做成"); }

std::string StageOf(const Act &a, double frac) {
  const std::string pct = text::fmt(" %.0f%%", frac * 100.0);
  if (!a.laps.empty())
    return def(a.laps.back().step).name + pct;
  return def(a.call.tool).lab() && frac > 0.0 ? "执行中" + pct : std::string("执行中");
}

std::string ResultText(const Act &a, int step) {
  std::string s = "## " + CallTitle(a, step) + "\n\n" + a.out.text;
  if (!s.ends_with('\n'))
    s += '\n';
  return s + '\n';
}

std::filesystem::path TextPath(std::string_view rel) { return disk::root() / "cpp/include/gui/task_agent" / rel; }

std::string LoadText(std::string_view rel) { return slurp(TextPath(rel)); }

std::filesystem::path PromptPath(Msg m) { return TextPath(std::string("prompt/") + def(m).id + ".md"); }

std::string LoadPrompt(Msg m) { return slurp(PromptPath(m)); }

void SavePrompt(Msg m, const std::string &text) {
  std::ofstream f(PromptPath(m), std::ios::binary | std::ios::trunc);
  assert(f && "提示词模板写不开");
  f << text;
  assert(f.good() && "提示词模板写入失败");
}

std::string SystemMessage(const Context &c, const Gate &g, bool ask) {
  text::Table ops({"算子", "中文名", "签名 (元与参数的值域)", "输出域", "定义", "说明"});
  for (const Op &o : c.ops)
    ops.add({o.name, o.name_cn, "$" + o.sig + "$", o.out, "$" + o.tex + "$", o.note});
  return fill(Msg::System, {{"pool", c.pool},
                            {"pool_cn", c.pool_cn},
                            {"level", c.level},
                            {"seg", std::to_string(c.seg)},
                            {"rows", rows_of(c)},
                            {"hold", c.hold},
                            {"hold_key", c.hold_key},
                            {"hold_desc", c.hold_desc},
                            {"window", "最近 " + std::to_string(c.years) + " 年, " + c.window},
                            {"srcs", c.srcs},
                            {"roll_parts", std::to_string(c.roll_parts)},
                            {"search_pts", std::to_string(c.search_pts)},
                            {"ts_root_d", std::to_string(c.ts_root_d)},
                            {"max_d", std::to_string(c.max_d)},
                            {"gate", num(g.min)},
                            {"ask", ask ? "遇到关键分岔可用 ask_human 问研究员" : "研究员不参与决策, 没有 ask_human; 拿不准的按系统提示自己定, 规则卡住了写 note.issue (idea)"},
                            {"tools", ToolsDoc(ask)},
                            {"leaves", leaves_text(c.leaves)},
                            {"ops", ops.str()}});
}

std::string FirstMessage(const Context &c, int tried, const std::string &notes, bool ask, const std::string &remark, const std::string &left) {
  return fill(Msg::First, {{"hold", c.hold},
                           {"remark", remark_text(remark)},
                           {"budget", left.empty() ? "不限" : left + " (用完会话即停下, 收手前留出 finish 的一步)"},
                           {"tried", std::to_string(tried)},
                           {"library", std::to_string(visible(c.library))},
                           {"notes", notes},
                           {"start", ask ? "要研究员定的事 (从哪个因子起步、往哪个方向挖) 可以先看几眼数据再用 ask_human 问, 也可以不问"
                                         : "自己定下要做的那一个因子 (新起, 或从已试候选 / 正式库里挑) 和方向"}});
}

std::string TestMessage(bool ask, const std::string &remark) {
  std::string tools;
  for (const Tool t : kVals<Tool>)
    if (t != Tool::AskHuman || ask)
      tools += (tools.empty() ? "" : ", ") + std::string(def(t).id);
  return fill(Msg::Test, {{"tools", tools},
                          {"remark", remark_text(remark)},
                          {"ask", ask ? "ask_human 也要测: 问 1 道题 (例: 先测哪类工具), 研究员答完再接着测" : "本会话没有 ask_human, 不测它"}});
}

std::string ResultMessage(const Act &a, int step, bool test, const std::string &left) {
  return fill(Msg::Result, {{"result", ResultText(a, step)}, {"next", next_step(a, test, left)}});
}

std::string RetryMessage(const std::string &error) {
  std::string list;
  for (size_t i = 0; i <= error.size();) {
    const size_t e = std::min(error.find('\n', i), error.size());
    list += (list.empty() ? "- " : "\n- ") + error.substr(i, e - i);
    i = e + 1;
  }
  return fill(Msg::Retry, {{"errors", list}});
}

std::string MemoText(const std::string &memo) {
  return "\n# 研究员插话\n\n" + memo + "\n\n这是研究员在会话中途给的意见: 与上文的做法冲突处以它为准, 调用协议照旧.\n";
}

std::string TextOf(const Step &sp) { return sp.memo.empty() ? sp.user : sp.user + MemoText(sp.memo); }

llm::Turns TurnsOf(Steps ss) {
  assert(!ss.empty());
  const size_t fold = fold_of(ss);
  llm::Turns t;
  for (size_t i = 0; i < ss.size(); ++i) {
    t.push_back({true, i > 0 && i < fold ? folded(ss, i) : TextOf(ss[i])});
    if (i + 1 == ss.size())
      break;
    assert(ss[i].span.ended() && (ss[i].act || !ss[i].error.empty()) && "此前各步都收成了回复");
    t.push_back({false, ss[i].reply.text.empty() ? std::string("(空回复)") : ss[i].reply.text});
  }
  return t;
}

} // namespace GUI::Agent
