#include "agent/app/Prompt.hpp"
#include "agent/engine/base/Config.hpp"
#include "agent/engine/base/Text.hpp"
#include "lib/base/os/Sys.hpp" // file_text

#include "features/engine/schema/Meta.hpp"
#include "lib/factor/contract/Domain.hpp"
#include "lib/factor/search/Config.hpp"
#include "lib/factor/stat/model/Mode.hpp"
#include "lib/factor/stat/model/Roll.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <map>
#include <sstream>
#include <string_view>
#include <utility>
#include <vector>

namespace agent::app {

// ============================================================================
// 内部辅助
// ============================================================================
namespace {

using text::cell;
using text::num;
using KV = std::vector<std::pair<std::string, std::string>>;

constexpr std::string_view kFamilies = "app/prompt/families.md";
constexpr std::string_view kRows = "app/prompt/rows.md";
constexpr std::string_view kRowsKeys = "layer"; // 叶段 rows.md 填的键 (同 MsgDef::keys)

// 原文 rel 的模板 t 按 kv 填: kv 的键恰是 keys (空格隔开), 占位 = kv 的键或常量键, 未知即 assert
std::string fill_text(std::string_view rel, const std::string &t, std::string_view keys, const KV &kv) {
  const std::vector<std::string> ks = text::words(keys);
  assert(kv.size() == ks.size() && std::ranges::all_of(kv, [&](const auto &p) { return std::ranges::contains(ks, p.first); }) && "填的键恰是原文声明的键");
  return text::fill(t, [&](std::string_view key) -> std::string {
    if (const auto it = std::find_if(kv.begin(), kv.end(), [&](const auto &p) { return p.first == key; }); it != kv.end())
      return it->second;
    const ConstDef *c = const_of(key);
    if (!c)
      std::fprintf(stderr, "[agent] %s: 未知占位 {{%.*s}}\n", text_path(rel).c_str(), static_cast<int>(key.size()), key.data());
    assert(c && "模板占位键未知");
    return c->str();
  });
}

std::string prompt_rel(Msg m) { return std::string("app/prompt/") + def(m).id + ".md"; }

std::string fill(Msg m, const KV &kv) { return fill_text(prompt_rel(m), load_prompt(m), def(m).keys, kv); }

// 各键填空值 (自检试填)
KV blank(std::string_view keys) {
  KV kv;
  for (std::string &k : text::words(keys))
    kv.emplace_back(std::move(k), "");
  return kv;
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
  std::istringstream f(load_text(kFamilies));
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

// 族 k 的卡; 没有即 assert
const Family &card_of(const std::vector<Family> &fams, const std::string &k) {
  const auto f = std::find_if(fams.begin(), fams.end(), [&](const Family &x) { return x.key == k; });
  if (f == fams.end())
    std::fprintf(stderr, "[agent] %s: 族 %s 没有卡\n", text_path(kFamilies).c_str(), k.c_str());
  assert(f != fams.end() && "特征族缺卡");
  return *f;
}

std::string leaves_text(const std::vector<Leaf> &leaves) {
  const std::vector<Family> fams = families();
  std::vector<std::string> order;
  for (const Leaf &l : leaves)
    if (std::find(order.begin(), order.end(), l.family) == order.end())
      order.push_back(l.family);
  std::string s;
  for (const std::string &k : order) {
    const Family &f = card_of(fams, k);
    std::vector<std::pair<std::string, std::vector<const Leaf *>>> groups;
    int n = 0;
    for (const Leaf &l : leaves) {
      if (l.family != k)
        continue;
      ++n;
      const std::string g = leaf_words(l.code).first;
      auto it = std::find_if(groups.begin(), groups.end(), [&](const auto &x) { return x.first == g; });
      if (it == groups.end())
        groups.push_back({g, {}}), it = groups.end() - 1;
      it->second.push_back(&l);
    }
    s += (s.empty() ? "## " : "\n## ") + f.title + " (" + std::to_string(n) + " 个)\n\n" + f.card;
    for (const auto &[g, ls] : groups) {
      s += "\n### " + g + ".*\n";
      for (const std::vector<const Leaf *> &kin : kin_groups(ls)) {
        const Leaf &l = *kin.front();
        s += "- " +
             (kin.size() == 1 ? leaf_col(l.code) + " " + cell(l.name_cn)
                              : kin_name(kin) + " (" + std::to_string(kin.size()) + " 个; 首个 " + leaf_col(l.code) + " " + cell(l.name_cn) + ")") +
             (l.tf.empty() ? "" : " [" + l.tf + "]") + "\n";
      }
    }
  }
  return s;
}

std::string rows_of(const Context &c) {
  if (c.seg == 1)
    return "本层 (" + c.level + ") 每天 1 行: 15:00 收盘时算一次因子 (只用到该时刻为止的数据), 随即按当日收盘撮合价开仓; 清仓按持有期.\n- **参数按行**: d (窗长 / 滞后) 按本层的行计, 即交易日.";
  const size_t o = static_cast<size_t>(c.open);
  const std::string open = o == 1 ? "第 0 行 = 集合竞价段 [09:15, 09:30)"
                                  : "第 0.." + std::to_string(o - 1) + " 行 = 集合竞价段 [09:15, 09:30) 逐分钟一行 (行末 " + c.clock[0] + " … " + c.clock[o - 1] + ")";
  std::string tail;
  for (int k = 0; k < c.seg; ++k)
    if (!hold_on(c.hold, factor::geo_of(c.seg)).opens(k))
      tail += (tail.empty() ? "" : " / ") + c.clock[static_cast<size_t>(k)];
  const std::string layer = "本层 (" + c.level + ") 每天 " + std::to_string(c.seg) + " 行: " + open + "; 第 " + std::to_string(o) + " 行起连续竞价 (行末 " + c.clock[o] + ", " + c.clock[o + 1] +
                            " … " + c.clock.back() + ", 午休不占行; 末行含收盘竞价)." +
                            (tail.empty() ? ""
                                          : "\n- **不开仓的行**: 持有期 " + hold_name(c.hold) + " 下, 行末 " + tail +
                                                " 的行持有期越过 14:57 收盘竞价 (持有期被截短或建仓即平), 不开仓: 回测与观察都不统计这些行 (\"有统计\" 的行数因此少于总行数, 时段表里这几行写 —), 因子在这些行上的值不影响结果.");
  std::string s = fill_text(kRows, load_text(kRows), kRowsKeys, {{"layer", layer}});
  while (s.ends_with('\n'))
    s.pop_back();
  return s;
}

std::string eg_leaf(const Context &c) {
  const auto at = [&](const Leaf &l) { return l.code.find("." + c.grid + ".") != std::string::npos; };
  for (const Leaf &l : c.leaves)
    if (at(l) && leaf_col(l.code).starts_with("close"))
      return l.code;
  const auto it = std::find_if(c.leaves.begin(), c.leaves.end(), at);
  assert(it != c.leaves.end() && "开会话前已查过有开放的本层叶 (catalog::open_miss)");
  return it->code;
}

// ---- 折叠成结论 (透明无黑盒) ----
// 第 i 条消息 (i ≥ 1) 折成结论: 上一步调用折叠后留的 (或重交要求一句) + 原样的插话
std::string folded(Steps ss, size_t i) {
  const Step &prev = ss[i - 1];
  const std::string body = prev.act ? fold_text(*prev.act, static_cast<int>(i)) + "\n" : "[已折叠] [" + step_tag(static_cast<int>(i)) + "] 不合协议, 没执行: " + text::why(prev.error) + "\n";
  return body + (ss[i].memo.empty() ? "" : memo_text(ss[i].memo));
}

// result 消息末尾的 "下一步" 提示, 按刚做完的调用给 (left = 本段预算还剩多少, 空 = 不限)
std::string next_step(const Act &a, bool test, const std::string &left) {
  const std::string budget = left.empty() ? "" : "\n\n本段预算还剩 " + left + "; 用完会话即停下, 收手前留出 finish 的一步.";
  if (test)
    return "按自检的做法接着调还没调过的工具与模式; 对照工具说明查上面的结果, 有问题即 note.issue. 全部调过后 note.issue 写总评, 再 finish." + budget;
  if (a.out.ok && a.call.tool == Tool::EvalFactor)
    return "先拿候选名用 view 的因子模式看这个变体说明了什么 (分层在哪个时段 / 月份变了、剥掉参照还剩多少、持仓两端是否如机制所说), 再决定下一步; 研究透了按 \"判优\" 挑最好的版本 finish 收尾." +
           budget;
  return "根据结果继续推进: 观察诊断机制、记录关键发现 / 缺口、或调参下一个变体; 研究透了按 \"判优\" 挑最好的版本 finish 收尾." + budget;
}

// 读数规则块去重 (rig/Page.hpp 文件头): 规则块 = "- 口径" / "- 读法" 一行 + 其下缩进更深的各行; 与 seen 里逐字相同的只写 "- 口径: 同 [#N]",
// 头一回出现的记成本条 (step = 本条交回的调用编号). 只在原样留着的消息上依次走: 首次出现的那条折叠了, 首次随之后移 (前缀只在折叠点跳时变)
using Rules = std::map<std::string, int, std::less<>>;

std::string squeeze(std::string msg, int step, Rules &seen) {
  static const std::string how = std::string("- ") + kHow, read = std::string("- ") + kRead;
  if (!msg.contains(how) && !msg.contains(read))
    return msg;
  const std::vector<std::string_view> ls = base::str::lines(msg);
  const auto indent = [](std::string_view l) { return l.find_first_not_of(' '); };
  std::string out;
  size_t pos = 0;
  for (size_t i = 0; i < ls.size();) {
    const std::string_view head = ls[i++];
    const size_t d = indent(head);
    if (d == std::string_view::npos || (head.substr(d) != how && head.substr(d) != read))
      continue;
    while (i < ls.size() && indent(ls[i]) != std::string_view::npos && indent(ls[i]) > d)
      ++i;
    const std::string_view block(head.data(), ls[i - 1].data() + ls[i - 1].size());
    if (const auto it = seen.find(block); it != seen.end()) {
      const size_t start = static_cast<size_t>(head.data() - msg.data());
      out.append(msg, pos, start + head.size() - pos);
      out += ": 同 [" + step_tag(it->second) + "]";
      pos = start + block.size();
    } else {
      seen.emplace(block, step);
    }
  }
  if (!pos)
    return msg;
  out.append(msg, pos);
  return out;
}

// 第 2..fold 条消息 (下标 [1, fold)) 折成结论, 0 = 不折; 原样留着的 = 第 fold 条起的消息与回复 (首条恒原样, 不计; 字数按规则块去重后的算);
// fold 取 kFoldSteps 的倍数里使之不超 kCtxChars 的最小者, 末条恒原样
size_t fold_of(Steps ss) {
  const size_t n = ss.size();
  size_t fold = 0;
  while (fold + kFoldSteps < n) {
    Rules seen;
    size_t chars = 0;
    for (size_t i = std::max<size_t>(fold, 1); i < n && chars <= kCtxChars; ++i)
      chars += base::str::chars(squeeze(text_of(ss[i]), static_cast<int>(i), seen)) + base::str::chars(ss[i].reply.text);
    if (chars <= kCtxChars)
      break;
    fold += kFoldSteps;
  }
  return fold;
}

} // namespace

// ============================================================================
// 公开函数
// ============================================================================
std::string call_title(const Act &a, int step) { return "[" + step_tag(step) + "] " + a.call.text() + (a.out.tag().empty() ? "" : " — " + std::string(a.out.tag())); }

std::string fold_text(const Act &a, int step) { return "[已折叠] [" + step_tag(step) + "] " + a.out.fold; }

std::string doing_text(const Act &a, double frac) {
  const std::string pct = text::fmt(" %.0f%%", frac * 100.0);
  if (!a.laps.empty())
    return def(a.laps.back().step).name + pct;
  return def(a.call.tool).lab() && frac > 0.0 ? "执行中" + pct : std::string("执行中");
}

std::string res_text(const Act &a, int step) {
  std::string s = "## " + call_title(a, step) + "\n\n" + a.out.text;
  if (!s.ends_with('\n'))
    s += '\n';
  return s + '\n';
}

std::filesystem::path prompt_path(Msg m) { return text_path(prompt_rel(m)); }

std::string load_prompt(Msg m) { return base::file_text(prompt_path(m).c_str()); }

void save_prompt(Msg m, const std::string &text) { text::write_file(prompt_path(m), text); }

void check_texts() {
  const std::vector<Family> fams = families();
  for (const features::TierId t : features::kTierIds)
    for (size_t l = 0; l < features::kLevelCount; ++l)
      for (const features::ColMeta &m : features::meta::features(t, l))
        if (m.data_type == features::FeatureDataType::TS || m.data_type == features::FeatureDataType::CS)
          card_of(fams, features::node_family(m.file));
  for (const Msg m : kVals<Msg>)
    fill(m, blank(def(m).keys));
  fill_text(kRows, load_text(kRows), kRowsKeys, blank(kRowsKeys));
  for (const Box b : kVals<Box>)
    box_doc(b);
}

std::string system_msg(const Context &c, const Gate &g, bool ask) {
  text::Table ops({"算子", "中文名", "签名 (元与参数的值域)", "输出域", "定义", "说明"});
  for (const Op &o : c.ops)
    ops.add({o.name, o.name_cn, "$" + o.sig + "$", o.out, "$" + o.tex + "$", o.note});
  return fill(Msg::System, {{"pool", c.pool},
                            {"pool_cn", c.pool_cn},
                            {"level", c.level},
                            {"seg", std::to_string(c.seg)},
                            {"rows", rows_of(c)},
                            {"open_rows", c.seg == 1 ? "每天收盘那一行" : "含集合竞价段; 有不开仓的行时 \"行与时刻\" 里写明"},
                            {"hold", hold_name(c.hold)},
                            {"hold_key", std::string(hold_token(c.hold))},
                            {"hold_desc", c.hold_desc},
                            {"window", "最近 " + std::to_string(c.years) + " 年, " + c.window},
                            {"srcs", c.srcs},
                            {"roll_parts", std::to_string(factor::stat::kRollParts)},
                            {"search_pts", std::to_string(factor::search::kInit)},
                            {"ts_root_d", std::to_string(factor::stat::ts_norm_d(c.seg))},
                            {"max_d", std::to_string(factor::kMaxD)},
                            {"max_ops", std::to_string(factor::kMaxOps)},
                            {"gate", num(g.min)},
                            {"gate_turn", num(g.turn)},
                            {"ask", ask ? "遇到关键分岔可用 ask_human 问研究员" : "研究员不参与决策, 没有 ask_human; 拿不准的按系统提示自己定, 规则卡住了写 note.issue (idea)"},
                            {"tools", tools_doc(ask)},
                            {"leaves", leaves_text(c.leaves)},
                            {"eg_leaf", eg_leaf(c)},
                            {"ops", ops.str()}});
}

std::string first_msg(const Desk &d, const std::string &notes, bool ask, const std::string &remark, const std::string &left) {
  return fill(Msg::First, {{"hold", hold_name(d.ctx()->hold)},
                           {"remark", remark_text(remark)},
                           {"budget", left.empty() ? "不限" : left + " (用完会话即停下, 收手前留出 finish 的一步)"},
                           {"tried", std::to_string(visible(d.results()))},
                           {"library", std::to_string(visible(d.library()))},
                           {"notes", notes},
                           {"start", ask ? "要研究员定的事 (从哪个因子起步、往哪个方向挖) 可以先看几眼数据再用 ask_human 问, 也可以不问"
                                         : "自己定下要做的那一个因子 (新起, 或从已试候选 / 正式库里挑) 和方向"}});
}

std::string test_msg(bool ask, const std::string &remark) {
  return fill(Msg::Test, {{"tools", tool_names(ask)},
                          {"remark", remark_text(remark)},
                          {"ask", ask ? "ask_human 也要测: 问 1 道题 (例: 先测哪类工具), 研究员答完再接着测" : "本会话没有 ask_human, 不测它"}});
}

std::string res_msg(const Act &a, int step, bool test, const std::string &left) {
  return fill(Msg::Result, {{"result", res_text(a, step)}, {"next", next_step(a, test, left)}});
}

std::string retry_msg(const std::string &err, int step) { return fill(Msg::Retry, {{"step", step_tag(step)}, {"errors", "- " + base::str::join(base::str::lines(err), "\n- ")}}); }

std::string memo_text(const std::string &memo) {
  return "\n# 研究员插话\n\n" + memo + "\n\n这是研究员在会话中途给的意见: 与上文的做法冲突处以它为准, 调用协议照旧.\n";
}

std::string text_of(const Step &sp) { return sp.memo.empty() ? sp.user : sp.user + memo_text(sp.memo); }

llm::Turns turns_of(Steps ss, bool last_only) {
  assert(!ss.empty());
  const size_t fold = fold_of(ss);
  llm::Turns t;
  t.reserve(last_only ? 1 : ss.size() * 2 - 1);
  Rules seen;
  for (size_t i = 0; i < ss.size(); ++i) {
    const bool compact = i > 0 && i < fold;
    if (last_only && i + 1 < ss.size()) {
      if (!compact)
        squeeze(text_of(ss[i]), static_cast<int>(i), seen);
      continue;
    }
    t.push_back({true, compact ? folded(ss, i) : squeeze(text_of(ss[i]), static_cast<int>(i), seen)});
    if (i + 1 == ss.size())
      break;
    assert(ss[i].span.ended() && (ss[i].act || !ss[i].error.empty()) && "此前各步都收成了回复");
    t.push_back({false, ss[i].reply.text.empty() ? std::string("(空回复)") : ss[i].reply.text});
  }
  return t;
}

} // namespace agent::app
