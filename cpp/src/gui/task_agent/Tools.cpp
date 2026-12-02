// Tools — 见头文件
#include "gui/task_agent/Tools.hpp"
#include "gui/task_agent/Config.hpp"
#include "gui/task_agent/Prompt.hpp"
#include "gui/task_agent/Text.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <iterator>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace GUI::Agent {

namespace {

using json = nlohmann::ordered_json;
using sv = std::string_view;

constexpr size_t kHeadChars = 26; // Show::Head 的参数在调用一行里写几字
constexpr size_t kAskChars = 24;  // ask_human 调用一行里首题写几字

constexpr const char *kFactorDesc = "候选英文名 (取最佳权重, 含方向) / 根式 / 裸子式 (没套归一根的自动套 CsRank); 空 = 特征模式";
constexpr const char *kExprsDesc = "叶 / 子式 (参数写死数字); 特征模式 = 要看的表达式, 因子模式 = 拿来对照的表达式";
constexpr const char *kFromDesc = "只看此日 (YYYY-MM-DD) 及之后; 空 = 评估期首日";
constexpr const char *kToDesc = "只看此日及之前; 空 = 评估期末日";
constexpr const char *kQueryDesc = "关键词, 空格隔开的几个须同时出现 (英文不分大小写), 都含的没有则放宽为含任一词; 空 = 不限";
constexpr const char *kSkipDesc = "跳过排在前面的几个 (接着看上次没列到的; 没列完时结果末尾会给)";
constexpr const char *kRefDesc = "同类已有一条的编号 (find.notes 里的): 附议或补充它; 空 = 新提";

constexpr sv kReadParts[] = {"card", "outline", "text"};
// find.notes 的 kind = note 组除 help 外的 op (记录的类 id 与之一一对应, 见 Notes.hpp)
constexpr bool note_op(const ToolMeta &m) { return m.box == Box::Note && m.op() != "help"; }
constexpr auto kNoteKindChoices = [] {
  std::array<sv, static_cast<size_t>(std::ranges::count_if(kTools, note_op))> a{};
  size_t n = 0;
  for (const ToolMeta &m : kTools)
    if (note_op(m))
      a[n++] = m.op();
  return a;
}();
constexpr sv kIssueTypes[] = {"bug", "idea"};

constexpr ArgDef kViewArgs[] = {{"factor", "因子", Arg::Str, sv{""}, 0, 0, {}, kFactorDesc},
                                {"exprs", "表达式", Arg::Strs, EmptyArr{}, 0, 4, {}, kExprsDesc},
                                {"from", "起日", Arg::Str, sv{""}, 0, 0, {}, kFromDesc},
                                {"to", "止日", Arg::Str, sv{""}, 0, 0, {}, kToDesc}};
constexpr ArgDef kEvalArgs[] = {{"name", "英文名", Arg::Str, {}, 0, 0, {}, "英文名: 仅 [A-Za-z0-9_], ≤ 64, 作文件名, 不能与已有的重复"},
                                {"name_cn", "中文名", Arg::Str, {}, 0, 0, {}, "中文名: 1..10 字, 每字为汉字或 ASCII 字母数字 / #"},
                                {"expr", "模板", Arg::Str, {}, 0, 0, {}, "模板 (待搜参数写裸键 d / k / k2 / w)"},
                                {"note", "思路", Arg::Str, {}, 0, 0, {}, "思路: 检验什么机制或相对基准改了哪一处", Show::Head}};
constexpr ArgDef kStockArgs[] = {{"code", "代码", Arg::Str, {}, 0, 0, {}, "6 位代码或 代码.交易所 (如 000001 / 000001.SZ)"},
                                 {"date", "日期", Arg::Str, sv{""}, 0, 0, {}, "一天: 交易日 YYYY-MM-DD; 空 = 多日"},
                                 {"from", "起日", Arg::Str, sv{""}, 0, 0, {}, "多日的首日; 空 = 末日往前共 20 个交易日"},
                                 {"to", "止日", Arg::Str, sv{""}, 0, 0, {}, "多日的末日; 空 = 评估期末日"},
                                 {"factor", "因子", Arg::Str, sv{""}, 0, 0, {}, "叠加的因子, 写法同 view 的 factor"},
                                 {"exprs", "表达式", Arg::Strs, EmptyArr{}, 0, 4, {}, "叠加的表达式, 写法同 view 的 exprs"},
                                 {"rows", "逐行时段", Arg::Str, sv{""}, 0, 0, {}, "一天时可选: 逐行细看的时段 HH:MM-HH:MM (按行末时刻, 含两端, 至多 {{stock_rows}} 行)"}};
constexpr ArgDef kBookArgs[] = {{"code", "代码", Arg::Str, {}, 0, 0, {}, "6 位代码或 代码.交易所"},
                                {"date", "日期", Arg::Str, {}, 0, 0, {}, "交易日 YYYY-MM-DD (有逐笔数据的日子, 不限评估期)"},
                                {"time", "窗口", Arg::Str, {}, 0, 0, {}, "重放窗口 HH:MM-HH:MM (左闭右开), 在 09:15–11:30 / 13:00–15:00 内, 至多 {{book_mins}} 分钟交易时间"}};
constexpr ArgDef kLeavesArgs[] = {{"query", "关键词", Arg::Str, sv{""}, 0, 0, {}, "关键词, 查叶名 / 中文名 / 公式 / 说明; 空格隔开的几个须同时出现, 都含的没有则放宽为含任一词"},
                                  {"n", "组数", Arg::Int, int{20}, 1, 60, {}, "列几组 (同组 = 只差计量 / 侧 / 阈值的叶)"},
                                  {"skip", "跳过", Arg::Int, int{0}, 0, 9999, {}, kSkipDesc}};
constexpr ArgDef kListArgs[] = {{"query", "关键词", Arg::Str, sv{""}, 0, 0, {}, kQueryDesc},
                                {"n", "个数", Arg::Int, int{20}, 1, kListTop, {}, "列几个"},
                                {"skip", "跳过", Arg::Int, int{0}, 0, 9999, {}, kSkipDesc}};
constexpr ArgDef kNotesArgs[] = {{"kind", "类", Arg::Str, sv{""}, 0, 0, kNoteKindChoices, "哪类 (同 note 的 op); 空 = 各类一张概览表"},
                                 {"query", "关键词", Arg::Str, sv{""}, 0, 0, {}, "关键词, 查标题与正文; 空格隔开的几个须同时出现; 空 = 不限"},
                                 {"n", "条数", Arg::Int, int{3}, 1, kNotesTop, {}, "每类列几条 (新到旧)"},
                                 {"skip", "跳过", Arg::Int, int{0}, 0, 9999, {}, "每类跳过最新的几条"}};
constexpr ArgDef kDocListArgs[] = {{"query", "关键词", Arg::Str, sv{""}, 0, 0, {}, kQueryDesc},
                                   {"n", "个数", Arg::Int, int{10}, 1, 40, {}, "列几个"},
                                   {"skip", "跳过", Arg::Int, int{0}, 0, 9999, {}, kSkipDesc}};
constexpr ArgDef kReadArgs[] = {{"id", "研报", Arg::Str, {}, 0, 0, {}, "研报 id (检索结果里反引号中的那串; 能唯一对上的一段也行)"},
                                {"part", "部分", Arg::Str, sv{"card"}, 0, 0, kReadParts, "读哪部分: card 标注卡 / outline 目录 / text 原文"},
                                {"sec", "节", Arg::Int, int{0}, 0, 999, {}, "text: 读第几节 (outline 的节号)"},
                                {"skip", "跳过", Arg::Int, int{0}, 0, 1000000, {}, "跳过已读过的: card 跳过前几个因子, text 跳过该节开头多少字"}};
constexpr ArgDef kInsightArgs[] = {{"title", "标题", Arg::Str, {}, 0, 0, {}, "一句话结论 (被证实或被证伪的都算)"},
                                   {"evidence", "证据", Arg::Str, {}, 0, 0, {}, "哪个调用看到了哪些数; 有对照的写对照", Show::Hide},
                                   {"reach", "适用范围", Arg::Str, {}, 0, 0, {}, "在什么条件下成立, 哪里没验证过", Show::Hide},
                                   {"use", "怎么用", Arg::Str, {}, 0, 0, {}, "对挖因子意味着什么: 该做什么、别做什么", Show::Hide},
                                   {"ref", "附议", Arg::Str, sv{""}, 0, 0, {}, kRefDesc}};
constexpr ArgDef kFeatureArgs[] = {{"title", "标题", Arg::Str, {}, 0, 0, {}, "一句话: 要的是什么量"},
                                   {"define", "定义", Arg::Str, {}, 0, 0, {}, "怎么算: 原料、口径、窗口与归一、可见时点", Show::Hide},
                                   {"mechanism", "机制", Arg::Str, {}, 0, 0, {}, "它刻画的是什么, 为什么可能预示收益", Show::Hide},
                                   {"gap", "缺口", Arg::Str, {}, 0, 0, {}, "现有的叶为什么不够", Show::Hide},
                                   {"ref", "附议", Arg::Str, sv{""}, 0, 0, {}, kRefDesc}};
constexpr ArgDef kIssueArgs[] = {{"title", "标题", Arg::Str, {}, 0, 0, {}, "一句话"},
                                 {"type", "类型", Arg::Str, {}, 0, 0, kIssueTypes, "bug 结果不对 / idea 规则或工具可以更好"},
                                 {"detail", "详情", Arg::Str, {}, 0, 0, {}, "bug: 工具 + 参数 + 看到了什么 + 预期是什么; idea: 现在怎样、改成怎样、为什么", Show::Hide},
                                 {"ref", "附议", Arg::Str, sv{""}, 0, 0, {}, kRefDesc}};
constexpr ArgDef kAskArgs[] = {{"questions", "问题", Arg::Questions, {}, 1, 8, {}, "问题数组, 每题 {\"prompt\": 题干, \"options\": [2..5 个字符串], \"multiple\": 可多选 (缺省 false), \"recommended\": [推荐的选项下标]}"}};
constexpr ArgDef kFinishArgs[] = {{"name", "英文名", Arg::Str, sv{""}, 0, 0, {}, "提交入库的候选英文名 (本作用域历次会话的都可以); 空 = 不提交只结束"}};

constexpr ArgDefs kArgs[] = {kViewArgs, kEvalArgs, kStockArgs, kBookArgs, kLeavesArgs, kListArgs, kListArgs, kNotesArgs, {}, kDocListArgs, kDocListArgs, kReadArgs, {}, kInsightArgs, kFeatureArgs, kIssueArgs, {}, kAskArgs, kFinishArgs};
static_assert(std::size(kArgs) == kNum<Tool>);

bool object_of(std::string_view text, json &j, std::string &error) {
  const size_t a = text.find('{'), b = text.rfind('}');
  if (a == std::string_view::npos || b == std::string_view::npos || b < a) {
    error = "回复里没有 JSON 对象";
    return false;
  }
  j = json::parse(text.substr(a, b - a + 1), nullptr, false);
  if (j.is_discarded() || !j.is_object()) {
    error = "回复不是合法的 JSON 对象";
    return false;
  }
  return true;
}

std::string at(const std::string &k, size_t i) { return k + "[" + std::to_string(i) + "]"; }

bool questions_of(const json &v, const std::string &path, Questions &out, std::string &error) {
  out.clear();
  for (size_t i = 0; i < v.size(); ++i) {
    const std::string p = at(path, i);
    const json &q = v[i];
    if (!q.is_object()) {
      error = p + " 须是 JSON 对象";
      return false;
    }
    Question x;
    if (!q.contains("prompt") || !q["prompt"].is_string() || q["prompt"].get_ref<const std::string &>().empty()) {
      error = p + ".prompt 须是非空字符串";
      return false;
    }
    x.prompt = q["prompt"].get<std::string>();
    if (!q.contains("options") || !q["options"].is_array() || q["options"].size() < 2 || q["options"].size() > 5 ||
        !std::all_of(q["options"].begin(), q["options"].end(), [](const json &o) { return o.is_string() && !o.get_ref<const std::string &>().empty(); })) {
      error = p + ".options 须是 2..5 个非空字符串的数组 (每项一句话写完这个决定, 不是对象)";
      return false;
    }
    for (const json &o : q["options"])
      x.options.push_back(o.get<std::string>());
    if (q.contains("multiple")) {
      if (!q["multiple"].is_boolean()) {
        error = p + ".multiple 须是布尔";
        return false;
      }
      x.multiple = q["multiple"].get<bool>();
    }
    x.recommended.assign(x.options.size(), false);
    bool ok = q.contains("recommended") && q["recommended"].is_array();
    if (ok) {
      const json &r = q["recommended"];
      ok = x.multiple ? !r.empty() : r.size() == 1;
      for (const json &k : r) {
        ok = ok && k.is_number_integer() && k.get<int64_t>() >= 0 && k.get<int64_t>() < static_cast<int64_t>(x.options.size()) &&
             !x.recommended[k.get<size_t>()];
        if (ok)
          x.recommended[k.get<size_t>()] = true;
      }
    }
    if (!ok) {
      error = p + ".recommended 须是选项下标数组 (从 0 起, 不重复; 单选恰 1 个, 多选至少 1 个)";
      return false;
    }
    out.push_back(std::move(x));
  }
  return true;
}

bool check(const ArgDef &a, const json &v, const std::string &path, std::string &error) {
  const auto fail = [&](std::string why) {
    error = path + " " + std::move(why);
    return false;
  };
  switch (a.type) {
  case Arg::Str: {
    if (!v.is_string())
      return fail("须是字符串");
    const std::string &s = v.get_ref<const std::string &>();
    if (s.empty() && a.empty_ok())
      return true;
    if (!a.choices.empty()) {
      if (!std::ranges::contains(a.choices, sv(s)))
        return fail("须是 " + text::join(a.choices, "|") + " 之一");
    } else if (s.empty()) {
      return fail("不能为空");
    }
    return true;
  }
  case Arg::Int:
    if (!v.is_number_integer() || v.get<int64_t>() < a.lo || v.get<int64_t>() > a.hi)
      return fail("须是 " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 的整数");
    return true;
  case Arg::Bool:
    return v.is_boolean() || fail("须是布尔");
  case Arg::Obj:
    return v.is_object() || fail("须是 JSON 对象");
  case Arg::Strs:
    if (!v.is_array() || v.size() < static_cast<size_t>(a.lo) || v.size() > static_cast<size_t>(a.hi))
      return fail("须是 " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 个字符串的数组");
    for (const json &x : v)
      if (!x.is_string() || x.get_ref<const std::string &>().empty())
        return fail("的每项须是非空字符串");
    return true;
  case Arg::Questions: {
    if (!v.is_array() || v.size() < static_cast<size_t>(a.lo) || v.size() > static_cast<size_t>(a.hi))
      return fail("须是 " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 个问题的数组");
    Questions qs;
    return questions_of(v, path, qs, error);
  }
  }
  return true;
}

std::string arg_type(const ArgDef &a) {
  switch (a.type) {
  case Arg::Str:
    return !a.choices.empty() ? "取 " + text::join(a.choices, "|") : "字符串";
  case Arg::Int:
    return "整数 " + std::to_string(a.lo) + ".." + std::to_string(a.hi);
  case Arg::Bool:
    return "布尔";
  case Arg::Strs:
    return "字符串数组, " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 个";
  case Arg::Obj:
    return "JSON 对象";
  case Arg::Questions:
    return "数组, " + std::to_string(a.lo) + ".." + std::to_string(a.hi) + " 题";
  }
  assert(false && "未知参数类型");
  return {};
}

json default_json(const ArgDef &a) {
  assert(!a.required() && !a.unset());
  if (const auto *s = std::get_if<sv>(&a.def))
    return json(*s);
  if (const auto *n = std::get_if<int>(&a.def))
    return json(*n);
  if (const auto *b = std::get_if<bool>(&a.def))
    return json(*b);
  return json::array();
}

bool is_default(const ArgDef &a, const json &v) {
  if (a.required() || a.unset())
    return false;
  return v == default_json(a);
}

// 一个参数值在调用一行里的写法
std::string value_text(const ArgDef &a, const json &v) {
  if (v.is_string())
    return a.show == Show::Head ? text::head(text::flat(v.get<std::string>()), kHeadChars) : text::flat(v.get<std::string>());
  if (v.is_array() && a.type == Arg::Strs) {
    std::string s;
    for (size_t i = 0; i < v.size(); ++i)
      s += (i ? ", " : "") + v[i].get<std::string>();
    return "[" + s + "]";
  }
  return v.dump();
}

// 组工具名 → 它的工具 (不是组名 = 空)
std::optional<Box> group_named(std::string_view name) {
  for (const Box b : kVals<Box>)
    if (def(b).group && name == def(b).id)
      return b;
  return std::nullopt;
}

// 一组的子操作名 "leaves|tried|…"
std::string ops_of(Box b) {
  std::string s;
  for (const Tool t : kVals<Tool>)
    if (def(t).box == b)
      s += (s.empty() ? "" : "|") + std::string(def(t).op());
  return s;
}

bool shown(Box b, bool ask) { return b != Box::AskHuman || ask; }

// 说明原文的各级标题降一级 (系统提示里挂在 "# 工具" 下)
std::string demoted(const std::string &s) {
  std::string o;
  bool fence = false;
  for (size_t i = 0; i <= s.size();) {
    const size_t e = std::min(s.find('\n', i), s.size());
    const std::string_view line = std::string_view(s).substr(i, e - i);
    if (line.starts_with("```"))
      fence = !fence;
    o += (!fence && line.starts_with("#") ? "#" : "") + std::string(line) + (e < s.size() ? "\n" : "");
    i = e + 1;
  }
  return o;
}

// 组工具的说明首部: 到 "版式" 段或首个二级标题为止 (首段 + op 表)
std::string head_part(const std::string &s) {
  size_t cut = s.size();
  for (const sv mark : {sv("\n版式"), sv("\n## ")})
    cut = std::min(cut, s.find(mark));
  std::string o = s.substr(0, cut);
  while (o.ends_with('\n'))
    o.pop_back();
  return o + "\n";
}

} // namespace

ArgDefs ArgsOfTool(Tool t) { return kArgs[static_cast<size_t>(t)]; }

const ArgDef &ArgOf(Tool t, std::string_view key) {
  const ArgDefs as = ArgsOfTool(t);
  const auto a = std::ranges::find_if(as, [&](const ArgDef &x) { return key == x.key; });
  assert(a != as.end() && "参数表里须有这个参数");
  return *a;
}

std::string ToolText(std::string_view s) {
  return text::fill(s, [](std::string_view key) {
    const ConstDef *c = const_of(key);
    assert(c && "工具说明的占位须是常量 (Config kConsts)");
    return c->str();
  });
}

std::string ArgText(const ArgDef &a) {
  return "`" + std::string(a.key) + "` (" + arg_type(a) + (a.required() ? std::string(", 必填") : a.unset() ? std::string(", 可不给")
                                                                                                            : ", 缺省 " + default_json(a).dump()) +
         "): " + ToolText(a.desc);
}

json SeedJson(const ArgDef &a) {
  if (!a.required() && !a.unset())
    return default_json(a);
  switch (a.type) {
  case Arg::Str:
    return json(a.choices.empty() ? sv{} : a.choices.front());
  case Arg::Int:
    return json(a.lo);
  case Arg::Bool:
    return json(false);
  case Arg::Obj:
    return json::object();
  case Arg::Strs:
  case Arg::Questions:
    break;
  }
  return json::array();
}

std::string FieldsText(Tool t, const json &args, std::initializer_list<std::string_view> skip, std::string_view bullet) {
  std::string s;
  for (const ArgDef &a : ArgsOfTool(t)) {
    if (!args.contains(a.key) || std::ranges::contains(skip, sv(a.key)))
      continue;
    if (const json &v = args.at(a.key); v.is_string() && !v.get_ref<const std::string &>().empty())
      s += std::string(bullet) + a.cn + ": " + v.get<std::string>() + "\n";
  }
  return s;
}

std::string Call::str(const char *k) const { return args.at(k).get<std::string>(); }
int Call::num(const char *k) const { return args.at(k).get<int>(); }
std::vector<std::string> Call::strs(const char *k) const { return args.at(k).get<std::vector<std::string>>(); }

std::string Call::pairs(std::initializer_list<std::string_view> skip) const {
  std::string s;
  bool hid = false;
  for (const ArgDef &a : ArgsOfTool(tool)) {
    if (!args.contains(a.key) || std::ranges::contains(skip, sv(a.key)))
      continue;
    const json &v = args.at(a.key);
    if (a.type == Arg::Questions) {
      s += (s.empty() ? "" : ", ") + std::to_string(v.size()) + " 个问题 · " + text::head(v[0].at("prompt").get<std::string>(), kAskChars);
      continue;
    }
    if (is_default(a, v))
      continue;
    if (a.show == Show::Hide) {
      hid = true;
      continue;
    }
    s += (s.empty() ? "" : ", ") + std::string(a.key) + "=" + value_text(a, v);
  }
  return hid ? s + (s.empty() ? "…" : ", …") : s;
}

std::string Call::text() const { return std::string(def(tool).id) + "(" + pairs() + ")"; }

bool ArgsOf(ArgDefs spec, std::string_view owner, const json &args, const std::string &path, json &out, std::vector<std::string> &errs) {
  const size_t n0 = errs.size();
  for (const auto &[k, v] : args.items())
    if (std::none_of(spec.begin(), spec.end(), [&](const ArgDef &a) { return k == a.key; }))
      errs.push_back(path + "." + k + ": " + std::string(owner) + " 没有这个参数 (它的参数: " + (spec.empty() ? "无" : text::join(spec, " / ", &ArgDef::key)) + ")");
  out = json::object();
  for (const ArgDef &a : spec) {
    const std::string ap = path + "." + a.key;
    if (!args.contains(a.key)) {
      if (a.required())
        errs.push_back("缺参数 " + ap);
      else if (!a.unset())
        out[a.key] = default_json(a);
    } else if (std::string why; !check(a, args[a.key], ap, why)) {
      errs.push_back(std::move(why));
    } else {
      out[a.key] = args[a.key];
    }
  }
  return errs.size() == n0;
}

bool CallOf(Tool t, const json &args, const std::string &path, Call &out, std::vector<std::string> &errs) {
  out.tool = t;
  return ArgsOf(ArgsOfTool(t), def(t).id, args, path, out.args, errs);
}

json SchemaOf(ArgDefs spec) {
  json props = json::object(), req = json::array();
  for (const ArgDef &a : spec) {
    json p = {{"description", ToolText(a.desc)}};
    switch (a.type) {
    case Arg::Str:
      p["type"] = "string";
      if (!a.choices.empty()) {
        json e = a.empty_ok() ? json::array({""}) : json::array();
        for (const sv c : a.choices)
          e.push_back(c);
        p["enum"] = std::move(e);
      }
      break;
    case Arg::Int:
      p["type"] = "integer", p["minimum"] = a.lo, p["maximum"] = a.hi;
      break;
    case Arg::Bool:
      p["type"] = "boolean";
      break;
    case Arg::Strs:
      p["type"] = "array", p["items"] = {{"type", "string"}}, p["minItems"] = a.lo, p["maxItems"] = a.hi;
      break;
    case Arg::Obj:
      p["type"] = "object";
      break;
    case Arg::Questions:
      p["type"] = "array", p["items"] = {{"type", "object"}}, p["minItems"] = a.lo, p["maxItems"] = a.hi;
      break;
    }
    if (a.required())
      req.push_back(a.key);
    else if (!a.unset())
      p["default"] = default_json(a);
    props[a.key] = std::move(p);
  }
  json s = {{"type", "object"}, {"properties", std::move(props)}};
  if (!req.empty())
    s["required"] = std::move(req);
  s["additionalProperties"] = false;
  return s;
}

std::string CatLabel(Cat c) { return std::string(def(def(c).tier).cn) + ": " + def(c).cn; }

CallCheck ParseCall(std::string_view reply, bool ask) {
  CallCheck out;
  json j;
  if (!object_of(reply, j, out.error))
    return out;
  if (!j.contains("tool") || !j["tool"].is_string()) {
    out.error = "须是一个调用 {\"tool\": 工具名, \"args\": {...}}";
    return out;
  }
  const std::string &name = j["tool"].get_ref<const std::string &>();
  json args = j.contains("args") ? j["args"] : json::object();
  if (!args.is_object()) {
    out.error = "args 须是 JSON 对象";
    return out;
  }
  std::optional<Tool> tid;
  if (const std::optional<Box> g = group_named(name)) {
    if (!args.contains("op") || !args["op"].is_string()) {
      out.error = "缺参数 args.op (" + name + " 的子操作: " + ops_of(*g) + ")";
      return out;
    }
    tid = FindId<Tool>(name + "." + args["op"].get<std::string>());
    if (!tid) {
      out.error = "args.op: " + name + " 没有子操作 " + args["op"].get<std::string>() + " (只有 " + ops_of(*g) + ")";
      return out;
    }
    args.erase("op");
  } else {
    tid = FindId<Tool>(name);
    if (!tid || def(*tid).grouped() || (*tid == Tool::AskHuman && !ask)) {
      out.error = "tool: " + (tid && *tid == Tool::AskHuman ? std::string("ask_human 本会话不可用 (研究员没开提问)") : "没有工具 " + name + " (只有 " + ToolNames(ask) + ")");
      return out;
    }
  }
  std::vector<std::string> errs;
  if (!CallOf(*tid, args, "args", out.call, errs))
    out.error = text::join(errs, "\n");
  return out;
}

std::string ToolNames(bool ask) {
  std::string s;
  for (const Box b : kVals<Box>)
    if (shown(b, ask))
      s += (s.empty() ? "" : ", ") + (def(b).group ? std::string(def(b).id) + " (" + ops_of(b) + ")" : std::string(def(b).id));
  return s;
}

std::string BoxDocPath(Box b) { return std::string("tools/") + def(b).id + "/README.md"; }

std::string BoxDoc(Box b) { return ToolText(LoadText(BoxDocPath(b))); }

std::string ToolsTable(bool ask) {
  text::Table t({"层", "类别", "工具", "模式", "异常 / 辅助", "内容", "必填", "可选"});
  std::optional<Tier> tier;
  std::optional<Cat> cat;
  for (const Box b : kVals<Box>) {
    if (!shown(b, ask))
      continue;
    std::vector<Mode> ms;
    for (const Mode m : kVals<Mode>)
      if (def(m).box == b)
        ms.push_back(m);
    for (size_t i = 0; i < ms.size(); ++i) {
      const ModeDef &m = def(ms[i]);
      const Cat c = def(b).cat;
      const Tier r = def(c).tier;
      t.add({tier != r ? def(r).cn : "", cat != c ? def(c).cn : "", i == 0 ? "`" + std::string(def(b).id) + "` " + def(b).cn : "",
             std::string(i + 1 < ms.size() ? "├" : "└") + " `" + m.id + "` " + m.cn, m.kind == Kind::Normal ? "" : "✗", m.what, m.req, m.opt});
      tier = r, cat = c;
    }
  }
  return t.pretty();
}

std::string ToolsDoc(bool ask) {
  std::string s = "## 总览\n\n" + ToolsTable(ask);
  for (const Box b : kVals<Box>) {
    if (!shown(b, ask))
      continue;
    const std::string doc = BoxDoc(b);
    s += "\n" + demoted(def(b).group ? head_part(doc) + "\n完整说明 (各 op 的参数、返回与版式) 用 `{\"tool\": \"" + std::string(def(b).id) +
                                           "\", \"args\": {\"op\": \"help\"}}` 取 (一组取一次即可, 折叠后仍留原文)\n"
                                     : doc);
  }
  return s;
}

Asked::Asked(Questions q) : qs(std::move(q)) {
  for (const Question &x : qs)
    picks.push_back({x.recommended, false, {}});
}

Questions QuestionsOf(const Call &c) {
  assert(c.tool == Tool::AskHuman);
  Questions qs;
  std::string error;
  [[maybe_unused]] const bool ok = questions_of(c.args.at("questions"), "questions", qs, error);
  assert(ok && "解析时已校验");
  return qs;
}

std::string Picked(const Question &q, const std::vector<bool> &mask) {
  assert(mask.size() == q.options.size());
  std::string s;
  for (size_t j = 0; j < q.options.size(); ++j)
    if (mask[j])
      s += (s.empty() ? "" : "; ") + q.options[j];
  return s;
}

std::string Answered(const Question &q, const Pick &p) {
  std::string s = Picked(q, p.on);
  if (p.other && !p.text.empty())
    s += (s.empty() ? "" : "; ") + ("其他: " + p.text);
  return s;
}

} // namespace GUI::Agent
