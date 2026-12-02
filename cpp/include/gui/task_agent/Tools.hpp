#pragma once

// =============================================================================
// Tools — agent 的工具真相表: 系统提示的 "工具" 节 / 回复解析 / 参数校验 / 模式表 / 界面都从同一组表出
// =============================================================================
//   回复 = 一个调用 {"tool": 名, "args": {...}}; 系统执行后, 下一条消息交回它的结果
//   四张表 (唯一顺序 = 枚举值):
//     层 Tier      研究 / 辅助 / 流程
//     类别 Cat     观察 / 调参 (研究) · 个例 / 查阅 / 沟通 (辅助) · 收尾 (流程)
//     工具 Box     对外的一个工具 = 一份说明 tools/<工具>/README.md (运行时现读, {{键}} 占位同提示词) = 输出样例的一个目录;
//                  组工具 (find / doc / note): 回复写 {"tool": 组, "args": {"op": 子操作, ...}}, 解析时展开成调度单元 (id = 组.op);
//                  系统提示只给组的首段与 op 表, 完整说明由 op=help 交回 (README 原文)
//     调度单元 Tool 一行 = 枚举 / id / 中文名 / 形 / 所属工具 / 实现 / 参数表 / 结果类型; 形 Form 是执行的唯一分派轴 (tools/Kit.hpp)
//     模式 Mode    一个工具交回的结果版式 (一行 = 所属工具 / 调哪个调度单元 / id / 中文名 / 种 / 进折叠样例 / 内容 / 必填 / 可选):
//                  种 Normal 正常 / Alt 异常 (没做成 / 无命中 / 无权重) / Fold 折叠 / Help 本组说明;
//                  总表 (tools.md) / 工作台随机输入 / 输出样例同按它
//   校验两层:
//     协议层 (ParseCall): JSON 结构 / 工具名 / 参数类型与范围 → 不合则不执行, 记成一步错, 下一条 = 重交要求
//     数据层 (执行期): 因子 / 特征 / 代码 / 日期 / 研报 id 不成 → 该调用 ok=false, 结果写原因
//   参数表 ArgDef 同时描述外部 agent 接口工具 (open / run, Remote.cpp) 的参数: 校验 ArgsOf 与 inputSchema SchemaOf 同表出
//   这里是协议层 (表 / 参数 / 解析 / 说明), 执行层 (结果 / 产出 / 时间线 / 底座) 在 tools/Kit.hpp
// =============================================================================

#include "gui/task_agent/Enum.hpp"
#include "nlohmann/json.hpp"

#include <cstdint>
#include <initializer_list>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace GUI::Agent {

enum class Form : uint8_t { Sync,
                            Pure,
                            Lab,
                            Human };
struct FormDef {
  const char *cn;
  bool lab; // 交右翼后台
};
inline constexpr FormDef kForms[] = {{"当场", false}, {"后台", true}, {"后台", true}, {"等人", false}};
AGENT_ROWS(Form, kForms, Human);

enum class Tier : uint8_t { Study,
                            Aid,
                            Flow };
struct TierDef {
  const char *cn;
};
inline constexpr TierDef kTiers[] = {{"研究"}, {"辅助"}, {"流程"}};
AGENT_ROWS(Tier, kTiers, Flow);

enum class Cat : uint8_t { Look,
                           Tune,
                           Case,
                           Lookup,
                           Talk,
                           Close };
struct CatDef {
  const char *cn;
  Tier tier;
};
inline constexpr CatDef kCats[] = {{"观察", Tier::Study}, {"调参", Tier::Study}, {"个例", Tier::Aid}, {"查阅", Tier::Aid}, {"沟通", Tier::Aid}, {"收尾", Tier::Flow}};
AGENT_ROWS(Cat, kCats, Close);

// 工具: X(枚举, id, 中文名, 类别, 组工具)
#define AGENT_BOXES(X)                              \
  X(View, "view", "看表达式", Look, false)          \
  X(EvalFactor, "eval_factor", "调参", Tune, false) \
  X(ViewStock, "view_stock", "看个股", Case, false) \
  X(ViewBook, "view_book", "看盘口", Case, false)   \
  X(Find, "find", "查系统", Lookup, true)           \
  X(Doc, "doc", "查研报", Lookup, true)             \
  X(Note, "note", "提记录", Talk, true)             \
  X(AskHuman, "ask_human", "问研究员", Talk, false) \
  X(Finish, "finish", "收尾", Close, false)

#define AGENT_BOX_ID(B, id, cn, C, g) B,
enum class Box : uint8_t { AGENT_BOXES(AGENT_BOX_ID) };
#undef AGENT_BOX_ID
struct BoxDef {
  const char *id, *cn;
  Cat cat;
  bool group;
};
#define AGENT_BOX_ROW(B, id, cn, C, g) {id, cn, Cat::C, g},
inline constexpr BoxDef kBoxes[] = {AGENT_BOXES(AGENT_BOX_ROW)};
#undef AGENT_BOX_ROW
AGENT_ROWS(Box, kBoxes, Finish);

// 调度单元: X(枚举, id, 中文名, 形, 所属工具, 实现 (tools/<工具>/*.cpp, 同组可共用一个), 参数表 (Tools.cpp), 结果类型 (tools/<工具>/<工具>.hpp))
//   组工具里: id = 组.op, 枚举 = 组名 + op 大驼峰; 每组末行是 help
// clang-format off
#define AGENT_TOOLS(X)                                                                        \
  X(View,        "view",         "看表达式",   Pure,  View,       View,        kViewArgs,    ViewRes)  \
  X(EvalFactor,  "eval_factor",  "调参",       Lab,   EvalFactor, EvalFactor,  kEvalArgs,    TrialRes) \
  X(ViewStock,   "view_stock",   "看个股",     Pure,  ViewStock,  ViewStock,   kStockArgs,   StockRes) \
  X(ViewBook,    "view_book",    "看盘口",     Pure,  ViewBook,   ViewBook,    kBookArgs,    BookRes)  \
  X(FindLeaves,  "find.leaves",  "特征叶",     Sync,  Find,       FindLeaves,  kLeavesArgs,  Res)      \
  X(FindTried,   "find.tried",   "已试候选",   Sync,  Find,       FindTried,   kListArgs,    Res)      \
  X(FindLibrary, "find.library", "正式库",     Sync,  Find,       FindLibrary, kListArgs,    Res)      \
  X(FindNotes,   "find.notes",   "全局记录",   Sync,  Find,       FindNotes,   kNotesArgs,   Res)      \
  X(FindHelp,    "find.help",    "本组说明",   Sync,  Find,       Help,        kNoArgs,      Res)      \
  X(DocReports,  "doc.reports",  "查研报",     Pure,  Doc,        DocReports,  kDocListArgs, Res)      \
  X(DocFactors,  "doc.factors",  "查研报因子", Pure,  Doc,        DocFactors,  kDocListArgs, Res)      \
  X(DocRead,     "doc.read",     "读研报",     Pure,  Doc,        DocRead,     kReadArgs,    Res)      \
  X(DocHelp,     "doc.help",     "本组说明",   Sync,  Doc,        Help,        kNoArgs,      Res)      \
  X(NoteInsight, "note.insight", "发现",       Sync,  Note,       FileNote,    kInsightArgs, Res)      \
  X(NoteFeature, "note.feature", "特征申请",   Sync,  Note,       FileNote,    kFeatureArgs, Res)      \
  X(NoteIssue,   "note.issue",   "问题",       Sync,  Note,       FileNote,    kIssueArgs,   Res)      \
  X(NoteHelp,    "note.help",    "本组说明",   Sync,  Note,       Help,        kNoArgs,      Res)      \
  X(AskHuman,    "ask_human",    "问研究员",   Human, AskHuman,   AskHuman,    kAskArgs,     AskRes)   \
  X(Finish,      "finish",       "收尾",       Sync,  Finish,     Finish,      kFinishArgs,  Res)
// clang-format on

#define AGENT_TOOL_ID(T, id, cn, F, B, Fn, A, R) T,
enum class Tool : uint8_t { AGENT_TOOLS(AGENT_TOOL_ID) };
#undef AGENT_TOOL_ID

struct ToolMeta {
  const char *id, *cn;
  Form form;
  Box box;
  constexpr bool lab() const { return def(form).lab; }
  constexpr Cat cat() const { return def(box).cat; }
  constexpr Tier tier() const { return def(def(box).cat).tier; }
  constexpr bool grouped() const { return def(box).group; }
  constexpr std::string_view op() const { // 组里的子操作名 (id 去掉 "组."; 不成组 = 空)
    return grouped() ? std::string_view(id).substr(std::string_view(def(box).id).size() + 1) : std::string_view();
  }
};
#define AGENT_TOOL_META(T, id, cn, F, B, Fn, A, R) {id, cn, Form::F, Box::B},
inline constexpr ToolMeta kTools[] = {AGENT_TOOLS(AGENT_TOOL_META)};
#undef AGENT_TOOL_META
AGENT_ROWS(Tool, kTools, Finish);

// 同工具相邻且按工具序; 组工具: id 恰是 组.op, 组末行是 help; 不成组的 id = 工具 id
constexpr bool tools_ok() {
  for (size_t i = 0; i < std::size(kTools); ++i) {
    const ToolMeta &m = kTools[i];
    if (i > 0 && kTools[i - 1].box > m.box)
      return false;
    const std::string_view id = m.id, b = def(m.box).id;
    if (!m.grouped()) {
      if (id != b)
        return false;
      continue;
    }
    if (id.size() <= b.size() + 1 || id.substr(0, b.size()) != b || id[b.size()] != '.')
      return false;
    const bool last = i + 1 == std::size(kTools) || kTools[i + 1].box != m.box;
    if (last != (m.op() == "help"))
      return false;
  }
  return true;
}
static_assert(tools_ok(), "同工具相邻且按工具序; 组工具: id = 组.op, 组末行是 help");

// 模式: X(枚举, 所属工具, 调度单元 (随机输入调哪个), id, 中文名, 种, 进折叠样例, 内容, 必填, 可选)
enum class Kind : uint8_t { Normal,
                            Alt,
                            Fold,
                            Help };
// clang-format off
#define AGENT_MODES(X)                                                                                                                                                                                   \
  X(ViewFeature,   View,       View,        "feature",      "特征",       Normal, true,  "表达式 · 分布 (叶 · 表达式) · 结构 (时间 · 资产 · 记忆 · 相关)", "`exprs`", "`from` `to`")                     \
  X(ViewFactor,    View,       View,        "factor",       "因子",       Normal, true,  "表达式 · 总览 · 分布 (叶 · 表达式) · 收益 · 对照 · 持仓", "`factor`", "`exprs` `from` `to`")                   \
  X(ViewFail,      View,       View,        "fail",         "没做成",     Alt,    true,  "一行原因", "", "")                                                                                             \
  X(ViewFolded,    View,       View,        "folded",       "折叠",       Fold,   false, "各部分关键数各一行", "", "")                                                                                   \
  X(EvalWeights,   EvalFactor, EvalFactor,  "weights",      "有权重",     Normal, true,  "最佳式 · 最佳 vs 平均对照表 · 分年 · 累计分层 / 分年 rIC 柱图", "`name` `name_cn` `expr` `note`", "")          \
  X(EvalNoWeights, EvalFactor, EvalFactor,  "no_weights",   "无权重",     Alt,    true,  "一行原因 + 先看什么", "", "")                                                                                  \
  X(EvalFail,      EvalFactor, EvalFactor,  "fail",         "没做成",     Alt,    true,  "一行原因", "", "")                                                                                             \
  X(EvalFolded,    EvalFactor, EvalFactor,  "folded",       "折叠",       Fold,   false, "结局 + 判优的数", "", "")                                                                                      \
  X(StockDay,      ViewStock,  ViewStock,   "day",          "一天",       Normal, true,  "当日 · 火花线 · 分段 · 逐行", "`code` `date`", "`factor` `exprs` `rows`")                                      \
  X(StockDays,     ViewStock,  ViewStock,   "days",         "多日",       Normal, true,  "火花线 · 逐日", "`code` `from` `to`", "`factor` `exprs`")                                                      \
  X(StockFail,     ViewStock,  ViewStock,   "fail",         "没做成",     Alt,    false, "一行原因", "", "")                                                                                             \
  X(StockFolded,   ViewStock,  ViewStock,   "folded",       "折叠",       Fold,   false, "当日 / 因子各一行", "", "")                                                                                    \
  X(BookContinuous,ViewBook,   ViewBook,    "continuous",   "连续竞价",   Normal, true,  "当日 · 窗口 · 火花线 · 逐时表 · 大单 · 全簿剖面", "`code` `date` `time`", "")                                  \
  X(BookAuction,   ViewBook,   ViewBook,    "auction",      "集合竞价",   Normal, true,  "同上; 逐时表多参考价 / 匹配 / 未匹配", "`code` `date` `time`", "")                                             \
  X(BookFail,      ViewBook,   ViewBook,    "fail",         "没做成",     Alt,    false, "一行原因", "", "")                                                                                             \
  X(BookFolded,    ViewBook,   ViewBook,    "folded",       "折叠",       Fold,   false, "窗口 / 大单各一行", "", "")                                                                                    \
  X(FindLeaves,    Find,       FindLeaves,  "leaves",       "特征叶",     Normal, true,  "叶表: 名 · TS / CS · Cat2 · 落盘值 · 公式 · 说明", "`op`", "`query` `n` `skip`")                               \
  X(FindTried,     Find,       FindTried,   "tried",        "已试候选",   Normal, true,  "候选表: 结局 · 最佳式 · mono · 门槛 · 模板 · 思路", "`op`", "`query` `n` `skip`")                              \
  X(FindLibrary,   Find,       FindLibrary, "library",      "正式库",     Normal, true,  "因子表: 最佳式 · mono · rIC · 净多空 · 模板", "`op`", "`query` `n` `skip`")                                    \
  X(FindNotesList, Find,       FindNotes,   "notes_list",   "记录概览",   Normal, true,  "每类一张表: 编号 · 日期 · 作用域 · 标题 · 附议", "`op`", "`query` `n` `skip`")                                 \
  X(FindNotesFull, Find,       FindNotes,   "notes_full",   "记录全文",   Normal, false, "每条一节: 证据 · 范围 · 用法", "`op` `kind`", "`query` `n` `skip`")                                            \
  X(FindHelp,      Find,       FindHelp,    "help",         "本组说明",   Help,   false, "本组参数与返回", "`op`", "")                                                                                   \
  X(FindNone,      Find,       FindLeaves,  "none",         "无命中",     Alt,    true,  "各词单独命中数", "", "")                                                                                       \
  X(FindFolded,    Find,       FindLeaves,  "folded",       "折叠",       Fold,   false, "调用一行 + 命中数", "", "")                                                                                    \
  X(DocReports,    Doc,        DocReports,  "reports",      "查研报",     Normal, true,  "版图 (阶段 × 流派 · 机构 · 年份 · 价值) · 研报表", "`op`", "`query` `n` `skip`")                               \
  X(DocFactors,    Doc,        DocFactors,  "factors",      "查研报因子", Normal, true,  "版图 (类别 · 流派 · 周期 × 预测期) · 因子表", "`op`", "`query` `n` `skip`")                                    \
  X(DocCard,       Doc,        DocRead,     "read_card",    "标注卡",     Normal, true,  "元信息 · 阶段 · 结论 · 引用 · 因子表", "`op` `id`", "`skip`")                                                  \
  X(DocOutline,    Doc,        DocRead,     "read_outline", "目录",       Normal, false, "每节一行: 标题 · 字数", "`op` `id` `part: \"outline\"`", "")                                                   \
  X(DocText,       Doc,        DocRead,     "read_text",    "原文",       Normal, false, "某节原文 + 接着读", "`op` `id` `part: \"text\"` `sec`", "`skip`")                                              \
  X(DocHelp,       Doc,        DocHelp,     "help",         "本组说明",   Help,   false, "本组参数与返回", "`op`", "")                                                                                   \
  X(DocNone,       Doc,        DocReports,  "none",         "无命中",     Alt,    true,  "各词单独命中数", "", "")                                                                                       \
  X(DocFolded,     Doc,        DocReports,  "folded",       "折叠",       Fold,   false, "调用一行 + 命中数", "", "")                                                                                    \
  X(NoteInsight,   Note,       NoteInsight, "insight",      "发现",       Normal, true,  "记录编号一行", "`op` `title` `evidence` `reach` `use`", "`ref`")                                               \
  X(NoteFeature,   Note,       NoteFeature, "feature",      "特征申请",   Normal, true,  "记录编号一行 (附议)", "`op` `title` `define` `mechanism` `gap`", "`ref`")                                      \
  X(NoteIssue,     Note,       NoteIssue,   "issue",        "问题",       Normal, false, "记录编号一行", "`op` `title` `type` `detail`", "`ref`")                                                        \
  X(NoteHelp,      Note,       NoteHelp,    "help",         "本组说明",   Help,   false, "本组参数与返回", "`op`", "")                                                                                   \
  X(NoteFail,      Note,       NoteFeature, "fail",         "没做成",     Alt,    true,  "一行原因", "", "")                                                                                             \
  X(NoteFolded,    Note,       NoteInsight, "folded",       "折叠",       Fold,   false, "调用一行 + 结果", "", "")                                                                                      \
  X(AskAnswered,   AskHuman,   AskHuman,    "answered",     "已答",       Normal, true,  "每题一节: 选了 · 是否照推荐 · 附言", "`questions` (每题 `prompt` `options`)", "每题 `multiple` `recommended`") \
  X(AskFolded,     AskHuman,   AskHuman,    "folded",       "折叠",       Fold,   false, "原文照留", "", "")                                                                                             \
  X(FinishSubmit,  Finish,     Finish,      "submit",       "入库",       Normal, false, "入库一行, 会话结束", "`name`", "")                                                                             \
  X(FinishMiss,    Finish,     Finish,      "miss",         "未入库",     Normal, false, "未达门槛的数, 会话结束", "`name`", "")                                                                         \
  X(FinishNone,    Finish,     Finish,      "none",         "不提交",     Normal, false, "会话结束", "—", "")                                                                                            \
  X(FinishFail,    Finish,     Finish,      "fail",         "没收尾",     Alt,    false, "一行原因, 会话照常", "", "")
// clang-format on

#define AGENT_MODE_ID(M, B, T, id, cn, K, f, what, req, opt) M,
enum class Mode : uint8_t { AGENT_MODES(AGENT_MODE_ID) };
#undef AGENT_MODE_ID
struct ModeDef {
  const char *id, *cn;
  Box box;
  Tool tool;
  Kind kind;
  bool fold; // 进折叠样例 (输出样例的 folded 文件)
  const char *what, *req, *opt;
};
#define AGENT_MODE_ROW(M, B, T, id, cn, K, f, what, req, opt) {id, cn, Box::B, Tool::T, Kind::K, f, what, req, opt},
inline constexpr ModeDef kModes[] = {AGENT_MODES(AGENT_MODE_ROW)};
#undef AGENT_MODE_ROW
AGENT_ROWS(Mode, kModes, FinishFail);

constexpr bool modes_ok() {
  for (size_t i = 0; i < std::size(kModes); ++i) {
    const ModeDef &m = kModes[i];
    if ((i > 0 && kModes[i - 1].box > m.box) || def(m.tool).box != m.box)
      return false;
  }
  return true;
}
static_assert(modes_ok(), "模式按工具序相邻, 调的调度单元属于该工具");

enum class Arg : uint8_t { Str,
                           Int,
                           Bool,
                           Strs,
                           Obj,
                           Questions };
// 调用一行 (结果标题 / 日志 / 界面) 里一个参数的写法: 全写 / 只写开头 / 不写 (有不写的就在末尾记一个 …)
enum class Show : uint8_t { Full,
                            Head,
                            Hide };
struct EmptyArr {};
struct Unset {};                                                                           // 可不给: 不给即不填 (由收参的一方定)
using ArgVal = std::variant<std::monostate, std::string_view, int, bool, EmptyArr, Unset>; // monostate = 必填
using Choices = std::span<const std::string_view>;

struct ArgDef {
  const char *key, *cn;
  Arg type;
  ArgVal def; // 缺省值; monostate = 必填, Unset = 可不给
  int lo = 0, hi = 0;
  Choices choices; // Str 可选集 (缺省为 "" 时另许空串); 空 = 任意串
  const char *desc = "";
  Show show = Show::Full;
  constexpr bool required() const { return std::holds_alternative<std::monostate>(def); }
  constexpr bool unset() const { return std::holds_alternative<Unset>(def); }
  constexpr bool empty_ok() const {
    const auto *s = std::get_if<std::string_view>(&def);
    return s && s->empty();
  }
};
using ArgDefs = std::span<const ArgDef>;

ArgDefs ArgsOfTool(Tool t);
std::string ToolText(std::string_view s); // 填常量占位 {{键}} (Config kConsts)
std::string ArgText(const ArgDef &a);
nlohmann::ordered_json SeedJson(const ArgDef &a);
// 参数逐项 "中文名: 值" 一行一项 (跳过 skip; 只写文本型)
std::string FieldsText(Tool t, const nlohmann::ordered_json &args, std::initializer_list<std::string_view> skip, std::string_view bullet = "");

// 一个已通过参数表校验的调用 (缺省已补齐, 键按参数表序)
struct Call {
  Tool tool = Tool::View;
  nlohmann::ordered_json args;
  std::string str(const char *k) const;
  int num(const char *k) const;
  std::vector<std::string> strs(const char *k) const;
  std::string text() const;                                                   // 调用一行: id(键=值, …) (缺省值不写; Show 定长参数的写法)
  std::string pairs(std::initializer_list<std::string_view> skip = {}) const; // 不带 id 与括号的 "键=值, …" (折叠头用)
};

// 一组参数按参数表校验并补缺省 (owner = 报错里参数表的属主, path = 参数的前缀; 键按参数表序); 不合的各条进 errs
bool ArgsOf(ArgDefs spec, std::string_view owner, const nlohmann::ordered_json &args, const std::string &path, nlohmann::ordered_json &out, std::vector<std::string> &errs);
bool CallOf(Tool t, const nlohmann::ordered_json &args, const std::string &path, Call &out, std::vector<std::string> &errs);
nlohmann::ordered_json SchemaOf(ArgDefs spec); // 参数表的 JSON Schema (外部 agent 接口的 inputSchema)

// 大脑的一条回复 → 一个调用 (协议层): 解析 (不合 = error 一行一处); 组工具 {"tool": 组, "args": {"op": …}} 在这里展开成调度单元
struct CallCheck {
  Call call;
  std::string error;
  bool ok() const { return error.empty(); }
};
CallCheck ParseCall(std::string_view reply, bool ask);
std::string ToolNames(bool ask); // 对外的工具名: 不成组的各自一个, 成组的写 "组 (op|op|…)"

// ---- 说明 (tools/<工具>/README.md, 运行时现读) ----
std::string BoxDocPath(Box b);                  // 相对 cpp/include/gui/task_agent/ 的路径
std::string BoxDoc(Box b);                      // 说明原文, 占位已填 (= 组工具 op=help 交回的)
std::string ToolsTable(bool ask, bool aligned); // 工具总表 (一模式一行): aligned = 按显示宽对齐 (输出样例 tools.md), 否则紧凑 (系统提示)
std::string ToolsDoc(bool ask);                 // 系统提示的工具节: 总表 + 不成组的说明全文 + 组工具的首段与 op 表
std::string CatLabel(Cat c);                    // "层: 类别" (如 "研究: 观察")

// ---- ask_human: 问题与答复 ----
struct Question {
  std::string prompt;
  std::vector<std::string> options;
  std::vector<bool> recommended;
  bool multiple = false;
};
using Questions = std::vector<Question>;

struct Pick {
  std::vector<bool> on;
  bool other = false;
  std::string text;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Pick, on, other, text)
struct Asked {
  Questions qs;
  std::vector<Pick> picks;
  std::string note;
  Asked() = default;
  explicit Asked(Questions q);
};
Questions QuestionsOf(const Call &c);
std::string Picked(const Question &q, const std::vector<bool> &mask);
std::string Answered(const Question &q, const Pick &p);

} // namespace GUI::Agent
