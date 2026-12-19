#pragma once

// =============================================================================
// Tools — agent 的工具真相表: 系统提示的 "工具" 节 / 回复解析 / 参数校验 / 模式表 / 界面都从同一组表出
// =============================================================================
//   回复 = 一个调用 {"tool": 名, "args": {...}}; 系统执行后, 下一条消息交回它的结果
//   四张表 (唯一顺序 = 枚举值):
//     类别 Cat     观察 / 调参 / 个例 / 查阅 / 沟通 / 收尾; 定后台的口径: 读不读观察口径 scope / 批量或交互计算权 batch
//     工具 Box     对外的一个工具 = 一份说明 tools/<工具>/README.md (运行时现读, {{键}} 占位同提示词; 末尾接参数表成文的 "参数" 节) = 输出样例的一个目录;
//                  组工具 (find / doc / note): 回复写 {"tool": 组, "args": {"op": 子操作, ...}}, 解析时展开成调度单元 (id = 组.op);
//                  系统提示只给组的首段与 op 表, 完整说明由 op=help 交回 (README 原文 + 参数节)
//     调度单元 Tool 一行 = 枚举 / id / 中文名 / 形 / 所属工具 / 实现 / 参数表 / 结果类型; 形 Form 是执行的唯一分派轴 (tools/Rig.hpp)
//     模式 Mode    一个工具交回的结果版式 (一行 = 调哪个调度单元 (所属工具由它定) / id (工具内唯一) / 中文名 / 种 / 结局 / 进折叠样例 / 内容 / 必填 / 可选):
//                  种 Normal 正常 / Alt 异常 (没做成 / 无命中 / 无权重) / Fold 折叠 / Help 本组说明; 结局 = 中文名写进调用标题末尾;
//                  结果落在哪个模式由结果自己给 (Res::mode); 总表 (tools.md) / 工作台随机输入 / 输出样例同按它
//   校验两层:
//     协议层 (parse_call): JSON 结构 / 工具名 / 参数类型与范围 → 不合则不执行, 记成一步错, 下一条 = 重交要求
//     数据层 (执行期): 因子 / 特征 / 代码 / 日期 / 研报 id 不成 → 该调用 ok=false, 结果写原因
//   参数表 ArgDef 同时描述外部 agent 接口工具 (open / run, Remote.cpp) 的参数: 校验 args_of 与 inputSchema schema_of 同表出
//   这里是协议层 (表 / 参数 / 解析 / 说明), 执行层 (结果 / 产出 / 时间线 / 底座) 在 tools/Rig.hpp
// =============================================================================

#include "agent/app/Enum.hpp"
#include "nlohmann/json.hpp"

#include <cassert>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace agent::app {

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

enum class Cat : uint8_t { Look,
                           Tune,
                           Case,
                           Lookup,
                           Talk,
                           Close };
struct CatDef {
  const char *cn;
  const char *layer; // 所在层: 研究 (挖因子本身) / 辅助 (看个例 / 查 / 沟通) / 流程 (收尾)
  bool scope;        // 读本作用域的观察口径 (后台带 ViewEnv; 评估期未就绪不能跑)
  bool batch;        // 后台占批量计算权 (回测); 否则交互
};
inline constexpr CatDef kCats[] = {{"观察", "研究", true, false}, {"调参", "研究", true, true}, {"个例", "辅助", true, false}, {"查阅", "辅助", false, false}, {"沟通", "辅助", false, false}, {"收尾", "流程", false, false}};
AGENT_ROWS(Cat, kCats, Close);

// 工具: X(枚举, id, 中文名, 类别); 成不成组由它的调度单元的 id 定 (grouped)
#define AGENT_BOXES(X)                       \
  X(View, "view", "看表达式", Look)          \
  X(EvalFactor, "eval_factor", "调参", Tune) \
  X(ViewStock, "view_stock", "看个股", Case) \
  X(ViewBook, "view_book", "看盘口", Case)   \
  X(Find, "find", "查系统", Lookup)          \
  X(Doc, "doc", "查研报", Lookup)            \
  X(Note, "note", "提记录", Talk)            \
  X(AskHuman, "ask_human", "问研究员", Talk) \
  X(Finish, "finish", "收尾", Close)

#define AGENT_BOX_ID(B, id, cn, C) B,
enum class Box : uint8_t { AGENT_BOXES(AGENT_BOX_ID) };
#undef AGENT_BOX_ID
struct BoxDef {
  const char *id, *cn;
  Cat cat;
};
#define AGENT_BOX_ROW(B, id, cn, C) {id, cn, Cat::C},
inline constexpr BoxDef kBoxes[] = {AGENT_BOXES(AGENT_BOX_ROW)};
#undef AGENT_BOX_ROW
AGENT_ROWS(Box, kBoxes, Finish);

// 调度单元: X(枚举, id, 中文名, 形, 所属工具, 实现 (tools/<工具>/*.cpp, 同组可共用一个), 参数表 (Tools.cpp), 结果类型 (tools/<工具>/<工具>.hpp))
//   组工具里: id = 组.op, 枚举 = 组名 + op 大驼峰; 每组末行是 help
// clang-format off
#define AGENT_TOOLS(X)                                                                                      \
  X(View,        "view",         "看表达式",   Pure,  View,       run_view,         kViewArgs,    ViewRes)  \
  X(EvalFactor,  "eval_factor",  "调参",       Lab,   EvalFactor, run_eval_factor,  kEvalArgs,    TrialRes) \
  X(ViewStock,   "view_stock",   "看个股",     Pure,  ViewStock,  run_view_stock,   kStockArgs,   StockRes) \
  X(ViewBook,    "view_book",    "看盘口",     Pure,  ViewBook,   run_view_book,    kBookArgs,    BookRes)  \
  X(FindLeaves,  "find.leaves",  "特征叶",     Sync,  Find,       run_find_leaves,  kLeavesArgs,  Res)      \
  X(FindTried,   "find.tried",   "已试候选",   Sync,  Find,       run_find_tried,   kListArgs,    Res)      \
  X(FindLibrary, "find.library", "正式库",     Sync,  Find,       run_find_library, kListArgs,    Res)      \
  X(FindNotes,   "find.notes",   "全局记录",   Sync,  Find,       run_find_notes,   kNotesArgs,   Res)      \
  X(FindHelp,    "find.help",    "本组说明",   Sync,  Find,       run_help,         kNoArgs,      Res)      \
  X(DocReports,  "doc.reports",  "查研报",     Pure,  Doc,        run_doc_reports,  kDocListArgs, Res)      \
  X(DocFactors,  "doc.factors",  "查研报因子", Pure,  Doc,        run_doc_factors,  kDocListArgs, Res)      \
  X(DocRead,     "doc.read",     "读研报",     Pure,  Doc,        run_doc_read,     kReadArgs,    Res)      \
  X(DocHelp,     "doc.help",     "本组说明",   Sync,  Doc,        run_help,         kNoArgs,      Res)      \
  X(NoteInsight, "note.insight", "发现",       Sync,  Note,       run_note,         kInsightArgs, Res)      \
  X(NoteFeature, "note.feature", "特征申请",   Sync,  Note,       run_note,         kFeatureArgs, Res)      \
  X(NoteIssue,   "note.issue",   "问题",       Sync,  Note,       run_note,         kIssueArgs,   Res)      \
  X(NoteHelp,    "note.help",    "本组说明",   Sync,  Note,       run_help,         kNoArgs,      Res)      \
  X(AskHuman,    "ask_human",    "问研究员",   Human, AskHuman,   run_ask_human,    kAskArgs,     AskRes)   \
  X(Finish,      "finish",       "收尾",       Sync,  Finish,     run_finish,       kFinishArgs,  Res)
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
  constexpr bool scope() const { return def(def(box).cat).scope; }
  constexpr bool batch() const { return def(def(box).cat).batch; }
  constexpr bool grouped() const { return std::string_view(id).find('.') != std::string_view::npos; } // id = 组.op
  constexpr std::string_view op() const {                                                             // 组里的子操作名 (id 去掉 "组."; 不成组 = 空)
    return grouped() ? std::string_view(id).substr(std::string_view(def(box).id).size() + 1) : std::string_view();
  }
};
#define AGENT_TOOL_META(T, id, cn, F, B, Fn, A, R) {id, cn, Form::F, Box::B},
inline constexpr ToolMeta kTools[] = {AGENT_TOOLS(AGENT_TOOL_META)};
#undef AGENT_TOOL_META
AGENT_ROWS(Tool, kTools, Finish);

// 组工具 = 它的调度单元 id 是 组.op 的 (按首个调度单元)
constexpr bool grouped(Box b) {
  for (const ToolMeta &m : kTools)
    if (m.box == b)
      return m.grouped();
  return false;
}

// 同工具相邻且按工具序; 组工具: id 恰是 组.op, 组末行是 help; 不成组的 id = 工具 id
constexpr bool tools_ok() {
  for (size_t i = 0; i < std::size(kTools); ++i) {
    const ToolMeta &m = kTools[i];
    if (i > 0 && kTools[i - 1].box > m.box)
      return false;
    const std::string_view id = m.id, b = def(m.box).id;
    if (m.grouped() != grouped(m.box))
      return false;
    if (!m.grouped()) {
      if (id != b)
        return false;
      continue;
    }
    if (id.size() <= b.size() + 1 || !id.starts_with(b) || id[b.size()] != '.')
      return false;
    const bool last = i + 1 == std::size(kTools) || kTools[i + 1].box != m.box;
    if (last != (m.op() == "help"))
      return false;
  }
  return true;
}
static_assert(tools_ok(), "同工具相邻且按工具序; 组工具: id = 组.op, 组末行是 help");

// 调度单元 t 落在一组 g 里: 它自己 / 它的类 / 全部 (计数与界面的分组同一口径)
struct AnyTool {};
constexpr bool in_group(Tool t, Tool g) { return t == g; }
constexpr bool in_group(Tool t, Cat g) { return def(t).cat() == g; }
constexpr bool in_group(Tool, AnyTool) { return true; }

// 模式: X(枚举, 调度单元 (随机输入调哪个; 所属工具 = 它的), id (工具内唯一), 中文名, 种, 结局 (中文名写进调用标题末尾), 进折叠样例, 内容, 必填, 可选)
//   每个可交 fail 结果的工具有 "fail" 一行 (Fail / 作废的结果不给模式, 收尾时落到它)
enum class Kind : uint8_t { Normal,
                            Alt,
                            Fold,
                            Help };
// clang-format off
#define AGENT_MODES(X)                                                                                                                                                                                          \
  X(ViewFeature,   View,        "feature",      "特征",       Normal, false, true,  "表达式 · 分布 (叶 · 表达式) · 结构 (时间 · 资产 · 记忆 · 相关)", "`exprs`", "`from` `to`")                     \
  X(ViewFactor,    View,        "factor",       "因子",       Normal, false, true,  "表达式 · 总览 · 分布 (叶 · 表达式) · 收益 · 对照 · 持仓", "`factor`", "`exprs` `from` `to`")                   \
  X(ViewFail,      View,        "fail",         "没做成",     Alt,    true,  true,  "一行原因", "", "")                                                                                             \
  X(ViewFolded,    View,        "folded",       "折叠",       Fold,   false, false, "各部分关键数各一行", "", "")                                                                                   \
  X(EvalWeights,   EvalFactor,  "weights",      "有权重",     Normal, true,  true,  "最佳式 · 判优 (最佳 vs 平均) · 累计分层 · 分年 柱图", "`name` `name_cn` `expr` `note`", "")                    \
  X(EvalNoWeights, EvalFactor,  "no_weights",   "无权重",     Alt,    true,  true,  "一行原因 + 先看什么", "", "")                                                                                  \
  X(EvalFail,      EvalFactor,  "fail",         "没做成",     Alt,    true,  true,  "一行原因", "", "")                                                                                             \
  X(EvalFolded,    EvalFactor,  "folded",       "折叠",       Fold,   false, false, "结局 + 判优的数", "", "")                                                                                      \
  X(StockDay,      ViewStock,   "day",          "一天",       Normal, false, true,  "当日 · 火花线 · 分段 · 逐行", "`code` `date`", "`factor` `exprs` `rows`")                                      \
  X(StockDays,     ViewStock,   "days",         "多日",       Normal, false, true,  "火花线 · 逐日", "`code` `from` `to`", "`factor` `exprs`")                                                      \
  X(StockFail,     ViewStock,   "fail",         "没做成",     Alt,    true,  false, "一行原因", "", "")                                                                                             \
  X(StockFolded,   ViewStock,   "folded",       "折叠",       Fold,   false, false, "当日 / 因子各一行", "", "")                                                                                    \
  X(BookContinuous,ViewBook,    "continuous",   "连续竞价",   Normal, false, true,  "当日 · 窗口 · 火花线 · 逐时表 · 大单 · 全簿剖面", "`code` `date` `time`", "")                                  \
  X(BookAuction,   ViewBook,    "auction",      "集合竞价",   Normal, false, true,  "同上; 逐时表多参考价 / 匹配 / 未匹配", "`code` `date` `time`", "")                                             \
  X(BookFail,      ViewBook,    "fail",         "没做成",     Alt,    true,  false, "一行原因", "", "")                                                                                             \
  X(BookFolded,    ViewBook,    "folded",       "折叠",       Fold,   false, false, "窗口 / 大单各一行", "", "")                                                                                    \
  X(FindLeaves,    FindLeaves,  "leaves",       "特征叶",     Normal, false, true,  "叶表: 名 · TS / CS · Cat2 · 落盘值 · 公式 · 说明", "`op`", "`query` `n` `skip`")                               \
  X(FindTried,     FindTried,   "tried",        "已试候选",   Normal, false, true,  "候选表: 结局 · 最佳式 · mono · 年换手 · 门槛 · 入库 · 模板 · 思路", "`op`", "`query` `n` `skip`")                       \
  X(FindLibrary,   FindLibrary, "library",      "正式库",     Normal, false, true,  "因子表: 最佳式 · mono · rIC · 净多空 · 模板", "`op`", "`query` `n` `skip`")                                    \
  X(FindNotesList, FindNotes,   "notes_list",   "记录概览",   Normal, false, true,  "每类一张表: 编号 · 日期 · 作用域 · 标题 · 附议", "`op`", "`query` `n` `skip`")                                 \
  X(FindNotesFull, FindNotes,   "notes_full",   "记录全文",   Normal, false, false, "每条一节: 证据 · 范围 · 用法", "`op` `kind`", "`query` `n` `skip`")                                            \
  X(FindHelp,      FindHelp,    "help",         "本组说明",   Help,   false, false, "本组参数与返回", "`op`", "")                                                                                   \
  X(FindNone,      FindLeaves,  "none",         "无命中",     Alt,    true,  true,  "各词单独命中数", "", "")                                                                                       \
  X(FindFolded,    FindLeaves,  "folded",       "折叠",       Fold,   false, false, "调用一行 + 命中数", "", "")                                                                                    \
  X(DocReports,    DocReports,  "reports",      "查研报",     Normal, false, true,  "版图 (阶段 × 流派 · 机构 · 年份 · 价值) · 研报表", "`op`", "`query` `n` `skip`")                               \
  X(DocFactors,    DocFactors,  "factors",      "查研报因子", Normal, false, true,  "版图 (类别 · 流派 · 周期 × 预测期) · 因子表", "`op`", "`query` `n` `skip`")                                    \
  X(DocCard,       DocRead,     "read_card",    "标注卡",     Normal, false, true,  "元信息 · 阶段 · 结论 · 引用 · 因子表", "`op` `id`", "`skip`")                                                  \
  X(DocOutline,    DocRead,     "read_outline", "目录",       Normal, false, false, "每节一行: 标题 · 字数", "`op` `id` `part: \"outline\"`", "")                                                   \
  X(DocText,       DocRead,     "read_text",    "原文",       Normal, false, false, "某节原文 + 接着读", "`op` `id` `part: \"text\"` `sec`", "`skip`")                                              \
  X(DocHelp,       DocHelp,     "help",         "本组说明",   Help,   false, false, "本组参数与返回", "`op`", "")                                                                                   \
  X(DocNone,       DocReports,  "none",         "无命中",     Alt,    true,  true,  "各词单独命中数", "", "")                                                                                       \
  X(DocFail,       DocRead,     "fail",         "没做成",     Alt,    true,  false, "一行原因", "", "")                                                                                             \
  X(DocFolded,     DocReports,  "folded",       "折叠",       Fold,   false, false, "调用一行 + 命中数", "", "")                                                                                    \
  X(NoteInsight,   NoteInsight, "insight",      "发现",       Normal, false, true,  "记录编号一行", "`op` `title` `evidence` `reach` `use`", "`ref`")                                               \
  X(NoteFeature,   NoteFeature, "feature",      "特征申请",   Normal, false, true,  "记录编号一行 (附议)", "`op` `title` `define` `mechanism` `gap`", "`ref`")                                      \
  X(NoteIssue,     NoteIssue,   "issue",        "问题",       Normal, false, false, "记录编号一行", "`op` `title` `type` `detail`", "`ref`")                                                        \
  X(NoteHelp,      NoteHelp,    "help",         "本组说明",   Help,   false, false, "本组参数与返回", "`op`", "")                                                                                   \
  X(NoteFail,      NoteFeature, "fail",         "没做成",     Alt,    true,  true,  "一行原因", "", "")                                                                                             \
  X(NoteFolded,    NoteInsight, "folded",       "折叠",       Fold,   false, false, "调用一行 + 结果", "", "")                                                                                      \
  X(AskAnswered,   AskHuman,    "answered",     "已答",       Normal, false, true,  "每题一节: 选了 · 是否照推荐 · 附言", "`questions` (每题 `prompt` `options`)", "每题 `multiple` `recommended`") \
  X(AskFail,       AskHuman,    "fail",         "没做成",     Alt,    true,  false, "一行原因 (研究员取消了提问)", "", "")                                                                          \
  X(AskFolded,     AskHuman,    "folded",       "折叠",       Fold,   false, false, "原文照留", "", "")                                                                                             \
  X(FinishSubmit,  Finish,      "submit",       "入库",       Normal, true,  false, "入库一行, 会话结束", "`name`", "")                                                                             \
  X(FinishMiss,    Finish,      "miss",         "未入库",     Normal, true,  false, "未达门槛的数, 会话结束", "`name`", "")                                                                         \
  X(FinishNone,    Finish,      "none",         "不提交",     Normal, true,  false, "会话结束", "—", "")                                                                                            \
  X(FinishFail,    Finish,      "fail",         "没收尾",     Alt,    true,  false, "一行原因, 会话照常", "", "")
// clang-format on

#define AGENT_MODE_ID(M, T, id, cn, K, e, f, what, req, opt) M,
enum class Mode : uint8_t { AGENT_MODES(AGENT_MODE_ID) };
#undef AGENT_MODE_ID
struct ModeDef {
  const char *id, *cn;
  Tool tool;
  Kind kind;
  bool end;  // 结局: 中文名写进调用标题末尾
  bool fold; // 进折叠样例 (输出样例的 folded 文件)
  const char *what, *req, *opt;
  constexpr Box box() const { return def(tool).box; }
  constexpr std::string_view tag() const { return end ? cn : ""; } // 调用标题末尾的结局 (空 = 不写)
};
#define AGENT_MODE_ROW(M, T, id, cn, K, e, f, what, req, opt) {id, cn, Tool::T, Kind::K, e, f, what, req, opt},
inline constexpr ModeDef kModes[] = {AGENT_MODES(AGENT_MODE_ROW)};
#undef AGENT_MODE_ROW
AGENT_ROWS(Mode, kModes, FinishFail);

// 工具 b 里 id 的模式 (id 只在工具内唯一; 须有)
constexpr Mode mode_in(Box b, std::string_view id) {
  for (const Mode m : kVals<Mode>)
    if (def(m).box() == b && id == def(m).id)
      return m;
  assert(false && "工具里没有这个模式");
  return Mode::FinishFail;
}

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

ArgDefs args_of_tool(Tool t);
std::string tool_text(std::string_view s); // 填常量占位 {{键}} (Config kConsts)
std::string arg_text(const ArgDef &a);
nlohmann::ordered_json seed_json(const ArgDef &a);

// 一个已通过参数表校验的调用 (缺省已补齐, 键按参数表序)
struct Call {
  Tool tool = Tool::View;
  nlohmann::ordered_json args;
  std::string str(const char *k) const;
  int num(const char *k) const;
  std::vector<std::string> strs(const char *k) const;
  std::string text() const; // 调用一行: id(键=值, …) (缺省值不写; Show 定长参数的写法)
};

// 一组参数按参数表校验并补缺省 (owner = 报错里参数表的属主, path = 参数的前缀; 键按参数表序); 不合的各条进 errs
bool args_of(ArgDefs spec, std::string_view owner, const nlohmann::ordered_json &args, const std::string &path, nlohmann::ordered_json &out, std::vector<std::string> &errs);
bool call_of(Tool t, const nlohmann::ordered_json &args, const std::string &path, Call &out, std::vector<std::string> &errs);
nlohmann::ordered_json schema_of(ArgDefs spec); // 参数表的 JSON Schema (外部 agent 接口的 inputSchema)

// 大脑的一条回复 → 一个调用 (协议层): 解析 (不合 = error 一行一处); 组工具 {"tool": 组, "args": {"op": …}} 在这里展开成调度单元
struct CallCheck {
  Call call;
  std::string error;
  bool ok() const { return error.empty(); }
};
CallCheck parse_call(std::string_view reply, bool ask);
std::string tool_names(bool ask); // 对外的工具名: 不成组的各自一个, 成组的写 "组 (op|op|…)"

// ---- 说明 (tools/<工具>/README.md, 运行时现读) ----
std::string box_doc_path(Box b);                 // 相对 cpp/src/agent/app/ 的路径
std::string box_doc(Box b);                      // 说明原文 (占位已填) + 参数节 (参数表成文) = 组工具 op=help 交回的
std::string tools_table(bool ask, bool aligned); // 工具总表 (一模式一行): aligned = 按显示宽对齐 (输出样例 tools.md), 否则紧凑 (系统提示)
std::string tools_doc(bool ask);                 // 系统提示的工具节: 总表 + 不成组的说明全文 + 组工具的首段与 op 表

// ---- ask_human 的参数 questions (协议层校验; 作答见 tools/ask_human/AskHuman.hpp) ----
struct Question {
  std::string prompt;
  std::vector<std::string> options;
  std::vector<bool> recommended;
  bool multiple = false;
};
using Questions = std::vector<Question>;
Questions questions_of(const Call &c);

} // namespace agent::app
