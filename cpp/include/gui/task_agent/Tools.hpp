#pragma once

// =============================================================================
// Tools — agent 的工具真相表: 系统提示的 "工具" 节 / 回复解析 / 参数校验 / 界面都从同一张表出
// =============================================================================
//   回复 = 一个调用 {"tool": 名, "args": {...}}; 系统执行后, 下一条消息交回它的结果
//   形 Form (清单一列 = 工具函数的签名, 见 tools/Kit.hpp; 也是执行的唯一分派轴, lab = 交右翼后台):
//     Sync   当场   GUI 线程当场做完 (检索 find.* / 记录 note.* / 各组 help / 收尾)
//     Pure   后台   纯后台: 交右翼 worker 算完即是结果 (观察 view_* / 盘口重放 view_book / 研报库 doc.*)
//     Lab    后台   GUI 备料 → 后台 → GUI 收尾 (回测 eval_factor)
//     Human  等人   等研究员点选答案 (ask_human)
//   类 Cat (清单一列 = 类别 "层: 类名", 系统提示总表与分节 / 界面分组 / 账本计数同按它; 后台的口径也按它: Doc 不带观察快照, Trial 占批量计算权, 其余交互)
//     层 Tier: 研究 (特征 / 回测调参 / 因子) 在前, 辅助 (系统 / 研报 / 记录 / 问研究员 / 收尾) 在后
//   组 (Cat 带组名的那几类: find / doc / note): 对外只露一个组工具, 回复写 {"tool": 组, "args": {"op": 子操作, ...}}, 解析时展开成清单里的子工具 (id = 组.op);
//     系统提示只给组的简介与各 op 一行用途, 完整说明 (参数 / 返回) 由每组的 op=help 交回; 子工具在结果标题 / 日志 / 界面上一律写 组.op
//   校验两层:
//     协议层 (ParseCall): JSON 结构 / 工具名 / 参数类型与范围 → 不合则不执行, 记成一步错, 下一条 = 重交要求
//     数据层 (执行期): 因子 / 特征 / 代码 / 日期 / 研报 id 不成 → 该调用 ok=false 写原因
//   工具清单 AGENT_TOOLS (唯一顺序 = Tool 的值): 一行一个工具 (枚举, id, 中文名, 形, 类, 折叠后留原文, 结果类型);
//     Tool 挂入 AGENT_ROWS (Named + Tabled): def(t) 编译期取元数据, IdOf / FindId / JSON 序列化与其他枚举同一套
//     说明表 doc(t) (Tools.cpp) 存编译期类型化参数表 ArgDef 与成文说明; 工具函数的声明与实现表 kSpecs (tools/Kit.hpp / Kit.cpp) 由清单生成, 签名不合即编译错
//   每个工具四面对仗: 输入 Call → 结构化结果 Res (唯一载体, 基类 tools/Kit.hpp, 各工具的 tools/<族>.hpp) → 原文 text()/gist() (tools/<族>/<工具>.cpp) ↔ 展示 draw() (ui/<族>/<工具>.cpp)
//     族 = 实现同源的一组文件: look (特征 / 因子两类的 view_*, 共用观察核) / trial / find / doc / note / misc (问研究员 / 收尾 / 各组 help)
//   这里是协议层 (清单 / 参数 / 解析), 执行层 (结果 / 产出 / 时间线 / 底座) 在 tools/Kit.hpp
//   参数表 ArgDef 同时描述外部 agent 接口工具 (open / run, Remote.cpp) 的参数: 校验 ArgsOf 与 inputSchema SchemaOf 同表出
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

// 层 Tier: 研究 (围绕因子与特征本身) / 辅助 (检索 · 研报 · 记录 · 问答 · 收尾)
enum class Tier : uint8_t { Study,
                            Aid };
struct TierDef {
  const char *cn;
};
inline constexpr TierDef kTiers[] = {{"研究"}, {"辅助"}};
AGENT_ROWS(Tier, kTiers, Aid);

// 类 Cat: 类别 = 层: 类名 (如 "研究: 特征"); 清单里同类的工具相邻, 类序即工具序
enum class Cat : uint8_t { Feature,  // view_feature / view_book
                           Trial,    // eval_factor
                           Factor,   // view_explain / view_layers / view_response / view_trades / view_holders / view_stock
                           Find,     // find.*
                           Doc,      // doc.*
                           Note,     // note.*
                           Ask,      // ask_human
                           Finish }; // finish
struct CatDef {
  const char *en; // 主栏 Tools 下的组名
  Tier tier;
  const char *cn;       // 类名
  const char *group;    // 组工具名 (nullptr = 不成组, 类里的工具各自对外)
  const char *group_cn; // 组工具的中文名
  const char *brief;    // 组工具的一行用途 (系统提示总表)
  const char *desc;     // 组的简介 (系统提示的组节首)
};
inline constexpr CatDef kCats[] = {
    {"Feature", Tier::Study, "特征", nullptr, "", "", ""},
    {"Trial", Tier::Study, "回测调参", nullptr, "", "", ""},
    {"Factor", Tier::Study, "因子", nullptr, "", "", ""},
    {"Find", Tier::Aid, "系统", "find", "检索", "本系统里查: 特征叶 / 已试候选 / 正式库 / 全局记录",
     "查本系统里的东西: 特征叶、本作用域已试的候选、正式因子库、全局记录. 列表类 op 一律 query 筛 / n 列几个 / skip 跳过已看的 (没列完时结果末尾给接着看的 skip)"},
    {"Doc", Tier::Aid, "研报", "doc", "研报", "研报库: 查研报 / 查研报因子 / 读一篇",
     "查与读研报库 (券商金工研报的标注与全文): 查研报、查研报里提出过的因子、读一篇. 查的 op 一律 query 筛 / n 列几个 / skip 跳过已看的; 读一篇没读完时结果末尾给接着读的参数"},
    {"Note", Tier::Aid, "记录", "note", "记录", "提全局记录: 发现 / 特征申请 / 反馈",
     "提全局记录 (跨会话、跨作用域累积, 研究员与后续会话的 agent 都看得到; 查已有的用 find.notes). 各 op 一律 title 一句话 + 该类的几栏 + ref (附议同类已有一条; 空 = 新提)"},
    {"Ask", Tier::Aid, "问研究员", nullptr, "", "", ""},
    {"Finish", Tier::Aid, "收尾", nullptr, "", "", ""}};
AGENT_ROWS(Cat, kCats, Finish);

// 工具清单: X(枚举, id, 中文名, 形, 类, 上下文折叠后仍留原文, 结果类型 (tools/<类>.hpp; 按参数分两种结果的写共同基类))
//   成组的类里: id = 组.op, 枚举 = 类名 + op 大驼峰; 每组末行是 help
#define AGENT_TOOLS(X)                                                         \
  X(ViewFeature, "view_feature", "看特征", Pure, Feature, false, FeatureRes)   \
  X(ViewBook, "view_book", "看盘口重放", Pure, Feature, false, BookRes)        \
  X(EvalFactor, "eval_factor", "回测", Lab, Trial, false, TrialRes)            \
  X(ViewExplain, "view_explain", "看成分", Pure, Factor, false, ExplainRes)    \
  X(ViewLayers, "view_layers", "看分层", Pure, Factor, false, LayersRes)       \
  X(ViewResponse, "view_response", "看响应", Pure, Factor, false, ResponseRes) \
  X(ViewTrades, "view_trades", "看交割单", Pure, Factor, false, TradesRes)     \
  X(ViewHolders, "view_holders", "看常客", Pure, Factor, false, LookRes)       \
  X(ViewStock, "view_stock", "看个股", Pure, Factor, false, LookRes)           \
  X(FindLeaves, "find.leaves", "查特征叶", Sync, Find, false, LeavesRes)       \
  X(FindTried, "find.tried", "列已试", Sync, Find, false, TriedRes)            \
  X(FindLibrary, "find.library", "列正式库", Sync, Find, false, LibraryRes)    \
  X(FindNotes, "find.notes", "查全局记录", Sync, Find, false, NotesRes)        \
  X(FindHelp, "find.help", "检索说明", Sync, Find, true, HelpRes)              \
  X(DocReports, "doc.reports", "查研报", Pure, Doc, false, ReportsRes)         \
  X(DocFactors, "doc.factors", "查研报因子", Pure, Doc, false, FactorsRes)     \
  X(DocRead, "doc.read", "读研报", Pure, Doc, false, ReadRes)                  \
  X(DocHelp, "doc.help", "研报说明", Sync, Doc, true, HelpRes)                 \
  X(NoteInsight, "note.insight", "记发现", Sync, Note, true, NoteRes)          \
  X(NoteFeature, "note.feature", "申请特征", Sync, Note, true, NoteRes)        \
  X(NoteIssue, "note.issue", "报问题", Sync, Note, true, NoteRes)              \
  X(NoteHelp, "note.help", "记录说明", Sync, Note, true, HelpRes)              \
  X(AskHuman, "ask_human", "问研究员", Human, Ask, true, AskRes)               \
  X(Finish, "finish", "收尾", Sync, Finish, true, FinishRes)

#define AGENT_TOOL_ID(T, id, cn, F, C, keep, R) T,
enum class Tool : uint8_t { AGENT_TOOLS(AGENT_TOOL_ID) };
#undef AGENT_TOOL_ID

struct ToolMeta {
  const char *id, *cn;
  Form form;
  Cat cat;
  bool keep;
  constexpr bool lab() const { return def(form).lab; }
  constexpr const char *group() const { return def(cat).group; } // 所在组 (nullptr = 不成组)
  constexpr std::string_view op() const {                        // 组里的子操作名 (id 去掉 "组.")
    return group() ? std::string_view(id).substr(std::string_view(group()).size() + 1) : std::string_view();
  }
};
#define AGENT_TOOL_META(T, id, cn, F, C, keep, R) {id, cn, Form::F, Cat::C, keep},
inline constexpr ToolMeta kTools[] = {AGENT_TOOLS(AGENT_TOOL_META)};
#undef AGENT_TOOL_META
AGENT_ROWS(Tool, kTools, Finish);

// 同类相邻且按类序; 成组的类: 工具 id 恰是 组.op, 且组末行是 help; 不成组的 id 不带 "."
constexpr bool groups_ok() {
  for (size_t i = 0; i < std::size(kTools); ++i) {
    const ToolMeta &m = kTools[i];
    if (i > 0 && kTools[i - 1].cat > m.cat)
      return false;
    const std::string_view id = m.id;
    if (!m.group()) {
      if (id.find('.') != std::string_view::npos)
        return false;
      continue;
    }
    const std::string_view g = m.group();
    if (id.size() <= g.size() + 1 || id.substr(0, g.size()) != g || id[g.size()] != '.')
      return false;
    const bool last = i + 1 == std::size(kTools) || kTools[i + 1].cat != m.cat;
    if (last != (m.op() == "help"))
      return false;
  }
  return true;
}
static_assert(groups_ok(), "同类相邻且按类序; 成组的类: id = 组.op, 组末行是 help");

enum class Arg : uint8_t { Str,
                           Int,
                           Bool,
                           Strs,
                           Obj,
                           Questions };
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
  constexpr bool required() const { return std::holds_alternative<std::monostate>(def); }
  constexpr bool unset() const { return std::holds_alternative<Unset>(def); }
  constexpr bool empty_ok() const {
    const auto *s = std::get_if<std::string_view>(&def);
    return s && s->empty();
  }
};
using ArgDefs = std::span<const ArgDef>;

struct ToolDoc {
  Tool id;
  ArgDefs args;
  const char *desc = "", *out = "";
  const char *brief = ""; // 一行用途 (不成组的进系统提示总表, 成组的进组节)
};

const ToolDoc &doc(Tool t);
const ArgDef &ArgOf(Tool t, std::string_view key); // 参数表里的一项 (须有; 可选集 choices 即该参数取值的唯一真相)
std::string ToolText(const char *s);
std::string ArgText(const ArgDef &a);
nlohmann::ordered_json SeedJson(const ArgDef &a);
std::string FieldsText(Tool t, const nlohmann::ordered_json &args, std::initializer_list<std::string_view> skip, std::string_view bullet = "");

// 一个已通过参数表校验的调用 (缺省已补齐, 键按参数表序)
struct Call {
  Tool tool = Tool::ViewFeature;
  nlohmann::ordered_json args;
  std::string str(const char *k) const;
  int num(const char *k) const;
  std::vector<std::string> strs(const char *k) const;
  std::string text(size_t cap = 0) const;
};

// 一组参数按参数表校验并补缺省 (owner = 报错里参数表的属主, path = 参数的前缀; 键按参数表序); 不合的各条进 errs
bool ArgsOf(ArgDefs spec, std::string_view owner, const nlohmann::ordered_json &args, const std::string &path, nlohmann::ordered_json &out, std::vector<std::string> &errs);
bool CallOf(Tool t, const nlohmann::ordered_json &args, const std::string &path, Call &out, std::vector<std::string> &errs);
nlohmann::ordered_json SchemaOf(ArgDefs spec); // 参数表的 JSON Schema (外部 agent 接口的 inputSchema)

// 大脑的一条回复 → 一个调用 (协议层): 解析 (不合 = error 一行一处); 组工具 {"tool": 组, "args": {"op": …}} 在这里展开成子工具
struct CallCheck {
  Call call;
  std::string error;
  bool ok() const { return error.empty(); }
};
CallCheck ParseCall(std::string_view reply, bool ask);
std::string ToolNames(bool ask); // 对外的工具名: 不成组的各自一个, 成组的写 "组 (op|op|…)"
std::string ToolsDoc(bool ask);  // 系统提示的工具节: 不成组的完整说明, 成组的只给组节 (完整说明见 GroupHelp)
std::string GroupHelp(Cat c);    // 一组各子工具的完整说明 (op=help 交回的原文)
std::string CatLabel(Cat c);     // 类别 "层: 类名" (如 "研究: 特征")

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
