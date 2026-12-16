#pragma once

// =============================================================================
// Prompt — 提示词模板、消息组装、调用成文与对话上下文纯函数 TurnsOf (纯成文层, 不持会话数据)
// =============================================================================
//   原文随代码 (cpp/include/gui/task_agent/ 下, 运行时现读: 改了即生效; Config 页 Save 写回源码树):
//     prompt/<名>.md 消息模板 + prompt/families.md 特征族卡 (系统提示的叶表) / entry/agent_{mcp,cli}.md 外部 agent 的两种接法的入口 (Remote / py/agent.py)
//   模板 = prompt/<名>.md ({{键}} 占位 = 该消息的键 MsgDef::keys 或常量键, 未知键立即 assert; 程序一开 CheckTexts 以空值试填各模板):
//     system  静态前缀 (会话内逐字节不变): 作用域 / 行与时刻 / 语法与口径 / 入库门槛 / 做法 / 协议 / 工具表 / 特征族卡与叶表 / 算子表
//     first   首条 user: 已试候选 / 正式库 / 全局记录规模 + 能否提问 + 开工 (+ 本会话要求)
//     test    自检会话首条: 把每个工具调一遍, 问题记 note.issue, 末了总评再 finish (+ 本会话要求)
//     result  上一个调用的结果 (标题带调用编号 #<步>) + 下一步
//     retry   上一条回复不合协议 (标题带它占的调用编号 #<步>): 逐条列出不合处, 要求改正重交
//   时间线与状态账本见 tools/Kit.hpp; TurnsOf(Steps) 纯函数给出只追加的完整对话 (每步 = 消息 + 回复):
//     原样留着的近处超 kCtxChars 字, 即把更早的结果整块折成结论 (折叠点 kFoldSteps 步一跳, 其间前缀不变);
//     原样留着的消息里读数规则块 (口径 / 读法, tools/Page.hpp) 与前面逐字相同的只写 "同 [#N]" (N = 原样留着的里头一回给全文的那条)
//   分层: 底座 tools/Kit.hpp < 成文 Prompt (消息与上下文) ⇄ 各工具的原文; 候选结局的成文与 Result 同处 (Result.hpp), 给人看的日志与报告在 Journal.hpp, 列表的命中 / 没列完在 Text.hpp
// =============================================================================

#include "gui/task_agent/Desk.hpp"
#include "gui/task_agent/Llm.hpp"
#include "gui/task_agent/tools/Kit.hpp"

#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>

namespace GUI::Agent {

// 消息的模板 (prompt/<id>.md); 时间线上一步发出的是哪种由时间线推出 (KindOf)
enum class Msg : uint8_t { System,
                           First,
                           Result,
                           Test,
                           Retry };
struct MsgDef {
  const char *id, *cn;
  const char *keys; // 组消息时填的键 (空格隔开; 组时恰给这些), 模板里另可用常量键 (Config kConsts)
};
inline constexpr MsgDef kMsgs[] = {
    {"system", "系统提示", "pool pool_cn level seg rows open_rows hold hold_key hold_desc window srcs roll_parts search_pts ts_root_d max_d max_ops gate gate_turn ask tools leaves eg_leaf ops"},
    {"first", "首条", "hold remark budget tried library notes start"},
    {"result", "结果", "result next"},
    {"test", "自检", "tools remark ask"},
    {"retry", "重交", "step errors"}};
AGENT_ROWS(Msg, kMsgs, Retry);

// 第 i 步发出的是哪种消息: 首条 (自检会话的首条同属此类) / 上一步调用的结果 / 上一条不合协议的重交要求
inline Msg KindOf(Steps ss, size_t i) { return i == 0 ? Msg::First : ss[i - 1].act ? Msg::Result
                                                                                   : Msg::Retry; }

// ---- 原文读写 ----
std::filesystem::path TextPath(std::string_view rel); // cpp/include/gui/task_agent/<rel>
std::string LoadText(std::string_view rel);           // 须存在
std::filesystem::path PromptPath(Msg m);
std::string LoadPrompt(Msg m);
void SavePrompt(Msg m, const std::string &text);
// 原文自检 (Agent 任务首帧, 不合即 assert): 可作因子输入的叶都有族卡 · 各模板 / 叶段 / 工具说明的占位都认得
void CheckTexts();

// ---- 调用成文 ----
std::string CallTitle(const Act &a, int step);    // [#<步>] 调用一行 [— 结局]
std::string FoldText(const Act &a, int step);     // [已折叠] [#<步>] 折叠后留的
std::string DoingText(const Act &a, double frac); // 在跑的调用此刻在做什么: eval_factor 写阶段 (Search / Run), 后台的带进度
std::string ResultText(const Act &a, int step);   // 一个调用的结果原文 (标题 = 调用编号 + 调用; result 消息的结果节)

// ---- 消息组装与上下文纯函数 ----
std::string SystemMessage(const Context &c, const Gate &g, bool ask);
std::string FirstMessage(const Desk &d, const std::string &notes, bool ask, const std::string &remark, const std::string &left); // 已试候选 / 正式库的规模取候选台的
std::string TestMessage(bool ask, const std::string &remark);
std::string ResultMessage(const Act &a, int step, bool test, const std::string &left);
std::string RetryMessage(const std::string &error, int step); // 上一条回复不合协议的重交要求 (error 一行一处; step = 它占的调用编号)
std::string MemoText(const std::string &memo);
std::string TextOf(const Step &sp);
llm::Turns TurnsOf(Steps ss); // 完整对话 (内置无状态后端每步用; 有状态的大脑只在新开一段对话时用, 其后只收本条)

} // namespace GUI::Agent
