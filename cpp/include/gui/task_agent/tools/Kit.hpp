#pragma once

// =============================================================================
// Kit — 时间线、账本、工具契约与统一执行器 Rig: 会话 (Mine, 大脑是大模型或外部 agent) / 工作台 (Bench) 100% 同构同路
// =============================================================================
//   时间线与账本:
//     Step / Act      全会话唯一真相: 一步 = 发给大脑的一条消息 → 它交来的一个调用 → 执行 (调用编号 #<步>); Act = Call + Span + 分段 Lap + ToolOut
//     ToolOut         一个调用的产出: 收尾时由结果 Res 成文的原文 / 折叠 / 结局 / 一行 / 账本作用 (随存档) + 结果本身
//     Tally           时间线的纯折叠 TallyOf(Steps, now) (在跑的补到 now); Finished / AdoptedOf / StagedOf 同为纯函数; 账本只读 Effect, 不认具体工具
//   工具契约: 一律 Call 进 → ToolOut 出, 不碰 Act; 四形 = 四个函数类型, 清单 AGENT_TOOLS 按形声明各行实现列的函数 (同组可共用一个; 签名不合即编译错):
//     Sync   SyncSig   (Call, Seat) → ToolOut     当场做完
//     Pure   PureSig   (Call, Bay)  → ToolOut     纯后台, 算完即是结果
//     Lab    LabSig    (Call, Seat) → Prep        GUI 备料 (先给的 ToolOut + 后台任务) → Lab 计算 (Bay) → GUI 收尾 Commit (ToolOut, Desk); 任务空 = 备料即收尾
//     Human  HumanSig  (Call, Seat) → ToolOut     交出问卷 → 人点选 → 交答案即成文
//   结果 Res: 版式 pg + 一行 title / 结局 verdict / 折叠 (gist + 逐行 keys, 或 keep 原文照留) / 账本作用 fx, 由工具当场填齐;
//     开拍后内容还会变的 (eval_factor 后台收尾 / ask_human 作答 / 作废 / 存档复原) 由 redo 按此刻重排; 成文 (原文 / 折叠 / 截断) 只在收尾一处
//   台面: 当场 Seat (GUI 线程, 可写候选台 Desk 与全局记录) ⇄ 后台 Bay (Lab 线程, 只读快照 ViewEnv + 计算流), 见 tools/Bay.hpp
//   Rig  实验台底座 (Desk + Lab + Notes + 时间线 + doomed + 钟 Watch): 末步调用的一生 open → pump (Lab) / answer (Human) → 收尾; abort 随时作废; restore 存档复原
//        时段一律按 Rig 自己的钟落 (会话的钟可定格, 工作台恒走), 调用方不传时刻
// =============================================================================

#include "gui/task_agent/Bridge.hpp"
#include "gui/task_agent/Llm.hpp"
#include "gui/task_agent/Notes.hpp"
#include "gui/task_agent/Tools.hpp"
#include "gui/task_agent/tools/Page.hpp"
#include "nlohmann/json.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace GUI::Agent {

// ---- 时段、消息 ----
struct Span {
  double t0 = -1.0, t1 = -1.0;
  bool began() const { return t0 >= 0.0; }
  bool ended() const { return t1 >= 0.0; }
  bool running() const { return began() && !ended(); }
  double len(double now) const { return !began() ? 0.0 : (ended() ? t1 : now) - t0; }
  void begin(double t) {
    if (!began())
      t0 = t;
  }
  void end(double t) {
    if (running())
      t1 = t;
  }
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Span, t0, t1)

// 台面的钟 (秒, 自起点; 时间线上的 Span 都按它): 走着 = 现读; 定格 = 停在某刻 (会话停下 / 载入; 工作台恒走)
class Watch {
public:
  double now() const { return held_ >= 0.0 ? held_ : std::chrono::duration<double>(Clock::now() - t0_).count(); }
  void run(double from) { t0_ = Clock::now() - std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(from)), held_ = -1.0; } // 从 from 秒起走
  void hold(double at) { held_ = at; }                                                                                                           // 定格在 at 秒

private:
  using Clock = std::chrono::steady_clock;
  Clock::time_point t0_ = Clock::now();
  double held_ = -1.0;
};

// 消息的模板 (prompt/<id>.md, 见 Prompt.hpp); 时间线上一步发出的是哪种由时间线推出 (KindOf)
enum class Msg : uint8_t { System,
                           First,
                           Result,
                           Test,
                           Retry };
struct MsgDef {
  const char *id, *cn;
};
inline constexpr MsgDef kMsgs[] = {{"system", "系统提示"}, {"first", "首条"}, {"result", "结果"}, {"test", "自检"}, {"retry", "重交"}};
AGENT_ROWS(Msg, kMsgs, Retry);

// ---- 工具的产出 ----
// 一个调用对会话账本的作用 (结果的 fx: 开拍即取一次, 做完再取; 账本 / 回退 / 作废只读它)
struct Effect {
  std::string staged;             // 落下的候选文件 (回退 / 作废时删)
  std::string submitted;          // 收尾提交的候选英文名 (入库与否都记)
  std::string adopted;            // 入库 (自检 / 工作台 = 达门槛) 的候选英文名
  std::optional<Verdict> verdict; // 回测结局
  bool finish = false;            // 收尾: 本条做完即会话结束
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Effect, staged, submitted, adopted, verdict, finish)

// 工具的结构化结果 (唯一类型: Mine 时间线与 Bench 工作台共用); 要存档的另给 static ResPtr load(Call, json, Seat) (实现表按清单的结果类型探到)
//   一个调用交回的整段 = "## [#<步>] 调用一行 [— verdict]" + 空行 + pg 的原文;
//   上下文折叠后 = "[已折叠] [#<步>] 调用一行 [— gist]" + 逐行 "- key" [+ 空行 + 原文 (keep)]
struct Res {
  Page pg;                       // 原文 = pg.text()
  std::string title;             // 时间线上这个调用一行的结论 (对象 + 关键结果)
  std::string verdict;           // 标题末尾的结局 (空 = 不写)
  std::string gist;              // 折叠后调用一行之后的一句 (空 = 不写)
  std::vector<std::string> keys; // 折叠后逐行的关键数
  bool keep = false;             // 折叠后原文照留 (问答 / 说明)
  Effect fx;                     // 对会话账本的作用
  virtual ~Res() = default;
  virtual void redo() {}                                          // 按此刻的状态重排以上各项 (开拍 / 收尾 / 复原时调; 当场填齐的不用)
  virtual bool abort() { return false; }                          // 作废: true = 已改成作废后的样子 (原文照它); false = 只记一句没做完
  virtual nlohmann::ordered_json save() const { return nullptr; } // 存档 (null = 不存)
  virtual void plot(int) const {}                                 // 版式里的图块 (按编号)
  virtual void draw() const {                                     // 结构化展示
    pg.draw([this](int i) { plot(i); });
  }
  void list(std::string g) { title = gist = std::move(g); } // 列表型 (find / doc / note): 一句关键数既是一行也是折叠
  void none() { title = gist = verdict = "无命中"; }
};
using ResPtr = std::shared_ptr<Res>;

// 调用的产出: 收尾 (seal) 时由结果成文 text / fold / verdict / title / fx
struct ToolOut {
  bool ok = true;
  std::string text, fold, verdict, title;
  Effect fx;
  ResPtr res;
};
template <class R>
ToolOut Done(std::shared_ptr<R> r, bool ok = true) {
  return {.ok = ok, .res = std::move(r)};
}
// 没做成: 原文一行原因 (含参数名与怎么改), 结局 "没做成", 折叠后 "没做成: why"
ToolOut Fail(std::string text, std::string why);

// ---- 动作与时间线 ----
// 后台调用的一段 (eval_factor = Search / Run; 其余后台工具没有分段)
struct Lap {
  LabStep step = LabStep::End;
  Span span;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Lap, step, span)

struct Act {
  Call call;
  Span span;
  std::vector<Lap> laps;
  ToolOut out;
};

inline std::string StepTag(int step) { return "#" + std::to_string(step); } // 调用编号 = 它所在的步

// 会话流程的一笔 (停下 / 继续 / 作废的回复), 记在这一步走到的位置之后; 进可读日志, 界面上与调用同列
enum class LogAt : uint8_t { Sent,    // 发出之后 (回复收成之前)
                             Replied, // 回复收成之后 (调用做完之前)
                             Done };  // 调用做完之后
enum class Beat : uint8_t { Pause,
                            Resume,
                            Drop };
struct BeatDef {
  const char *id, *cn;
};
inline constexpr BeatDef kBeats[] = {{"pause", "停下"}, {"resume", "继续"}, {"drop", "作废回复"}};
AGENT_ROWS(Beat, kBeats, Drop);
struct LogMark {
  LogAt at = LogAt::Sent;
  Beat kind = Beat::Pause;
  std::string line, md; // 一行 (停下原因 / 继续的大脑 / 作废的原因) / 日志里的一节
};

struct Step {
  std::string user;        // 发出的消息 (不含插话)
  std::string memo;        // 随它发出的研究员插话
  Span span, think, write; // 发出 → 回复收齐 / 其中的思考 / 正文
  llm::Reply reply;
  std::string error;      // 非空 = 回复不合协议 (无调用; 下一条 = 重交要求)
  std::optional<Act> act; // 回复交来的调用
  std::vector<LogMark> marks;
};
using Steps = std::span<const Step>;

// 第 i 步发出的是哪种消息: 首条 (自检会话的首条同属此类) / 上一步调用的结果 / 上一条不合协议的重交要求
inline Msg KindOf(Steps ss, size_t i) { return i == 0 ? Msg::First : ss[i - 1].act ? Msg::Result
                                                                                   : Msg::Retry; }

// ---- 账本: 时间线的纯折叠 ----
struct Tally {
  Per<Tool, int> calls{}, fails{};
  Per<Verdict, int> verdicts{};
  int submitted = 0, adopted = 0;
  double llm_s = 0.0, act_s = 0.0;
  llm::Usage usage;

  // 调用数 n ⇄ 失败数 failed 同一组口径: 一个工具 / 一类 / 一层 / 全部
  int n(Tool t) const { return calls[t]; }
  int n(Cat c) const { return sum(calls, c); }
  int n(Tier r) const { return sum(calls, r); }
  int n() const { return sum(calls); }
  int failed(Tool t) const { return fails[t]; }
  int failed(Cat c) const { return sum(fails, c); }
  int failed(Tier r) const { return sum(fails, r); }
  int failed() const { return sum(fails); }
  int n(Verdict v) const { return verdicts[v]; }
  int staged() const { return n(Tool::EvalFactor) - n(Verdict::Unstaged); }

private:
  static int sum(const Per<Tool, int> &v, Cat c);
  static int sum(const Per<Tool, int> &v, Tier r);
  static int sum(const Per<Tool, int> &v);
};

Tally TallyOf(Steps ss, double now);       // 发出的回复与开始的调用 (在跑的计到 now; 失败 / 结局 / 提交 / 入库只计做完的)
bool Finished(Steps ss);                   // 末个发出的一步之前 finish 已做完且收了尾: 会话结束 (再发出一条即作罢)
std::set<std::string> AdoptedOf(Steps ss); // 做成的入库的英文名
std::set<std::string> StagedOf(Steps ss);  // 开拍了的调用落下的候选文件 (回测备料即落, 在跑的也算)

// ---- 台面与四形 ----
struct Seat {
  Desk &desk;
  Notes &notes;
  const Gate &gate;
  int me;                                      // 本调用的编号 (= 步)
  std::string session;                         // 会话目录 (工作台 / 输出样例 = 空); 作用域取 desk.scope()
  bool gpu = false;                            // eval_factor 的回测上 GPU
  bool hollow = false;                         // 输出样例的后门 (测试目录): eval_factor 跳过 Search, 按 "没有一个点算得出滚动窗" 收尾 (无权重的版式)
  bool dry() const { return session.empty(); } // 不落记录: 全局记录只给编号不写, finish 的提交只查门槛不入库
};

// Lab 形的备料: 先给的产出 (结果的半成品) + 后台任务 (空 = 备料即收尾)
struct Prep {
  ToolOut out;
  LabTask task;
};

using SyncSig = ToolOut(const Call &, Seat &);
using PureSig = ToolOut(const Call &, Bay &);
using LabSig = Prep(const Call &, Seat &);
using HumanSig = ToolOut(const Call &, Seat &);

// ---- 全部工具函数的声明 (清单一行 = 实现列按形的签名; 同组共用的重复声明无妨): 定义在 tools/<工具>/*.cpp ----
#define AGENT_TOOL_DECL(T, id, cn, F, B, Fn, A, R) F##Sig Fn;
AGENT_TOOLS(AGENT_TOOL_DECL)
#undef AGENT_TOOL_DECL

// ---- 统一调用底座 Rig (Mine / Bench 共用): 只驱动末步的调用 ----
struct Rig {
  Desk desk;
  Lab lab;
  Notes notes;
  std::vector<Step> timeline;
  std::vector<std::string> doomed;
  Watch watch;

  double now() const { return watch.now(); }
  int step() const { return static_cast<int>(timeline.size()); }
  Tally tally() const { return TallyOf(timeline, now()); }
  const Act *acting() const; // 末步在跑或待做的调用 (没有 = 空)
  bool asking() const;       // 末步的调用在等研究员答 (问卷已交出, 未收尾)

  Seat seat(const Gate &gate, std::string_view session, bool gpu); // 本调用 = 末步的
  void flush();

  bool open_act(Seat &s);                                     // 开拍; true = 当场做完 (Sync, 或备料即收尾的 Lab)
  bool pump_act();                                            // 收 Lab 的 tick (分段 / 收尾); true = 末步调用刚做完
  void answer_act();                                          // 交 ask_human 的答案
  void abort_act();                                           // 作废在跑的 (落了文件的回测删候选)
  void restore(const nlohmann::ordered_json &saved, Seat &s); // 存档的时间线 (与 timeline 逐步对应) 里各调用的结果在当前台面上复原
};

} // namespace GUI::Agent
