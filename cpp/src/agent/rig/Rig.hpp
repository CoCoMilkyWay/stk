// Rig — 时间线、账本、工具契约与统一执行器 Rig: 会话 (Mine, 大脑是大模型或外部 agent) / 工作台 (Bench) 100% 同构同路
//   时间线与账本:
//     Step / Act      全会话唯一真相: 一步 = 发给大脑的一条消息 → 它交来的一个调用 → 执行 (调用编号 #<步>); Act = Call + Span + 分段 Lap + ToolOut
//     ToolOut         一个调用的封存 = 结论 Outcome (做成与否 / 一行 / 账本作用 / 模式, 与结果 Res 同一份) + 收尾时成文的原文 / 折叠 (随存档) + 结果本身
//     Tally           时间线的纯折叠 tally_of(Steps, now) (在跑的补到 now); finished / adopted_of / staged_of 同为纯函数; 账本只读 Effect, 不认具体工具
//   工具契约: 一律 Call 进 → 结果 Res 出, 不碰 Act; 四形 = 四个函数类型, 清单 AGENT_TOOLS 按形声明各行实现列的函数 (同组可共用一个; 签名不合即编译错):
//     Sync   SyncSig   (Call, Seat) → ResPtr      当场做完
//     Human  HumanSig  (Call, Seat) → ResPtr      同 Sync 形; 交出问卷 → 人点选 → 交答案即成文
//     Pure   PureSig   (Call, Bay)  → ResPtr      纯后台, 算完即是结果
//     Lab    LabSig    (Call, Seat) → Prep        GUI 备料 (先给的结果 + 后台任务) → Lab 计算 (Bay) → GUI 收尾 Commit (备料的结果, Desk) → 收尾的结果; 任务空 = 备料即收尾
//   结果 Res = 结论 Outcome (做成与否 ok / 一行 title / 账本作用 fx / 模式 mode: 落在模式表的哪一行, 空 = 本工具的 fail) + 版式 pg + 折叠 (gist + 逐行 keys, 或 keep 原文照留),
//     由工具当场填齐; 没做成 Fail 也是一个 Res; 调用标题末尾的结局由模式表给 (ModeDef::tag);
//     开拍后内容还会变的 (eval_factor 后台收尾 / ask_human 作答 / 作废 / 存档复原) 由 redo 按此刻重排; 成文 (原文 / 折叠 / 截断) 只在收尾一处
//   台面: 当场 Seat (GUI 线程, 可写候选台 Desk 与全局记录) ⇄ 后台 Bay (Lab 线程, 只读快照 ViewEnv + 计算流), 见 Lab.hpp
//   Rig  实验台底座 (Desk + Lab + Notes + 时间线 + doomed + 钟 Watch): bind 绑作用域 (会话 / 工作台 / 输出样例 / Mine 页浏览同一处);
//        末步调用的一生 open → pump (Lab) / answer (Human) → 收尾; abort 随时作废; restore 存档复原
//        时段一律按 Rig 自己的钟落 (会话的钟可定格, 工作台恒走), 调用方不传时刻
#pragma once

#include "agent/lab/Lab.hpp"
#include "agent/mind/Mind.hpp"
#include "agent/rig/Notes.hpp"
#include "agent/rig/Page.hpp"
#include "agent/rig/Tools.hpp"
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

namespace agent {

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

// ---- 工具的产出 ----
// 一个调用对会话账本的作用 (结果的 fx: 开拍即取一次, 做完再取; 账本 / 回退 / 作废只读它)
struct Effect {
  std::string staged;             // 落下的候选文件 (回退 / 作废时删)
  std::string submitted;          // 收尾提交的候选英文名 (入库与否都记)
  bool adopted = false;           // 提交的入库了 (自检 / 工作台 = 达门槛)
  std::optional<Verdict> verdict; // 回测结局
  bool finish = false;            // 收尾: 本条做完即会话结束
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Effect, staged, submitted, adopted, verdict, finish)

// 调用的结论 (结果 Res 当场填齐 ⇄ 封存 ToolOut 收尾时整份取它)
struct Outcome {
  bool ok = true;           // 做成了 (没做成的原文写原因与怎么改)
  std::string title;        // 时间线上这个调用一行的结论 (对象 + 关键结果)
  Effect fx;                // 对会话账本的作用
  std::optional<Mode> mode; // 落在模式表的哪一行 (结果: 空 = 没做成, 收尾落本工具的 fail; 封存: 空 = 未收尾)
};

struct Seat;

// 工具的结构化结果 = 结论 + 版式 + 折叠的料 (唯一类型: Mine 时间线与 Bench 工作台共用);
//   要存档的另给 static ResPtr load(Call, json) (实现表按 tools/registry/Registry.hpp ResOf 探到): 只读存档 (读不回即抛, 在存档的 disk::load 里调) ⇄ bind 接上台面
//   一个调用交回的整段 = "## [#<步>] 调用一行 [— 结局]" + 空行 + pg 的原文;
//   上下文折叠后 = "[已折叠] [#<步>] 调用一行 [— gist]" + 逐行 "- key" [+ 空行 + 原文 (keep)]
struct Res : Outcome {
  Page pg;                       // 原文 = pg.text()
  std::string gist;              // 折叠后调用一行之后的一句 (空 = 不写)
  std::vector<std::string> keys; // 折叠后逐行的关键数
  bool keep = false;             // 折叠后原文照留 (问答 / 说明)
  virtual ~Res() = default;
  virtual void bind(Seat &) {}                                    // 存档复原: load 读回的结果接上当前台面 (随后 redo)
  virtual void redo() {}                                          // 按此刻的状态重排以上各项 (开拍 / 收尾 / 复原时调; 当场填齐的不用)
  virtual bool abort() { return false; }                          // 作废: true = 已改成作废后的样子 (原文照它, 记没做成); false = 换成一句没做完
  virtual nlohmann::ordered_json save() const { return nullptr; } // 存档 (null = 不存)
  virtual void plot(int) const {}                                 // 版式里的图块 (按编号)
  virtual void draw() const {                                     // 结构化展示
    pg.draw([this](int i) { plot(i); });
  }
  void list(Mode m, std::string g) { mode = m, title = gist = std::move(g); } // 列表型 (find / doc / note): 一句关键数既是一行也是折叠
};
using ResPtr = std::shared_ptr<Res>;

// 没做成: 原文一行原因 (含参数名与怎么改), 不给模式 (落本工具的 fail), 折叠后 "没做成: why" (不给 why = 原因的开头)
ResPtr fail(std::string text, std::string why = {});

// 调用的封存 = 结论 + 原文 + 折叠: 结果 res 开拍即在 (纯后台的收尾才到), 账本作用 fx 开拍即取; 其余收尾 (seal) 时由结果成文; 载入的会话只有封存 (结果另经 load 复原)
struct ToolOut : Outcome {
  std::string text, fold;
  ResPtr res;
  std::string_view tag() const { return mode ? def(*mode).tag() : ""; } // 调用标题末尾的结局 (空 = 不写)
};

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

inline std::string step_tag(int step) { return "#" + std::to_string(step); } // 调用编号 = 它所在的步

// 会话流程的一笔 (停下 / 继续 / 作废的回复), 记在这一步走到的位置之后; 只记事实, 成文在 Journal (可读日志), 界面上与调用同列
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
  std::string line;  // 一行: 停下原因 / 继续的大脑 / 作废的原因
  std::string clock; // 记下的时刻 HH:MM:SS
  llm::Reply reply;  // 作废的那条回复 (Drop; 本步退回待发后只在这里)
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
// 时间线 JSON 契约 (读写严格成对; 会话存档 app/Journal 经它读写)
void to_json(nlohmann::ordered_json &j, const Act &a);
void from_json(const nlohmann::ordered_json &j, Act &a);
void to_json(nlohmann::ordered_json &j, const Step &sp);
void from_json(const nlohmann::ordered_json &j, Step &sp);

// ---- 账本: 时间线的纯折叠 ----
struct Tally {
  Per<Tool, int> calls{}, fails{};
  Per<Verdict, int> verdicts{};
  int submitted = 0, adopted = 0;
  double llm_s = 0.0, act_s = 0.0;
  llm::Usage usage;

  // 调用数 n ⇄ 失败数 failed 同一组口径 g (Tools.hpp in_group): 一个调度单元 / 一类 / 全部 (不给)
  template <class G = AnyTool>
  int n(G g = {}) const { return sum(calls, g); }
  template <class G = AnyTool>
  int failed(G g = {}) const { return sum(fails, g); }
  int n(Verdict v) const { return verdicts[v]; }
  int staged() const { return n(Tool::EvalFactor) - n(Verdict::Unstaged); }
  std::string by_cat() const; // 逐类调用数 "观察 3 · 调参 2 · …" (没有调用的类不写)

private:
  template <class G>
  static int sum(const Per<Tool, int> &v, G g) {
    int s = 0;
    for (const Tool t : kVals<Tool>)
      s += in_group(t, g) ? v[t] : 0;
    return s;
  }
};

Tally tally_of(Steps ss, double now);       // 发出的回复与开始的调用 (在跑的计到 now; 失败 / 结局 / 提交 / 入库只计做完的)
bool finished(Steps ss);                    // 末个发出的一步之前 finish 已做完且收了尾: 会话结束 (再发出一条即作罢)
std::set<std::string> adopted_of(Steps ss); // 做成的入库的英文名
std::set<std::string> staged_of(Steps ss);  // 开拍了的调用落下的候选文件 (回测备料即落, 在跑的也算)

// ---- 台面与四形 ----
struct Seat {
  Desk &desk;
  Notes &notes;
  const Gate &gate;
  int me;                                      // 本调用的编号 (= 步)
  std::string session;                         // 会话目录 (工作台 / 输出样例 = 空); 作用域取 desk.scope()
  bool gpu = false;                            // eval_factor 的回测上 GPU
  bool dry() const { return session.empty(); } // 不落记录: 全局记录只给编号不写, finish 的提交只查门槛不入库
};

// Lab 形的备料: 先给的结果 (半成品) + 后台任务 (空 = 备料即收尾)
struct Prep {
  ResPtr res;
  LabTask task;
};

using SyncSig = ResPtr(const Call &, Seat &);
using PureSig = ResPtr(const Call &, Bay &);
using LabSig = Prep(const Call &, Seat &);
using HumanSig = SyncSig;

// ---- 全部工具函数的声明 (清单一行 = 实现列按形的签名; 同组共用的重复声明无妨): 定义在 tools/<工具>/*.cpp ----
#define AGENT_TOOL_DECL(T, id, cn, F, B, Fn, A) F##Sig Fn;
AGENT_TOOLS(AGENT_TOOL_DECL)
#undef AGENT_TOOL_DECL

// 工具实现表 (AGENT_TOOLS 唯一展开, 定义在 tools/registry/Registry.cpp: 那里见得到全部工具的结果类型): 开拍 open_tool (四形一律包成 (Call, Seat) → Prep) ⇄
//   存档复原 restore_tool (按结果类型探 R::load; 不存结果的工具 = nullptr)
Prep open_tool(const Call &c, Seat &s);
using RestoreFn = ResPtr (*)(const Call &, const nlohmann::ordered_json &);
RestoreFn restore_tool(Tool t);

// 存档的时间线 saved (与 timeline 逐步对应) 里各调用存了的结果读回 timeline (只读存档, 读不回即抛: 在存档的 disk::load 里调; 接上台面见 Rig::restore)
void load_results(const nlohmann::ordered_json &saved, std::vector<Step> &timeline);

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
  Tally tally() const { return tally_of(timeline, now()); }
  const Act *acting() const; // 末步在跑或待做的调用 (没有 = 空)
  bool asking() const;       // 末步的调用在等研究员答 (问卷已交出, 未收尾)
  bool busy() const { return acting() || lab.busy(); }
  bool refreshing() const { return refreshing_; }

  Seat seat(const Gate &gate, std::string_view session, bool gpu); // 本调用 = 末步的
  void bind(const Ground &g, const Scope &sc, bool test);          // 绑作用域 (须 Lab 闲着): 候选台重绑 + 全局记录按目录载入; 时间线不动
  void flush();
  bool refresh(); // 统计不在当前评估期上的已试候选 / 正式库按原权重在当前评估期上重算 (Desk::recalc 交 Lab, 每个每次绑定至多一回); true = 在算

  bool open_act(Seat &s); // 开拍; true = 当场做完 (Sync, 或备料即收尾的 Lab)
  bool pump_act();        // 收 Lab 的 tick (分段 / 收尾; 重算收尾即重扫候选); true = 末步调用刚做完
  void answer_act();      // 交 ask_human 的答案
  void abort_act();       // 作废在跑的 (落了文件的回测删候选)
  void restore(Seat &s);  // 载入的时间线里 load_results 读回的各结果在当前台面上复原 (bind + redo)

private:
  bool refreshing_ = false;
  std::set<std::string> refreshed_; // 本次绑定里交过重算的 (Desk::recalc 的 seen; 算不成的不再重交)
};

} // namespace agent
