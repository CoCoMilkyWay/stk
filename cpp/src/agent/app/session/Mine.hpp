#pragma once

// =============================================================================
// Mine — 挖掘会话 (唯一一套) 的主循环与计数 (基于双翼 大脑 ⇄ Rig 对仗底座; 存档 / 日志 / 停下报告见 Journal; 无 ImGui, 界面见 TaskAgent)
// =============================================================================
//   主循环 advance (唯一状态 = 时间线 + 停下原因 (非空 = 停着); 阶段由末步推出), 一步一个调用:
//     (发消息 / 执行调用前: 已试候选有统计不在当前评估期上的先在后台按原权重重算, 首条消息按重算后的候选台成文)
//     末步未发出 → 交大脑; 在等回复 / 在跑的调用 (后台 Lab 或等研究员答的 ask_human) → 等;
//     调用未做 → 启动它; 做完 → 下一条入时间线 (它的结果; 不合协议 = 重交要求), finish / 连续不合 / 预算到了即停
//   大脑两形同接口 (agent/app/mind/Llm.hpp): 内置大模型 Chat / 外部 agent 的信箱 Inbox (经 MCP, agent/app/mind/Remote.hpp); 只在 mind() 一处按 Setup::remote 选其一,
//     发出 / 收到 / 作废一律同一条路. 游标 told_ 记大脑连着收到第几步: 连着的只给本条, 否则 (首次 / 载入 / 回退 / 作废过) 给整份 turns_of
//   不合协议的回复照收成一步 (无调用, Step::error = 原因), 下一条即重交要求
//   停下只有 Cancel (在收的回复 / 在跑的调用作废) 与系统停 (finish / 预算 / 连续不合 / 回复失败); 继续 = 接着 advance
//   调用执行统一走 Rig (open_act → pump_act / answer_act, abort_act; 与工作台 Bench 同一底座); 账本即时间线的纯折叠 (tools/Rig.hpp)
//   钟 = Rig::watch: 在跑时走, 停下 / 载入即定格, 继续从定格处接着走 (用时只计在跑的段)
// =============================================================================

#include "agent/app/lab/Desk.hpp"
#include "agent/app/mind/Llm.hpp"
#include "agent/app/session/Journal.hpp"
#include "agent/app/tools/Rig.hpp"
#include "nlohmann/json.hpp"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <set>
#include <string>

namespace agent::app {

struct Budget {
  int steps = 0, minutes = 0; // 0 = 不限
  struct Left {
    std::string text; // 还剩 "3 步 · 12 分钟" (不限的项不写; 都不限 = 空)
    bool out = false; // 有一项用完
  };
  // 本段已走 d_steps 步 / d_secs 秒时还剩多少 (首条消息的预算 / 结果消息的余量 / 用完即停 同一处算)
  Left left(int d_steps, double d_secs) const {
    Left l;
    const auto item = [&](int cap, double used, const char *unit) {
      if (cap <= 0)
        return;
      l.out = l.out || used >= cap;
      l.text += (l.text.empty() ? "" : " · ") + std::to_string(std::max(0, static_cast<int>(cap - used))) + unit;
    };
    item(steps, d_steps, " 步");
    item(minutes, d_secs / 60.0, " 分钟");
    return l;
  }
  bool operator==(const Budget &) const = default;
};

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Budget, steps, minutes)

// ---- 会话台面与主循环 (Mine : Rig) ----
class Mine : public Rig {
public:
  struct Setup {
    Scope sc;
    Gate gate;
    bool ask = true;
    bool test = false;
    bool remote = false; // 由外部 agent 经 MCP 驱动 (无内置模型)
    std::string remark;
  };
  struct Leg {
    llm::Opt llm;
    bool gpu = false;
    Budget budget;
  };
  enum class Phase : uint8_t { None,
                               Prep, // 发消息 / 执行调用前把统计不在当前评估期上的已试候选重算 (Rig::refresh)
                               Think,
                               Act,
                               Choose,
                               Pause };
  struct Loss {
    int steps = 0, files = 0, notes = 0;
  };

  Chat chat;   // 内置大模型的大脑
  Inbox inbox; // 外部 agent 的大脑 (Remote 取信 letter / 交回复 reply)
  Setup setup;
  Leg leg;
  std::shared_ptr<const std::string> system; // 系统提示 (会话内不变; 与 Chat 请求共享)
  Journal log;
  std::string memo;
  std::string reason, report; // 停下原因 (非空 = 停着; 在跑时恒空) / 停下报告

  std::string try_open(const state::SharedData &data, Setup s, Leg l); // 校验作用域 / 数据就绪 / 开放叶与算子后开会话 (停着的先关闭); 失败返回原因且不动现状
  bool load(const state::SharedData &data, const disk::Key &key);      // 存档读不回 (整个会话目录已删) → false, 不动现状
  void resume(const state::SharedData &data, Leg l);
  void answer(); // 交 ask_human 的答案
  void cancel();
  void close();
  void queue(std::string m);
  std::string unqueue();
  void save();
  void update();

  Loss loss(int k) const;
  void rewind(int k);

  Phase phase() const;
  int sent() const;          // 已发出的步数
  Budget::Left left() const; // 本段预算还剩多少 (本段 = 开会话 / 继续起)
  bool live() const { return held_ && reason.empty(); }
  bool held() const { return held_; }
  bool idle() const { return !chat.busy() && !lab.busy(); } // 两个 worker 都收了尾 (信箱没有线程)
  bool remote() const { return held() && setup.remote; }    // 会话由外部 agent 驱动
  std::string brain() const;                                // 大脑一句: 后端 / 模型, 或外部 agent
  std::string hint() const;

private:
  void attach(const state::SharedData &data);
  void depart();
  void advance();
  void post(std::string user);
  void send();
  void got(llm::Reply r);
  void drop(std::string why, llm::Reply r = {});
  void mark(Beat k, std::string line, llm::Reply r = {});
  void pause(std::string why);
  void halt(std::string why);
  void take(Leg l);

  void heard(Chat::Tick t);
  std::string opening() const; // 首条消息 (开工 / 自检)
  Seat seat_of();
  bool fresh();
  // 本会话的大脑 (唯一按大脑分叉处): f(Chat&) / f(Inbox&) 同形
  template <class F>
  decltype(auto) mind(F &&f) {
    return setup.remote ? f(inbox) : f(chat);
  }

  std::set<std::string> staged_from(int k) const;
  void discard(int k);
  void cut(int k, std::string why);
  void unsend();

  bool held_ = false;
  int told_ = -1; // 大脑连着收到的末步 (-1 = 没连着: 开 / 载入 / 回退 / 作废回复后)
  struct From {
    int step = 0; // 已发出的步数
    double t = 0.0;
  } from_;
};

} // namespace agent::app
