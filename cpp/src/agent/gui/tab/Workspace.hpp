#pragma once

#include "agent/app/Mine.hpp"
#include "agent/app/Output.hpp"
#include "agent/app/Prompt.hpp"
#include "agent/app/Remote.hpp"
#include "agent/engine/base/Config.hpp"
#include "agent/engine/mind/Mind.hpp"

#include <atomic>
#include <future>
#include <memory>
#include <optional>
#include <string>

namespace agent::gui {

using Phase = app::Mine::Phase;
using agent::llm::Backend;

inline bool has_key(Backend b) { return !agent::llm::key(b).empty(); }

// Mine / Tools / Config 页的选项 (ui.json 读写同一份字段清单), 字段序 = Config 页序:
//   作用域 (Mine 与 Tools 页共用, 含开放的叶 / 算子)
//   每段 (Mine::Leg, 下次 新建 / 继续 生效): 后端 / 连接 / 模型 / 评估后端 / 预算
//   每会话 (Mine::Setup, 下次开会话生效: 新建 或外部 agent 的 open): 入库门槛 / 可否提问
//   Config 页在看的模板
struct AgentOptions {
  agent::Scope sc;
  Backend backend = Backend::Zhipu;
  std::string model;                     // 该后端嗅探表里的 id; 空 = 还没嗅探到
  agent::Per<Backend, bool> via_proxy{}; // 每后端直连 (缺省) / 代理, 代理地址共用
  std::string proxy_host = agent::kProxyHost;
  int proxy_port = agent::kProxyPort;
  bool gpu = true; // 偏好; 本机无 GPU 恒 CPU (use_gpu)
  app::Budget budget;
  agent::Gate gate;
  bool ask = true;                    // agent 可用 ask_human 向人提问
  app::Msg prompt = app::Msg::System; // Config 页在看的模板
  bool operator==(const AgentOptions &) const = default;
};

inline agent::llm::Net net_of(const AgentOptions &o, Backend b) { return {o.via_proxy[b], o.proxy_host, o.proxy_port}; }
inline app::Mine::Setup setup_of(const AgentOptions &o) { return {.sc = o.sc, .gate = o.gate, .ask = o.ask}; }
inline app::Mine::Leg leg_of(const AgentOptions &o, bool gpu) { return {.llm = {o.backend, net_of(o, o.backend), o.model}, .gpu = gpu, .budget = o.budget}; }

// 模型嗅探: 每后端一个后台 llm::models (按该后端当前连接方式); cancel 须声明在 jobs 前 (future 析构 join 时它还活着)
struct Sniffer {
  std::atomic<bool> cancel{false};
  agent::Per<Backend, std::future<agent::llm::Models>> jobs;
  agent::Per<Backend, agent::llm::Models> got;

  bool busy(Backend b) const { return jobs[b].valid(); }
  bool any() const;
  void start(Backend b, const agent::llm::Net &net);
  bool poll(Backend b);
  void quit();
};

struct Workspace {
  std::unique_ptr<app::Mine> mine;     // 首帧建 (destroy 释放: 对话线程 / 评估 worker 与常驻块)
  std::unique_ptr<app::Output> output; // Mine 页 样例 按钮的输出样例 (首次按下建)
  std::unique_ptr<app::Remote> remote; // 首帧建即监听: 外部 agent 经 MCP 当会话 mine 的大脑
  AgentOptions opt;
  std::optional<AgentOptions> opt_saved; // 上次落盘的选项; operator== 判变, 改了才序列化写盘
  Sniffer sniff;
};

// ---- 嗅探 / 评估后端 / 工作台 (Workspace.cpp) ----
std::string first_model(const Workspace &s, Backend b);
void sniff(Workspace &s, Backend b);
void poll_sniff(Workspace &s);
bool model_ok(const Workspace &s);
bool use_gpu(const Workspace &s);
bool tools_busy(const Workspace &s, bool running);

} // namespace agent::gui
