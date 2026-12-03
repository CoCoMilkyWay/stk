#pragma once

// =============================================================================
// Llm — 左翼 · 大模型传输与异步对话管道 Chat (纯传输, 不知因子)
// =============================================================================
//   三后端由驱动表 kDrivers 分派, 同一签名 models(net, cancel) / send(link, opt, system, turns, fresh, on_delta, cancel):
//     Zhipu   无状态: chat/completions 每次带 system + 全部 Turns 作 messages (只追加, 前缀命中平台缓存); stream=true, JSON 模式 + 思考
//     Cursor  有状态: Cloud Agents API 一段对话一个无仓库 agent: 新开 = POST /v1/agents (prompt = system + Flat(Turns)), 其后 POST /v1/agents/{id}/runs 只发本条;
//             SSE 流支持断线按 Last-Event-ID 续传
//     Devin   有状态: 本机 devin acp 子进程一段对话一个会话: 新开 = authenticate (key) → session/new → 选模型 → session/prompt (同 Cursor), 其后 session/prompt 只发本条;
//             思考 / 正文分片流式, 工具权限一律拒; 换会话时删旧会话
//   Link = 有状态后端的那段对话 (只在 Chat 的 worker 上用): fresh (调用方说大脑没连着收到上一步) / 没有 / 换了后端或模型 / 上次失败或取消 → 新开一段并灌整份 Turns
//   HTTPS: asio ssl::stream (OpenSSL) + beast http, 全程 error_code 返回值流转, 零异常控制流
//   大脑两形, 接口逐字同形 (send(ChatReq) / poll → Tick / busy / cancel), 会话只在发出时按大脑选其一:
//     Chat   内置大模型: Async<ChatReq, ChatStep, Reply> + 流面 (live 看在收的流), 与右翼 Lab (Async + 进度面) 同构
//     Inbox  外部 agent (经 MCP, gui/task_agent/Remote.hpp): GUI 线程内的信箱, 发出 = 存下交给它的本条 (letter), 它交来的调用 = 一条 End
// =============================================================================

#include "gui/task_agent/Async.hpp"
#include "gui/task_agent/Config.hpp"
#include "gui/task_agent/Enum.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace GUI::Agent::llm {

enum class Backend : uint8_t { Zhipu,
                               Cursor,
                               Devin }; // 下标 = kBackends
AGENT_ROWS(Backend, kBackends, Devin);

// 该后端的 key (首次调用读 output/config/agent/keys.json); 空 = 未填
const std::string &key(Backend b);

struct Net {
  bool proxy = false; // false = 直连
  std::string host;   // HTTP 代理 (proxy 时)
  int port = 0;
  bool operator==(const Net &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Net, proxy, host, port)

struct Model {
  std::string id, name; // name = 显示名 (Zhipu 不给, = id)
};
struct Models {
  std::vector<Model> list;
  std::string error; // 非空 = 嗅探失败的原因
};
Models models(Backend b, const Net &net, const std::atomic<bool> &cancel);

struct Options {
  Backend backend = Backend::Zhipu;
  Net net;
  std::string model;
  bool operator==(const Options &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Options, backend, net, model)

// 一次请求的对话 (system 之外): user / assistant 按序交替, 首末都是 user
struct Turn {
  bool user;
  std::string text;
};
using Turns = std::vector<Turn>;
std::string Flat(const Turns &t);

struct Usage {
  int prompt = 0, cached = 0, completion = 0;
  Usage &operator+=(const Usage &o) {
    prompt += o.prompt, cached += o.cached, completion += o.completion;
    return *this;
  }
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Usage, prompt, cached, completion)

// 一条回复的结局: Ok 正常收尾 / Cut 平台截断或拒答 / Error 接口失败 / Cancelled 本地取消
enum class End : uint8_t { Ok,
                           Cut,
                           Error,
                           Cancelled };
struct EndDef {
  const char *id;
};
inline constexpr EndDef kEnds[] = {{"ok"}, {"cut"}, {"error"}, {"cancelled"}};
AGENT_ROWS(End, kEnds, Cancelled);

struct Reply {
  std::string text, thinking;
  End end = End::Error;
  std::string error;
  Usage usage;
  double seconds = 0.0;
  bool ok() const { return end == End::Ok; }
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Reply, text, thinking, end, error, usage, seconds)

enum class Part : uint8_t { Think,
                            Write,
                            Restart };
using Delta = std::function<void(Part part, std::string_view chunk)>;

// 有状态后端的那段对话 (见文件头); 析构即弃 (Devin 子进程即杀)
class Link {
public:
  Link();
  ~Link();
  Link(const Link &) = delete;
  Link &operator=(const Link &) = delete;
  struct Impl;
  std::unique_ptr<Impl> impl;
};

// 发一条 (阻塞到回复收齐): t = 完整对话 (首末都是 user); 连着的有状态对话只发 t 的末条
Reply send(Link &link, const Options &o, std::string_view system, const Turns &t, bool fresh, const Delta &on_delta, const std::atomic<bool> &cancel);

} // namespace GUI::Agent::llm

namespace GUI::Agent {

enum class ChatStep : uint8_t { Think,
                                Write,
                                Restart,
                                End };
static_assert(static_cast<int>(ChatStep::Think) == static_cast<int>(llm::Part::Think) && static_cast<int>(ChatStep::Write) == static_cast<int>(llm::Part::Write) &&
              static_cast<int>(ChatStep::Restart) == static_cast<int>(llm::Part::Restart));
struct ChatReq {
  llm::Options opt;
  std::shared_ptr<const std::string> system;
  llm::Turns turns;
  bool fresh = true; // 大脑没连着收到上一步: 新开一段对话
};
// 在收那条此刻的流 (界面镜像): gen 变 = 换了一条或重来 (整份重取), 否则只追加新增字节
struct ChatLive {
  uint64_t gen = 0;
  llm::Reply reply;
};

class Chat : public Async<ChatReq, ChatStep, llm::Reply> {
public:
  Chat();
  void live(ChatLive &dst) const; // 在收那条此刻的流 (worker 写的流面)

private:
  struct Stream;
  explicit Chat(std::shared_ptr<Stream> stream);
  std::shared_ptr<Stream> stream_;
};

class Inbox {
public:
  using Tick = Chat::Tick;
  void send(ChatReq req); // 存下交给它的本条: 新开一段 (fresh) = 完整上下文, 否则只本条
  std::optional<Tick> poll();
  bool busy() const { return busy_; }
  void cancel();

  const std::string &letter() const; // 在等它交调用: 交给它的本条
  void reply(std::string call);      // 它交来的调用 ({"tool", "args"} JSON 原文; 不合协议的也收)

private:
  std::string letter_;
  std::chrono::steady_clock::time_point t0_;
  std::optional<Tick> tick_;
  bool busy_ = false;
};

} // namespace GUI::Agent
