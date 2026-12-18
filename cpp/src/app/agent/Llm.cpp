#include "app/agent/Llm.hpp"
#include "disk/Json.hpp"
#include "app/agent/Text.hpp"
#include "base/Http.hpp"
#include "base/NetLog.hpp"
#include "nlohmann/json.hpp"

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <map>
#include <mutex>
#include <string_view>
#include <thread>
#include <utility>

extern char **environ;

namespace agent::app::llm {

namespace http = base::http;
using json = nlohmann::json;
using Clock = std::chrono::steady_clock;

namespace {

bool valid(const Net &n) { return !n.proxy || (!n.host.empty() && n.port > 0 && n.port < 65536); }

// 一次请求一条 HTTPS 连接 (Bearer key; 经代理 = CONNECT 隧道)
http::Res request(Backend b, const Net &net, http::Verb verb, const std::string &target, const std::string &body, http::Headers hdrs, const http::Sink &sink,
                  const std::atomic<bool> *cancel, int timeout = kReadTimeoutSeconds) {
  const char *host = def(b).host;
  assert(host && "子进程后端不走 HTTPS");
  hdrs.emplace_back("Authorization", "Bearer " + key(b));
  const std::optional<http::Proxy> via = net.proxy ? std::optional(http::Proxy{net.host, net.port, {}}) : std::nullopt;
  return http::Conn(host, true, cancel).send({.method = verb, .target = target, .body = body, .headers = std::move(hdrs), .timeout = timeout}, via, sink);
}

// SSE 切帧: 空行收一帧 (event / data 多行以 \n 连 / id); 注释行 (':' 开头) 丢
struct Sse {
  std::string buf, event, data, id;
  template <class F>
  bool feed(std::string_view s, F &&f) {
    buf.append(s);
    size_t at = 0, nl;
    bool go = true;
    while (go && (nl = buf.find('\n', at)) != std::string::npos) {
      std::string_view line(buf.data() + at, nl - at);
      at = nl + 1;
      if (!line.empty() && line.back() == '\r')
        line.remove_suffix(1);
      if (line.empty())
        go = flush(f);
      else
        take(line);
    }
    buf.erase(0, at);
    return go;
  }

private:
  template <class F>
  bool flush(F &f) {
    const bool go = (event.empty() && data.empty()) || f(event, data, id);
    event.clear(), data.clear(), id.clear();
    return go;
  }
  void take(std::string_view line) {
    if (line.front() == ':')
      return;
    const size_t c = line.find(':');
    const std::string_view field = line.substr(0, c);
    std::string_view value = c == std::string_view::npos ? std::string_view() : line.substr(c + 1);
    if (!value.empty() && value.front() == ' ')
      value.remove_prefix(1);
    if (field == "event")
      event = value;
    else if (field == "data")
      data += (data.empty() ? "" : "\n") + std::string(value);
    else if (field == "id")
      id = value;
  }
};

enum class Resend : uint8_t { Any,
                              Unsent };
std::string never(const http::Res &) { return {}; }

template <class Send, class Again>
http::Res retried(const char *what, Resend rs, const std::atomic<bool> &cancel, Send &&send, Again &&again) {
  for (int attempt = 0;; ++attempt) {
    http::Res r = send(attempt);
    if (r.err == http::Err::Cancel || (r.err == http::Err::Lost && rs == Resend::Unsent))
      return r;
    const std::string why = r.ok() ? again(r) : r.why;
    if (r.ok() && why.empty())
      return r;
    if (!http::pause("agent", what, why, attempt, kRetryIntervalSeconds, &cancel))
      return {.err = http::Err::Cancel};
  }
}

void put(Reply &r, const Delta &on_delta, ChatStep part, std::string_view chunk) {
  if (chunk.empty())
    return;
  (part == ChatStep::Write ? r.text : r.thinking).append(chunk);
  on_delta(part, chunk);
}

json parse_json(std::string_view s) {
  json j = json::parse(s, nullptr, false);
  assert(!j.is_discarded() && "响应不是合法 JSON");
  return j;
}

std::string str_of(const json &j, const char *k) { return j.contains(k) && j[k].is_string() ? j[k].get<std::string>() : std::string(); }

// 检查响应状态码; 非 2xx 或传输错 → 格式化原因写进 why, 返回 false
bool check_2xx(const char *what, const http::Res &r, std::string &why) {
  if (!r.ok()) {
    why = "网络: " + r.why;
    return false;
  }
  if (r.status / 100 == 2)
    return true;
  std::string d = "HTTP " + std::to_string(r.status);
  const json j = json::parse(r.body, nullptr, false);
  if (!j.is_discarded() && j.is_object() && j.contains("error") && j["error"].is_object()) {
    const json &e = j["error"];
    if (e.contains("code"))
      d += " " + (e["code"].is_string() ? e["code"].get<std::string>() : e["code"].dump());
    if (const std::string m = str_of(e, "message"); !m.empty())
      d += ": " + m;
  } else if (const std::string &s = r.body.empty() ? r.why : r.body; !s.empty()) { // 代理拒绝隧道: 无正文, 原因在 why
    d += ": " + base::netlog::clip(s);
  }
  base::netlog::fail("agent", what, d);
  why = std::string(what) + ": " + d;
  return false;
}

Reply fail_reply(const http::Res &r, const std::string &why) {
  return r.err == http::Err::Cancel ? Reply{.end = End::Cancelled} : Reply{.end = End::Error, .error = why};
}

// 有状态后端 (Cursor / Devin) 新开一段对话时灌的整份 prompt: system + Flat(Turns)
std::string agent_prompt(std::string_view system, const Turns &t) { return (system.empty() ? std::string() : std::string(system) + "\n\n---\n\n") + Flat(t); }

struct Acp;

} // namespace

// 有状态后端的那段对话: 开它时的选项 + Cursor 的 agent / Devin 的子进程与会话 (空 = 没有)
struct Link::Impl {
  Options opt;
  std::string agent;
  std::unique_ptr<Acp> acp;
  std::string session;
  ~Impl();
};

namespace {

// ---- Zhipu 驱动 ----
std::string zhipu_busy(const http::Res &r) {
  if (r.status != 429)
    return {};
  const json j = json::parse(r.body, nullptr, false);
  if (j.is_discarded() || !j.contains("error"))
    return {};
  const std::string code = j["error"].value("code", "");
  return code == "1302" || code == "1305" ? "限流 " + r.body : std::string();
}

std::vector<Model> zhipu_models(const json &j) {
  assert(j.contains("data"));
  std::vector<std::pair<int64_t, std::string>> v;
  for (const json &m : j["data"])
    v.emplace_back(m.value("created", int64_t{0}), str_of(m, "id"));
  std::stable_sort(v.begin(), v.end(), [](const auto &x, const auto &y) { return x.first > y.first; });
  std::vector<Model> out;
  for (auto &[t, id] : v)
    out.push_back({id, id});
  return out;
}

Reply zhipu_send(Link::Impl &, const Options &o, std::string_view system, const Turns &t, bool, const Delta &on_delta, const std::atomic<bool> &cancel) {
  json msgs = json::array();
  if (!system.empty())
    msgs.push_back({{"role", "system"}, {"content", system}});
  for (const Turn &x : t)
    msgs.push_back({{"role", x.user ? "user" : "assistant"}, {"content", x.text}});
  json body;
  body["model"] = o.model;
  body["messages"] = std::move(msgs);
  body["stream"] = true;
  body["response_format"] = {{"type", "json_object"}};
  body["thinking"] = {{"type", "enabled"}};
  body["reasoning_effort"] = kZhipuEffort;
  const std::string payload = body.dump();

  Reply r;
  std::string finish;
  const auto on_event = [&](const std::string &, const std::string &data, const std::string &) {
    if (data == "[DONE]")
      return false;
    const json j = parse_json(data);
    if (j.contains("usage") && j["usage"].is_object()) {
      const json &u = j["usage"];
      r.usage.prompt = u.value("prompt_tokens", 0);
      r.usage.completion = u.value("completion_tokens", 0);
      if (u.contains("prompt_tokens_details") && u["prompt_tokens_details"].is_object())
        r.usage.cached = u["prompt_tokens_details"].value("cached_tokens", 0);
    }
    if (!j.contains("choices") || j["choices"].empty())
      return true;
    const json &c0 = j["choices"][0];
    if (c0.contains("delta") && c0["delta"].is_object()) {
      put(r, on_delta, ChatStep::Think, str_of(c0["delta"], "reasoning_content"));
      put(r, on_delta, ChatStep::Write, str_of(c0["delta"], "content"));
    }
    if (const std::string f = str_of(c0, "finish_reason"); !f.empty())
      finish = f;
    return true;
  };
  const http::Res resp = retried(
      "zhipu", Resend::Any, cancel,
      [&](int attempt) {
        if (attempt > 0)
          on_delta(ChatStep::Restart, {});
        r = Reply{}, finish.clear();
        Sse sse;
        return request(Backend::Zhipu, o.net, http::Verb::Post, kZhipuChat, payload, {{"Accept", "text/event-stream"}}, [&](std::string_view chunk) { return sse.feed(chunk, on_event); }, &cancel);
      },
      zhipu_busy);
  std::string why;
  if (!check_2xx("zhipu", resp, why))
    return fail_reply(resp, why);
  if (finish.empty())
    return {.end = End::Error, .error = "智谱流结束却没有 finish_reason"};
  r.end = finish == "stop" ? End::Ok : End::Cut;
  if (!r.ok())
    r.error = finish;
  return r;
}

// ---- Cursor 驱动 ----
std::vector<Model> cursor_models(const json &j) {
  assert(j.contains("items"));
  std::vector<Model> out;
  for (const json &m : j["items"]) {
    const std::string id = str_of(m, "id");
    out.push_back({id, m.value("displayName", id)});
  }
  return out;
}

// 连着 = 同一个 agent 追加一个 run (只发本条); 否则新建 agent 灌整份. 没收成即弃这个 agent (下次新开)
Reply cursor_send(Link::Impl &l, const Options &o, std::string_view system, const Turns &t, bool fresh, const Delta &on_delta, const std::atomic<bool> &cancel) {
  const bool cont = !fresh && !l.agent.empty() && l.opt == o;
  json body;
  body["prompt"]["text"] = cont ? t.back().text : agent_prompt(system, t);
  if (!cont && o.model != "default")
    body["model"]["id"] = o.model;
  const std::string payload = body.dump(), held = std::exchange(l.agent, {}), target = cont ? "/v1/agents/" + held + "/runs" : std::string("/v1/agents");
  const http::Res made = retried(
      "cursor", Resend::Unsent, cancel, [&](int) { return request(Backend::Cursor, o.net, http::Verb::Post, target, payload, {}, {}, &cancel); }, never);
  std::string why;
  if (!check_2xx("cursor", made, why))
    return fail_reply(made, why);
  const json j = parse_json(made.body);
  assert(j.contains("run") && (cont || j.contains("agent")));
  const std::string agent = cont ? held : str_of(j["agent"], "id"), run_id = str_of(j["run"], "id");
  assert(!agent.empty() && !run_id.empty());
  const std::string run = "/v1/agents/" + agent + "/runs/" + run_id;

  Reply r;
  std::string last_id, status, error;
  bool done = false;
  const auto on_event = [&](const std::string &ev, const std::string &data, const std::string &id) {
    if (!id.empty())
      last_id = id;
    if (ev == "assistant" || ev == "thinking") {
      put(r, on_delta, ev == "assistant" ? ChatStep::Write : ChatStep::Think, str_of(parse_json(data), "text"));
    } else if (ev == "result") {
      const json x = parse_json(data);
      status = str_of(x, "status");
      if (const std::string txt = str_of(x, "text"); !txt.empty())
        r.text = txt;
    } else if (ev == "error") {
      const json x = json::parse(data, nullptr, false);
      error = x.is_object() ? str_of(x, "code") + ": " + str_of(x, "message") : base::netlog::clip(data);
      base::netlog::fail("agent", "cursor stream", error);
    } else if (ev == "done") {
      done = true;
      return false;
    }
    return true;
  };
  const http::Res streamed = retried(
      "cursor stream", Resend::Any, cancel,
      [&](int) {
        http::Headers h{{"Accept", "text/event-stream"}};
        if (!last_id.empty())
          h.emplace_back("Last-Event-ID", last_id);
        Sse sse;
        return request(Backend::Cursor, o.net, http::Verb::Get, run + "/stream", "", std::move(h), [&](std::string_view chunk) { return sse.feed(chunk, on_event); }, &cancel);
      },
      [&](const http::Res &x) { return x.status / 100 == 2 && !done && status.empty() && error.empty() ? std::string("流提前断开") : std::string(); });
  if (streamed.err == http::Err::Cancel) {
    const http::Res x = request(Backend::Cursor, o.net, http::Verb::Post, run + "/cancel", "", {}, {}, nullptr, kCancelTimeoutSeconds);
    if (x.status != 409) {
      std::string ignore;
      check_2xx("cursor cancel", x, ignore);
    }
    r.end = End::Cancelled;
    return r;
  }
  if (!check_2xx("cursor stream", streamed, why))
    return fail_reply(streamed, why);
  if (!error.empty()) {
    r.end = End::Error, r.error = error;
    return r;
  }
  if (status.empty())
    return {.end = End::Error, .error = "Cursor 流结束却没有 result"};
  r.end = status == "FINISHED" ? End::Ok : End::Cut;
  if (!r.ok())
    r.error = status;
  else
    l.agent = agent, l.opt = o;
  return r;
}

// ---- Devin 驱动 ----
// 一段对话一个本机 devin acp 子进程: socketpair 当 stdin / stdout (写带 MSG_NOSIGNAL, 子进程先退也不吃 SIGPIPE), 逐行 JSON-RPC
struct Rpc {
  End end = End::Ok; // Ok / Error / Cancelled
  json result;
  std::string why;
  bool ok() const { return end == End::Ok; }
};

bool proxy_var(std::string_view e) {
  static constexpr std::string_view ks[] = {"http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"};
  return std::find(std::begin(ks), std::end(ks), e.substr(0, e.find('='))) != std::end(ks);
}

// 工作区: 仓库外的空目录; 项目配置关掉外部规则 / 技能 / MCP 的导入
std::string devin_home() {
  const std::filesystem::path d = std::filesystem::temp_directory_path() / "stk-devin";
  json c;
  for (const char *k : {"agents_standard", "cursor", "windsurf", "claude", "copilot", "codex", "kiro", "opencode", "zed"})
    c["read_config_from"][k] = false;
  text::write_file(d / ".devin" / "config.json", c.dump(2) + "\n");
  return d.string();
}

struct Acp {
  const std::atomic<bool> *cancel; // 当前请求的取消旗 (跨请求留着的子进程每次换上; 空 = 弃置即杀)
  const std::string cwd = devin_home();
  pid_t pid = -1;
  int fd = -1, next = 0;
  std::string buf, dead;                       // dead 非空 = 子进程没起来 / 已退
  std::function<void(const json &)> on_update; // session/update 的 update

  // 代理按 net 定: 先抹掉继承来的代理环境变量, 走代理再设上
  Acp(const Net &net, const std::atomic<bool> &cancel) : cancel(&cancel) {
    int sp[2];
    [[maybe_unused]] const int made = ::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sp);
    assert(made == 0);
    std::vector<std::string> env;
    for (char **e = environ; *e; ++e)
      if (!proxy_var(*e))
        env.emplace_back(*e);
    if (net.proxy)
      for (const char *k : {"HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY"})
        env.push_back(std::string(k) + "=http://" + net.host + ":" + std::to_string(net.port));
    std::vector<char *> envp;
    for (std::string &e : env)
      envp.push_back(e.data());
    envp.push_back(nullptr);
    char *argv[] = {const_cast<char *>(kDevinExe), const_cast<char *>("acp"), nullptr};
    posix_spawn_file_actions_t fa;
    posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_adddup2(&fa, sp[1], 0);
    posix_spawn_file_actions_adddup2(&fa, sp[1], 1);
    posix_spawn_file_actions_addopen(&fa, 2, "/dev/null", O_WRONLY, 0);
    posix_spawn_file_actions_addchdir_np(&fa, cwd.c_str());
    const int rc = ::posix_spawnp(&pid, kDevinExe, &fa, nullptr, argv, envp.data());
    posix_spawn_file_actions_destroy(&fa);
    ::close(sp[1]);
    fd = sp[0];
    if (rc != 0)
      pid = -1, dead = std::string("起不来 ") + kDevinExe + ": " + std::strerror(rc);
  }
  // 关 stdin 即让 devin 自行退出; 取消或弃置即杀, 否则限时不退再杀
  ~Acp() {
    ::close(fd);
    if (pid < 0)
      return;
    const Clock::time_point end = Clock::now() + std::chrono::seconds(kCancelTimeoutSeconds);
    while (::waitpid(pid, nullptr, WNOHANG) == 0) {
      if (!cancel || cancel->load(std::memory_order_relaxed) || Clock::now() > end) {
        ::kill(pid, SIGKILL);
        ::waitpid(pid, nullptr, 0);
        return;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
  }

  void push(const json &j) {
    const std::string s = j.dump() + "\n";
    for (size_t at = 0; at < s.size() && dead.empty();)
      if (const ssize_t k = ::send(fd, s.data() + at, s.size() - at, MSG_NOSIGNAL); k > 0)
        at += static_cast<size_t>(k);
      else if (errno != EINTR)
        dead = "devin acp 已退出";
  }

  // 下一条消息 (每 http::kTickMs 看一次取消旗): 静默超 timeout 秒 / 子进程退出 → Error, 取消 → Cancelled
  End pull(json &m, int timeout, std::string &why) {
    for (Clock::time_point last = Clock::now();;) {
      if (const size_t nl = buf.find('\n'); nl != std::string::npos) {
        const std::string line = buf.substr(0, nl);
        buf.erase(0, nl + 1);
        if (line.find_first_not_of(" \t\r") == std::string::npos)
          continue;
        m = parse_json(line);
        return End::Ok;
      }
      if (cancel->load(std::memory_order_relaxed))
        return End::Cancelled;
      if (!dead.empty()) {
        why = dead;
        return End::Error;
      }
      pollfd p{fd, POLLIN, 0};
      if (::poll(&p, 1, http::kTickMs) <= 0) {
        if (Clock::now() - last > std::chrono::seconds(timeout)) {
          why = "devin acp 静默超过 " + std::to_string(timeout) + " 秒";
          return End::Error;
        }
        continue;
      }
      char b[65536];
      if (const ssize_t k = ::recv(fd, b, sizeof b, 0); k > 0)
        buf.append(b, static_cast<size_t>(k)), last = Clock::now();
      else if (k == 0 || errno != EINTR)
        dead = "devin acp 意外退出";
    }
  }

  // agent 发来的: 通知只认 session/update; 请求一律回 —— 工具权限拒 (无拒项则取消), 其余 (没声明的 fs / terminal 能力) 不支持
  void serve(const json &m) {
    const std::string method = str_of(m, "method");
    if (!m.contains("id")) {
      if (method == "session/update" && on_update)
        on_update(m["params"]["update"]);
      return;
    }
    json reply = {{"jsonrpc", "2.0"}, {"id", m["id"]}};
    if (method == "session/request_permission") {
      json outcome = {{"outcome", "cancelled"}};
      for (const json &o : m["params"]["options"])
        if (str_of(o, "kind").starts_with("reject")) {
          outcome = {{"outcome", "selected"}, {"optionId", o["optionId"]}};
          break;
        }
      reply["result"] = {{"outcome", std::move(outcome)}};
    } else {
      reply["error"] = {{"code", -32601}, {"message", "method not found"}};
    }
    push(reply);
  }

  Rpc call(const char *method, json params, int timeout = kReadTimeoutSeconds) {
    const int id = next++;
    push({{"jsonrpc", "2.0"}, {"id", id}, {"method", method}, {"params", std::move(params)}});
    Rpc r;
    for (json m; (r.end = pull(m, timeout, r.why)) == End::Ok;) {
      if (m.contains("method")) {
        serve(m);
      } else if (m.contains("id") && m["id"] == id) {
        if (!m.contains("error")) {
          r.result = std::move(m["result"]);
          return r;
        }
        const std::string what = std::string("devin ") + method, msg = str_of(m["error"], "message");
        base::netlog::fail("agent", what, msg);
        return {.end = End::Error, .why = what + ": " + msg};
      }
    }
    return r;
  }

  // initialize → authenticate (key 经 stdin 交, 不上命令行 / 环境) → session/new; 成 = session/new 的 result
  Rpc open() {
    Rpc r = call("initialize", {{"protocolVersion", 1}, {"clientCapabilities", json::object()}});
    if (!r.ok())
      return r;
    assert(r.result.contains("authMethods") && !r.result["authMethods"].empty());
    r = call("authenticate", {{"methodId", r.result["authMethods"][0]["id"]}, {"_meta", {{"api_key", key(Backend::Devin)}}}});
    if (!r.ok())
      return r;
    return call("session/new", {{"cwd", cwd}, {"mcpServers", json::array()}});
  }
  // 删掉会话 (devin 会把会话落本机), 限时
  void drop(const std::string &session) { call("session/delete", {{"sessionId", session}}, kCancelTimeoutSeconds); }
};

// session/new 给的模型项: configOptions 里 category = model 的那项
const json &model_option(const json &session) {
  assert(session.contains("configOptions"));
  const json &cs = session["configOptions"];
  const auto it = std::find_if(cs.begin(), cs.end(), [](const json &c) { return str_of(c, "category") == "model"; });
  assert(it != cs.end() && "devin session/new 没给模型项");
  return *it;
}

// 模型表 = 模型项的选项 (可分组, 摊平; 当前默认排首)
Models devin_models(const Net &net, const std::atomic<bool> &cancel) {
  Acp a(net, cancel);
  const Rpc s = a.open();
  if (s.end == End::Cancelled)
    return {};
  if (!s.ok())
    return {.error = s.why};
  const json &m = model_option(s.result);
  Models out;
  const auto add = [&](const json &o) { out.list.push_back({str_of(o, "value"), o.value("name", str_of(o, "value"))}); };
  for (const json &o : m["options"]) {
    if (!o.contains("group")) {
      add(o);
      continue;
    }
    for (const json &x : o["options"])
      add(x);
  }
  std::stable_partition(out.list.begin(), out.list.end(), [cur = str_of(m, "currentValue")](const Model &x) { return x.id == cur; });
  a.drop(str_of(s.result, "sessionId"));
  return out;
}

// 新开: 换下旧会话 (删掉) → 起子进程开会话、选模型; 连着: 同一会话接着 prompt (只发本条). 没收成即弃 (下次新开)
Rpc devin_open(Link::Impl &l, const Options &o, const std::atomic<bool> &cancel) {
  if (l.acp) {
    l.acp->cancel = &cancel;
    if (l.acp->dead.empty())
      l.acp->drop(l.session);
    l.acp.reset();
  }
  l.acp = std::make_unique<Acp>(o.net, cancel), l.opt = o;
  Rpc s = l.acp->open();
  if (!s.ok())
    return s;
  l.session = str_of(s.result, "sessionId");
  assert(!l.session.empty());
  if (const json &m = model_option(s.result); str_of(m, "currentValue") != o.model)
    return l.acp->call("session/set_config_option", {{"sessionId", l.session}, {"configId", m["id"]}, {"value", o.model}});
  return s;
}

Reply devin_send(Link::Impl &l, const Options &o, std::string_view system, const Turns &t, bool fresh, const Delta &on_delta, const std::atomic<bool> &cancel) {
  const bool cont = !fresh && l.acp && l.acp->dead.empty() && l.opt == o;
  if (!cont)
    if (const Rpc s = devin_open(l, o, cancel); !s.ok()) {
      l.acp.reset();
      return {.end = s.end, .error = s.why};
    }
  Acp &a = *l.acp;
  a.cancel = &cancel;
  Reply r;
  // 正文 = 末一段话: 调工具前说的话归入思考 (只改收成的 Reply, 在收的样子不回改)
  a.on_update = [&](const json &u) {
    const std::string kind = str_of(u, "sessionUpdate");
    if (kind == "agent_message_chunk" || kind == "agent_thought_chunk") {
      put(r, on_delta, kind == "agent_message_chunk" ? ChatStep::Write : ChatStep::Think, str_of(u.value("content", json::object()), "text"));
    } else if (kind == "tool_call") {
      r.thinking += std::exchange(r.text, {});
      put(r, on_delta, ChatStep::Think, "\n[" + str_of(u, "title") + "]\n");
    }
  };
  json text = {{"type", "text"}, {"text", cont ? t.back().text : agent_prompt(system, t)}};
  const Rpc p = a.call("session/prompt", {{"sessionId", l.session}, {"prompt", json::array({std::move(text)})}});
  a.on_update = nullptr;
  const std::string stop = p.ok() ? str_of(p.result, "stopReason") : std::string();
  if (!p.ok())
    r.end = p.end, r.error = p.why;
  else
    r.end = stop == "end_turn" ? End::Ok : End::Cut;
  if (!r.ok()) {
    if (r.error.empty())
      r.error = stop;
    l.acp.reset();
  }
  return r;
}

} // namespace

Link::Impl::~Impl() {
  if (acp)
    acp->cancel = nullptr;
}

namespace {

// ---- 后端驱动表 (下标 = Backend, 与 kBackends 一一对应) ----
template <Backend B, std::vector<Model> (*Parse)(const json &)>
Models https_models(const Net &net, const std::atomic<bool> &cancel) {
  const char *target = def(B).models;
  const std::string what = std::string(def(B).id) + " models";
  const http::Res r = retried(what.c_str(), Resend::Any, cancel, [&](int) { return request(B, net, http::Verb::Get, target, "", {}, {}, &cancel); }, never);
  if (r.err == http::Err::Cancel)
    return {};
  Models out;
  if (check_2xx(target, r, out.error))
    out.list = Parse(parse_json(r.body));
  return out;
}

struct Driver {
  Models (*models)(const Net &, const std::atomic<bool> &);
  Reply (*send)(Link::Impl &, const Options &, std::string_view, const Turns &, bool, const Delta &, const std::atomic<bool> &);
};
constexpr Driver kDrivers[] = {
    {https_models<Backend::Zhipu, zhipu_models>, zhipu_send},
    {https_models<Backend::Cursor, cursor_models>, cursor_send},
    {devin_models, devin_send},
};
static_assert(std::size(kDrivers) == kNum<Backend>);

constexpr std::string_view kJsonOnly =
    "\n\n---\n\n# 输出格式\n每条回复只输出一个 JSON 对象 `{\"tool\": ..., \"args\": {...}}` (一个调用)，不要任何其他文字.\n";

} // namespace

const std::string &key(Backend b) {
  static const Per<Backend, std::string> keys = [] {
    using Keys = std::map<std::string, std::string>; // output/config/agent/keys.json = {后端 id: 密钥}; 无件即按占位生成一份
    if (!disk::exists(disk::AgentKeyFile)) {
      Keys f;
      for (const BackendDef &d : kBackends)
        f[d.id] = d.fake;
      disk::write_json(disk::AgentKeyFile, {}, f);
    }
    const Keys f = disk::read_json<Keys>(disk::AgentKeyFile);
    Per<Backend, std::string> k;
    for (const Backend x : kVals<Backend>)
      if (const auto it = f.find(def(x).id); it != f.end() && it->second != def(x).fake)
        k[x] = it->second;
    return k;
  }();
  return keys[b];
}

Models models(Backend b, const Net &net, const std::atomic<bool> &cancel) {
  const Driver &d = kDrivers[static_cast<size_t>(b)];
  assert(d.models && !key(b).empty() && valid(net));
  return d.models(net, cancel);
}

std::string Flat(const Turns &t) {
  assert(!t.empty() && t.front().user && t.back().user);
  if (t.size() == 1)
    return t.front().text;
  std::string s;
  for (size_t i = 0; i + 1 < t.size(); ++i)
    s += std::string(t[i].user ? "# 消息" : "# 你的回复") + "\n\n" + t[i].text + "\n\n";
  return s + "# 本条消息\n\n" + t.back().text;
}

Link::Link() : impl(std::make_unique<Impl>()) {}
Link::~Link() = default;

Reply send(Link &link, const Options &o, std::string_view system, const Turns &t, bool fresh, const Delta &on_delta, const std::atomic<bool> &cancel) {
  const Driver &d = kDrivers[static_cast<size_t>(o.backend)];
  assert(d.send && valid(o.net) && !key(o.backend).empty() && !o.model.empty());
  assert(!t.empty() && t.front().user && t.back().user);
  for (size_t i = 1; i < t.size(); ++i)
    assert(t[i].user != t[i - 1].user && "user / assistant 交替");
  const std::string sys = system.empty() ? std::string() : std::string(system) + std::string(kJsonOnly);
  const Clock::time_point t0 = Clock::now();
  Reply r = d.send(*link.impl, o, sys, t, fresh, on_delta, cancel);
  r.seconds = std::chrono::duration<double>(Clock::now() - t0).count();
  return r;
}

} // namespace agent::app::llm

namespace agent::app {

void ChatStream::reset() {
  std::lock_guard<std::mutex> lock(mu);
  now.reply = {}, ++now.gen;
}

Chat::Chat()
    : Async([link = std::make_shared<llm::Link>()](ChatReq &req, const Pipe &pipe) {
        assert(req.system);
        ChatStream &stream = pipe.face;
        const auto on_delta = [&](ChatStep part, std::string_view chunk) {
          bool first = true;
          if (part == ChatStep::Restart) {
            stream.reset();
          } else {
            std::lock_guard<std::mutex> lock(stream.mu);
            llm::Reply &r = stream.now.reply;
            std::string &to = part == ChatStep::Write ? r.text : r.thinking;
            first = to.empty() && r.text.empty();
            to.append(chunk);
          }
          if (first)
            pipe.step(part);
        };
        llm::Reply r = llm::send(*link, req.opt, *req.system, req.turns, req.fresh, on_delta, pipe.cancel);
        stream.reset();
        return r;
      }) {}

void Chat::live(ChatLive &dst) const {
  std::lock_guard<std::mutex> lock(face().mu);
  const ChatLive &src = face().now;
  if (dst.gen != src.gen) {
    dst = src;
    return;
  }
  dst.reply.text.append(src.reply.text, dst.reply.text.size());
  dst.reply.thinking.append(src.reply.thinking, dst.reply.thinking.size());
}

void Inbox::send(ChatReq req) {
  assert(!busy_ && "外部 agent 还没交上一条的调用");
  letter_ = req.fresh ? llm::Flat(req.turns) : req.turns.back().text;
  t0_ = std::chrono::steady_clock::now();
  tick_.reset();
  busy_ = true;
}

std::optional<Inbox::Tick> Inbox::poll() { return std::exchange(tick_, std::nullopt); }

void Inbox::cancel() {
  busy_ = false;
  tick_.reset();
}

const std::string &Inbox::letter() const {
  assert(busy_);
  return letter_;
}

void Inbox::reply(std::string call) {
  assert(busy_);
  const double s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0_).count();
  tick_ = Tick{ChatStep::End, {.text = std::move(call), .end = llm::End::Ok, .seconds = s}};
  busy_ = false;
}

} // namespace agent::app
