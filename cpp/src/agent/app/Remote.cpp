#include "agent/app/Remote.hpp"
#include "agent/app/Catalog.hpp"
#include "agent/app/Prompt.hpp"
#include "agent/engine/base/Config.hpp"
#include "agent/engine/base/Text.hpp"

#include "lib/disk/Json.hpp"
#include "nlohmann/json.hpp"

#include <boost/asio/error.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/address.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/socket_base.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <optional>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace agent::app {

namespace {

namespace beast = boost::beast;
namespace bh = boost::beast::http;
namespace asio = boost::asio;
using tcp = boost::asio::ip::tcp;
using json = nlohmann::ordered_json;
using Clock = std::chrono::steady_clock;

constexpr std::string_view kProtocols[] = {"2025-06-18", "2025-03-26", "2024-11-05"}; // 认的 MCP 版本 (首个 = 客户端要的不认时给的)

// 一个接口请求: 工具 (open / doc / run) + 参数; 答复由 GUI 线程给, 网络线程写出
struct Content {
  bool error = false;
  std::string text;
};
using Answer = std::function<void(Content)>;
struct Ask {
  std::string tool;
  json args;
  Answer answer;
};

using sv = std::string_view;

// 接口工具的参数表 (同研究工具的 ArgDef: 校验 args_of 与 inputSchema schema_of 同表出); 作用域不给 = 研究员在 GUI 里选的
constexpr ArgDef kOpenArgs[] = {
    {"pool", "池", Arg::Str, Unset{}, 0, 0, {}, "池名 (all 或子池)"},
    {"level", "层", Arg::Str, Unset{}, 0, 0, {}, "层: min / 5min / 15min / 30min / 60min / day"},
    {"hold", "持有期", Arg::Str, Unset{}, 0, 0, {}, "持有期: 30m / 60m / close / T+1 之一 (该层能用的; 只给 level 且原持有期在该层不可用 = 该层首个)"},
    {"years", "年数", Arg::Int, Unset{}, 1, 100, {}, "评估期年数"},
    {"lob", "lob", Arg::Bool, Unset{}, 0, 0, {}, "开放 lob 特征叶"},
    {"remark", "本会话要求", Arg::Str, sv{""}, 0, 0, {}, "本会话要求: 用户交代的原话 (只对这一段会话; 与系统提示的做法冲突处以它为准)"},
    {"test", "自检", Arg::Bool, false, 0, 0, {}, "自检会话: 把每个工具调一遍, 问题记 note.issue; 候选 / 日志 / 全局记录进 test 目录, 提交只查门槛"}};
constexpr ArgDef kRunArgs[] = {
    {"tool", "工具", Arg::Str, Unset{}, 0, 0, {}, "研究工具名 (不给 = 接上 / 续等 / 取状态); 工具名与参数见系统提示 (doc) 的研究工具表; 组工具 (find / doc / note) 写组名"},
    {"args", "参数", Arg::Obj, Unset{}, 0, 0, {}, "该工具的参数 (组工具另给子操作 op)"}};

// 接口工具表 (唯一真相, 下标 = Api): tools/list 与分派同表出; 研究工具只经 run 交, 工具名与参数表唯一以系统提示 (doc) 为准
enum class Api : uint8_t { Open,
                           Doc,
                           Run };
struct ApiDef {
  const char *id;
  const char *desc; // {{键}} 占位同研究工具说明 (tool_text)
  ArgDefs args;
};
constexpr ApiDef kApis[] = {
    {"open",
     "挖因子的入口, 先调它: 开新挖掘会话, 你当大脑 (同研究员在 GUI 里按 新建: 有会话在跑则退回, 停着的已存盘会话换下). "
     "作用域可给 pool / level / hold / years / lob (不给 = 研究员在 GUI 里选的), remark = 用户交代的本会话要求 (原话), test = 自检会话; "
     "门槛 / 提问 / 预算取研究员在 Config 页定的. 交回首条消息; 接着 doc 读系统提示, 此后照每条消息的下一步用 run 逐个交调用, 直到 finish 或会话停下. "
     "只经 open / doc / run 取信息与行动, 不读仓库源码与 output/ 下的数据. 接上已有外部会话用无参 run",
     kOpenArgs},
    {"doc", "本会话的系统提示: 角色与做法 / 评估口径 / 判优 / 研究循环 / 调用协议 / 研究工具表 (参数逐个) / 开放的特征叶 (按族) 与算子. open 后先读", {}},
    {"run",
     "给 tool (+ args) = 交一个研究工具调用; 都不给 (空参数 {}) = 接上已有外部会话 / 续等执行中的调用 / 取当前状态. "
     "后台执行中至多等 {{remote_wait}} 秒 (未完交回进度, 再调无参 run 续等); 做完即交回下一条消息 (常规为本条增量: 它的结果 + 下一步; 接上有历史的会话或研究员回退后自动给完整上下文); "
     "遇到 ask_human 或会话停下即刻交回状态 (finish 的结果随结束提示交回). 不合协议的调用不执行, 交回的下一条即重交要求 (记一步)",
     kRunArgs}};
AGENT_ROWS(Api, kApis, Run);

json tools_list() {
  json ts = json::array();
  for (const Api a : kVals<Api>)
    ts.push_back({{"name", def(a).id}, {"description", tool_text(def(a).desc)}, {"inputSchema", schema_of(def(a).args)}});
  return {{"tools", std::move(ts)}};
}

// instructions = 入口 remote/agent_mcp.md 原文 (每次现读: 改了即生效)
json initialize(const json &p) {
  const std::string want = p.is_object() && p.contains("protocolVersion") && p["protocolVersion"].is_string() ? p["protocolVersion"].get<std::string>() : std::string();
  json caps = json::object();
  caps["tools"] = {{"listChanged", false}};
  return {{"protocolVersion", std::ranges::contains(kProtocols, std::string_view(want)) ? want : std::string(kProtocols[0])},
          {"capabilities", std::move(caps)},
          {"serverInfo", {{"name", "stk-agent"}, {"version", "1"}}},
          {"instructions", load_text("app/remote/agent_mcp.md")}};
}

// 本机的 Origin (scheme://host[:port]): 127.0.0.1 / localhost / [::1]
bool local_origin(std::string_view o) {
  if (const size_t p = o.find("://"); p != std::string_view::npos)
    o.remove_prefix(p + 3);
  for (const std::string_view h : {std::string_view("127.0.0.1"), std::string_view("localhost"), std::string_view("[::1]")})
    if (o.starts_with(h) && (o.size() == h.size() || o[h.size()] == ':' || o[h.size()] == '/'))
      return true;
  return false;
}

// ---- 网络线程: POST JSON-RPC → JSON-RPC ----
class Server;
class Conn : public std::enable_shared_from_this<Conn> {
public:
  Conn(tcp::socket s, Server &srv) : s_(std::move(s)), srv_(srv) {}
  void read() {
    req_ = {};
    bh::async_read(s_, buf_, req_, [self = shared_from_this()](beast::error_code ec, size_t) {
      if (!ec)
        self->handle();
    });
  }

private:
  void handle();
  void result(const json &id, json r) { send(bh::status::ok, json{{"jsonrpc", "2.0"}, {"id", id}, {"result", std::move(r)}}.dump()); }
  void err(const json &id, int code, std::string msg) {
    send(bh::status::ok, json{{"jsonrpc", "2.0"}, {"id", id}, {"error", {{"code", code}, {"message", std::move(msg)}}}}.dump());
  }
  void send(bh::status st, std::string body) {
    auto res = std::make_shared<bh::response<bh::string_body>>(st, req_.version());
    res->keep_alive(req_.keep_alive());
    if (st == bh::status::method_not_allowed)
      res->set(bh::field::allow, "POST");
    if (!body.empty())
      res->set(bh::field::content_type, "application/json");
    res->body() = std::move(body);
    res->prepare_payload();
    // 写完: keep-alive 接着读下一个请求; 否则不再挂读, 连接随最后一个 shared_ptr 析构关掉
    bh::async_write(s_, *res, [self = shared_from_this(), res](beast::error_code ec, size_t) {
      if (!ec && res->keep_alive())
        self->read();
    });
  }

  tcp::socket s_;
  Server &srv_;
  beast::flat_buffer buf_;
  bh::request<bh::string_body> req_;
};

class Server {
public:
  explicit Server(std::function<void(Ask)> on)
      : addr_(std::string("http://") + kRemoteHost + ":" + std::to_string(kRemotePort) + kRemotePath), tools_(tools_list()), on_(std::move(on)) {
    const tcp::endpoint ep(asio::ip::make_address(kRemoteHost), static_cast<unsigned short>(kRemotePort));
    // 抛异常的重载: 端口被占 (另一个实例占着 kRemotePort) 即终止
    acc_.open(ep.protocol());
    acc_.set_option(asio::socket_base::reuse_address(true));
    acc_.bind(ep);
    acc_.listen(asio::socket_base::max_listen_connections);
    accept();
    th_ = std::thread([this] { ioc_.run(); });
  }
  ~Server() { stop(); }
  // 停网络线程但不销毁 io_context (外部持有的 Conn 可安全析构后再析构 Server)
  void stop() {
    if (!th_.joinable())
      return;
    ioc_.stop();
    th_.join();
  }
  const std::string &listen() const { return addr_; }
  const json &tools() const { return tools_; }
  // GUI 线程投回答复: 在网络线程上写出
  void post(std::function<void()> f) { asio::post(ioc_, std::move(f)); }
  void call(Ask a) { on_(std::move(a)); }

private:
  void accept() {
    acc_.async_accept([this](beast::error_code ec, tcp::socket s) {
      if (ec == asio::error::operation_aborted)
        return;
      if (!ec)
        std::make_shared<Conn>(std::move(s), *this)->read();
      accept();
    });
  }

  std::string addr_;
  const json tools_; // 建好即只读 (网络线程读)
  std::function<void(Ask)> on_;
  asio::io_context ioc_{1};
  tcp::acceptor acc_{ioc_};
  std::thread th_;
};

void Conn::handle() {
  if (std::string_view(req_.target().data(), req_.target().size()) != kRemotePath)
    return send(bh::status::not_found, {});
  if (const auto o = req_.find(bh::field::origin); o != req_.end() && !local_origin(std::string_view(o->value().data(), o->value().size())))
    return send(bh::status::forbidden, {});
  if (req_.method() != bh::verb::post)
    return send(bh::status::method_not_allowed, {});
  const json m = json::parse(req_.body(), nullptr, false);
  if (m.is_discarded())
    return err(nullptr, -32700, "不是合法的 JSON");
  if (!m.is_object() || m.value("jsonrpc", std::string()) != "2.0")
    return err(nullptr, -32600, "须是一条 JSON-RPC 2.0 消息 (不收批量)");
  if (!m.contains("id") || !m.contains("method"))
    return send(bh::status::accepted, {}); // 通知 / 应答: 这里不发请求, 收下即可
  const json &id = m["id"];
  if (!m["method"].is_string())
    return err(id, -32600, "method 须是字符串");
  const std::string &method = m["method"].get_ref<const std::string &>();
  const json params = m.contains("params") ? m["params"] : json::object();
  if (method == "initialize")
    return result(id, initialize(params));
  if (method == "ping")
    return result(id, json::object());
  if (method == "tools/list")
    return result(id, srv_.tools());
  if (method != "tools/call")
    return err(id, -32601, "没有方法 " + method + " (有 initialize / ping / tools/list / tools/call)");
  if (!params.is_object() || !params.contains("name") || !params["name"].is_string() ||
      (params.contains("arguments") && !params["arguments"].is_null() && !params["arguments"].is_object()))
    return err(id, -32602, "tools/call 的 params 须是 {\"name\": 工具名, \"arguments\": {...}}");
  const json args = params.contains("arguments") && params["arguments"].is_object() ? params["arguments"] : json::object();
  srv_.call({params["name"].get<std::string>(), args, [self = shared_from_this(), id](Content r) {
               self->srv_.post([self, id, r = std::move(r)] {
                 json content = json::array();
                 content.push_back({{"type", "text"}, {"text", r.text}});
                 self->result(id, {{"content", std::move(content)}, {"isError", r.error}});
               });
             }});
}

// ---- GUI 线程: 外部 agent 当会话的大脑 ----
// 后台调用执行中在等的请求
struct Waiter {
  std::string dir; // 哪段会话 (会话目录)
  Clock::time_point until;
  Answer answer;
};

// 后台调用执行中的进度 (超时交回)
std::string progress(const Mine &m) {
  const Act *a = m.acting();
  assert(a);
  LabLive ll;
  m.lab.live(ll);
  return "还在跑: " + call_title(*a, m.step()) + " (" + doing_text(*a, ll.frac) + "). 做完即交回结果; 调无参 run 续等";
}

Content choosing(const Mine &m) {
  return {false, step_tag(m.step()) + " 的 ask_human 已发到 GUI, 请研究员在 Mine 页点选并按 交答案. 答完后再调无参 run 获取答案与下一条消息."};
}

} // namespace

struct Remote::Impl {
  std::unique_ptr<Server> server; // 首成员: ~Remote 先 stop() 停线程, 再清 asks/waiters 释放 Conn, 最后销毁 io_context
  std::mutex mu;
  std::deque<Ask> asks; // 网络线程入, GUI 线程出
  std::vector<Waiter> waiters;

  void enqueue(const Mine &m, Answer answer) {
    waiters.push_back({m.log.dir(), Clock::now() + std::chrono::seconds(kRemoteWait), std::move(answer)});
  }

  // 停着的交回: 停下原因; finish 结束时附 finish 那一步的结果 (末步是待发的下一条, finish 在它前一步)
  Content halted(const Mine &m) {
    if (!finished(m.timeline))
      return {false, "会话停下: " + m.reason + ". 等研究员在 GUI 处理 (继续 / 回退 / 关闭) 后再调无参 run 接着做."};
    const int n = m.step() - 1;
    assert(n >= 1 && m.timeline[static_cast<size_t>(n) - 1].act);
    return {false, res_text(*m.timeline[static_cast<size_t>(n) - 1].act, n) + "会话结束: " + m.reason + ". 要再挖就 open 开新会话."};
  }

  // 外部会话此刻交给外部 agent 的: 等交调用 → 信箱里的本条 (连着只给本条, 否则完整上下文); ask_human → 等人提示; 执行中 → 进度; 停着 → 停下原因
  Content state(const Mine &m) {
    switch (m.phase()) {
    case Mine::Phase::Prep:
      return {false, "会话在把已试候选的统计按原权重重算到当前评估期, 算完接着走; 调无参 run 续等"};
    case Mine::Phase::Think:
      return {false, m.inbox.letter()};
    case Mine::Phase::Choose:
      return choosing(m);
    case Mine::Phase::Act:
      return {false, progress(m)};
    case Mine::Phase::Pause:
      return halted(m);
    case Mine::Phase::None:
      break;
    }
    assert(false && "外部会话在开着");
    return {};
  }

  // 系统在忙 (备消息 / 执行调用): 外部 agent 的请求挂着等
  static bool working(const Mine &m) { return m.phase() == Mine::Phase::Prep || m.phase() == Mine::Phase::Act; }

  // 在等的 (均为 working): 关掉 / 换会话 → 报错; 忙完 (下一条备好 / 做完 / ask_human / 停下) 或超时 → 交回此刻的状态
  void answer_waiters(Mine &m) {
    const Clock::time_point now = Clock::now();
    std::erase_if(waiters, [&](const Waiter &w) {
      const auto done = [&](Content r) {
        w.answer(std::move(r));
        return true;
      };
      if (!m.held() || m.log.dir() != w.dir)
        return done({true, "会话已被研究员关掉或换了一段: 要接着挖就 open"});
      if (!working(m) || now >= w.until)
        return done(state(m));
      return false;
    });
  }

  // 交一个调用 (投进信箱, 会话当场收下; 不合协议的也收成一步, 交回的下一条即重交要求): 进后台执行则等, 其余 (当场做完 / ask_human / 停下) 立刻交回
  void submit(Mine &m, const json &call, Answer answer) {
    if (m.phase() != Mine::Phase::Think || !m.idle())
      return answer({true, "这个调用没收下: " + state(m).text});
    m.inbox.reply(call.dump());
    m.update();
    if (working(m))
      return enqueue(m, std::move(answer));
    answer(state(m));
  }

  // 无参 run: 系统在忙则续等, 其余 (待答 / ask_human / 停着) 立刻交回状态
  void poll(Mine &m, Answer answer) {
    if (working(m))
      return enqueue(m, std::move(answer));
    answer(state(m));
  }

  // 同 GUI 的 新建 开新外部会话: 有会话在跑则退回, 停着的 (已存盘) 换下; x = 按 kOpenArgs 校验过的参数
  void open(state::SharedData &data, Mine &m, const Mine::Setup &base, const Mine::Leg &leg, bool bench, const json &x, const Answer &answer) {
    const auto fail = [&](std::string why) { answer({true, std::move(why)}); };
    if (m.live())
      return fail("有会话在跑 (" + m.setup.sc.label() + " · 大脑 " + m.brain() + "): " +
                  (m.remote() ? "这是外部会话, 调无参 run 接上; 要另开先 finish 或请研究员停下" : "研究员在用, 等他停下再 open"));
    if (bench)
      return fail("研究员在用工作台 (Tools 页有调用在跑): 稍后再试");
    if (!m.idle())
      return fail("上一段会话还在收尾: 稍后再试");
    Mine::Setup s = base;
    s.remote = true;
    std::string why;
    // 名 → 选项 (不给 = 照研究员选的)
    const auto pick = [&](const char *key, const std::vector<Choice> &cs) -> std::optional<Choice> {
      if (!x.contains(key))
        return std::nullopt;
      const auto it = std::ranges::find(cs, x[key].get_ref<const std::string &>(), &Choice::name);
      if (it != cs.end())
        return *it;
      why += (why.empty() ? "" : "; ") + (std::string(key) + " 须是这些之一: " + base::str::join(cs, " / ", &Choice::name));
      return std::nullopt;
    };
    if (const std::optional<Choice> p = pick("pool", catalog::pools()))
      s.sc.pool = p->name;
    if (const std::optional<Choice> l = pick("level", catalog::levels()))
      s.sc.level = l->key;
    if (const std::optional<Choice> h = pick("hold", catalog::holds(data, s.sc.level)))
      s.sc.hold = static_cast<rule::HoldId>(h->key);
    else
      catalog::fit(data, s.sc);
    if (!why.empty())
      return fail("没开成, 参数不合: " + why);
    if (x.contains("years"))
      s.sc.years = x["years"].get<int>();
    if (x.contains("lob"))
      s.sc.lob = x["lob"].get<bool>();
    s.test = x["test"].get<bool>();
    s.remark = std::string(base::str::trim(x["remark"].get_ref<const std::string &>()));
    if (std::string err = m.try_open(data, std::move(s), leg); !err.empty())
      return fail(std::move(err));
    if (working(m))
      return enqueue(m, answer);
    answer(state(m));
  }

  void handle(state::SharedData &data, Mine &m, const Mine::Setup &base, const Mine::Leg &leg, bool bench, Ask a) {
    const auto fail = [&](std::string why) { a.answer({true, std::move(why)}); };
    const std::optional<Api> api = find_id<Api>(a.tool);
    if (!api)
      return fail("没有工具 " + a.tool + " (只有 " + base::str::join(kApis, " / ", &ApiDef::id) + "; 研究工具经 run 的 tool / args 交)");
    json x;
    if (std::vector<std::string> errs; !args_of(def(*api).args, a.tool, a.args, a.tool, x, errs))
      return fail(a.tool + " 的参数不合: " + base::str::join(errs, "; "));
    if (*api == Api::Open)
      return open(data, m, base, leg, bench, x, a.answer);
    if (!m.remote())
      return fail(m.held() ? "研究员在 GUI 里有内置会话 (大脑 " + m.brain() + "): 停着时可 open 开新会话, 在跑时等他停下" : std::string("还没有外部会话: 先 open"));
    if (*api == Api::Doc)
      return a.answer({false, *m.system});
    if (!x.contains("tool"))
      return x.contains("args") ? fail("args 须随 tool 一起给") : poll(m, std::move(a.answer));
    submit(m, x, std::move(a.answer));
  }
};

Remote::Remote() : impl_(std::make_unique<Impl>()) {
  // 开监听前先成一遍对外的说明 (接口工具表 / 入口原文): 占位或原文不合即 assert
  tools_list();
  initialize(json::object());
  Impl &m = *impl_;
  m.server = std::make_unique<Server>([&m](Ask a) {
    std::lock_guard<std::mutex> lock(m.mu);
    m.asks.push_back(std::move(a));
  });
  disk::write_json(disk::RunAgentRemote, {}, json{{"url", m.server->listen()}});
}

Remote::~Remote() {
  Impl &m = *impl_;
  disk::remove(disk::RunAgentRemote);
  m.server->stop(); // 先停网络线程: 此后再无新请求入队, io_context 尚在, 下方 Conn 安全析构
  m.asks.clear();
  m.waiters.clear();
  m.server.reset();
}

void Remote::update(state::SharedData &data, Mine &m, const Mine::Setup &setup, const Mine::Leg &leg, bool bench) {
  Impl &r = *impl_;
  std::deque<Ask> got;
  {
    std::lock_guard<std::mutex> lock(r.mu);
    got.swap(r.asks);
  }
  for (Ask &a : got)
    r.handle(data, m, setup, leg, bench, std::move(a));
  r.answer_waiters(m);
}

const std::string &Remote::listen() const { return impl_->server->listen(); }

} // namespace agent::app
