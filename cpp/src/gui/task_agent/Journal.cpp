// Journal — 见头文件
#include "gui/task_agent/Journal.hpp"
#include "gui/task_agent/Mine.hpp"
#include "gui/task_agent/Prompt.hpp"
#include "gui/task_agent/Text.hpp"

#include <algorithm>
#include <cassert>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

// =============================================================================
// 时间线 JSON 契约 (读写严格成对)
// =============================================================================
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(LogMark, at, kind, line, clock, reply)

// 模式的 id 只在工具内唯一: 写 id, 读回按调用的工具查
void to_json(json &j, const Act &a) {
  j = {{"tool", a.call.tool}, {"args", a.call.args}, {"span", a.span}, {"laps", a.laps}, {"out", a.out.text}, {"fold", a.out.fold}, {"mode", a.out.mode ? json(def(*a.out.mode).id) : json(nullptr)}, {"title", a.out.title}, {"ok", a.out.ok}, {"fx", a.out.fx}};
  if (json r = a.out.res ? a.out.res->save() : json(); !r.is_null())
    j["res"] = std::move(r);
}
void from_json(const json &j, Act &a) {
  a = Act{.call = {j.at("tool").get<Tool>(), j.at("args")}, .span = j.at("span").get<Span>(), .laps = j.at("laps").get<std::vector<Lap>>()};
  ToolOut &o = a.out;
  if (const json &m = j.at("mode"); !m.is_null())
    o.mode = ModeIn(def(a.call.tool).box, m.get<std::string>());
  j.at("ok").get_to(o.ok), j.at("title").get_to(o.title), j.at("fx").get_to(o.fx);
  j.at("out").get_to(o.text), j.at("fold").get_to(o.fold);
}

void to_json(json &j, const Step &sp) {
  j = {{"user", sp.user}, {"memo", sp.memo}, {"span", sp.span}, {"think", sp.think}, {"write", sp.write}, {"reply", sp.reply}, {"error", sp.error}, {"act", sp.act ? json(*sp.act) : json(nullptr)}, {"marks", sp.marks}};
}
void from_json(const json &j, Step &sp) {
  sp = Step{.user = j.at("user").get<std::string>(),
            .memo = j.at("memo").get<std::string>(),
            .span = j.at("span").get<Span>(),
            .think = j.at("think").get<Span>(),
            .write = j.at("write").get<Span>(),
            .reply = j.at("reply").get<llm::Reply>(),
            .error = j.at("error").get<std::string>(),
            .marks = j.at("marks").get<std::vector<LogMark>>()};
  if (const json &a = j.at("act"); !a.is_null())
    sp.act = a.get<Act>();
}

// =============================================================================
// 可读研究日志 log.md
// =============================================================================
namespace {

std::string quote_md(const std::string &s) {
  std::string o;
  for (const std::string_view line : text::lines(s))
    o += "> " + std::string(line) + "\n";
  return o;
}

std::string fmt_step_send(Steps ss, size_t i) {
  const Step &sp = ss[i];
  const int n = static_cast<int>(i) + 1;
  std::string s = "\n---\n\n## 第 " + std::to_string(n) + " 步 · " + def(KindOf(ss, i)).cn + "\n\n";
  if (n == 1)
    s += sp.user + (sp.user.ends_with('\n') ? "\n" : "\n\n");
  if (!sp.memo.empty())
    s += "> **研究员插话**\n" + quote_md(sp.memo) + "\n";
  return s;
}

std::string fmt_act_done(int n, const Act &a) {
  if (!a.span.ended())
    return {};
  std::string s = "#### [" + StepTag(n) + "] `" + a.call.text() + "` (" + text::fmt("%.1fs", a.span.len(a.span.t1)) + (a.out.tag().empty() ? "" : " · " + std::string(a.out.tag())) + ")\n\n" + a.out.text;
  if (!s.ends_with('\n'))
    s += '\n';
  return s + "\n";
}

// 第 n 步的一条回复: 用时 / 用量 · 思考 · 不合协议的原因与原文 (error 非空 = 无调用)
std::string reply_log(int n, const llm::Reply &r, const std::string &error) {
  std::string s = "### " + StepTag(n) + " Agent 回复 (" + text::fmt("%.1fs", r.seconds);
  if (r.usage.prompt > 0)
    s += " · 输入 " + std::to_string(r.usage.prompt) + " [缓存 " + std::to_string(r.usage.cached) + "] / 输出 " + std::to_string(r.usage.completion);
  s += ")\n\n";
  if (!r.thinking.empty())
    s += "<details>\n<summary>思考过程 (" + std::to_string(text::chars(r.thinking)) + " 字)</summary>\n\n" + r.thinking +
         (r.thinking.ends_with('\n') ? "" : "\n") + "\n</details>\n\n";
  if (!error.empty()) {
    s += "> **未通过**: " + error + "\n\n";
    if (!r.text.empty())
      s += "```json\n" + r.text + (r.text.ends_with('\n') ? "" : "\n") + "```\n\n";
  }
  return s;
}

std::string fmt_marks(int n, const Step &sp, LogAt at) {
  std::string s;
  for (const LogMark &m : sp.marks)
    if (m.at == at)
      s += MarkLog(n, m);
  return s;
}

// log.md 里第 i 步的一节: 发出 · 其后的笔 · 回复 · 其后的笔 · 调用 · 其后的笔; 未发出的步有笔才写
std::string fmt_step(Steps timeline, size_t i) {
  const int n = static_cast<int>(i) + 1;
  const Step &sp = timeline[i];
  if (!sp.span.began() && sp.marks.empty())
    return {};
  std::string md = fmt_step_send(timeline, i) + fmt_marks(n, sp, LogAt::Sent);
  if (!sp.reply.ok())
    return md;
  md += reply_log(n, sp.reply, sp.act ? std::string() : sp.error) + fmt_marks(n, sp, LogAt::Replied);
  if (sp.act)
    md += fmt_act_done(n, *sp.act) + fmt_marks(n, sp, LogAt::Done);
  return md;
}

} // namespace

std::string MarkLog(int n, const LogMark &m) {
  switch (m.kind) {
  case Beat::Pause:
    return "---\n\n**停下 (" + m.clock + ")**: " + m.line + "\n\n";
  case Beat::Resume:
    return "\n> **继续 (" + m.clock + ")** · 大脑 " + m.line + "\n";
  case Beat::Drop:
    return reply_log(n, m.reply, m.line);
  }
  assert(false && "未知日志笔");
  return {};
}

std::string LogHead(const Mine &m) {
  const Mine::Setup &st = m.setup;
  const Context &c = *m.desk.ctx();
  std::string h = "# 会话日志 · " + catalog::label(st.sc) + " (近 " + std::to_string(st.sc.years) + " 年)\n\n";
  h += "- 模式: " + std::string(st.test ? "自检" : "正式") + " · 大脑: " + m.brain() + " · 评估: " + (m.leg.gpu ? "GPU" : "CPU") + " · 门槛: " + kGateName + " ≥ " +
       text::num(st.gate.min) + " 且年换手 < " + text::num(st.gate.turn) + " 倍 · 提问: " + (st.ask ? "可" : "关") + "\n";
  h += "- 来源: " + c.srcs + " · 开放: 叶 " + std::to_string(c.leaves.size()) + " 个, 算子 " + std::to_string(c.ops.size()) + " 个 · 评估期: " + c.window + "\n";
  if (!st.remark.empty())
    h += "- 本会话要求: " + text::flat(st.remark) + "\n";
  return h;
}

std::string StopReport(const Mine &m) {
  const Tally c = m.tally();
  const bool test = m.setup.test;
  std::string r = std::string(test ? "# 自检报告\n\n- 自检会话: 候选 / 日志 / 全局记录在 agent/test 目录, 提交只查门槛不拷进正式库" : "# 停下报告\n") +
                  "\n- 停下原因: " + m.reason + "\n- 步数: " + std::to_string(m.sent()) + "\n- 调用: " + std::to_string(c.n()) + (c.n() ? " (" + c.by_cat() + ")" : "") + "\n" +
                  (m.setup.remark.empty() ? "" : "- 本会话要求: " + m.setup.remark + "\n") + "\n";
  std::string in, out;
  for (size_t i = 0; i < m.timeline.size(); ++i)
    if (const std::optional<Act> &a = m.timeline[i].act; a && a->span.ended() && !a->out.fx.submitted.empty()) {
      const bool adopted = a->out.fx.adopted;
      (adopted ? in : out) += "- " + StepTag(static_cast<int>(i) + 1) + " " + a->out.fx.submitted + (adopted ? "" : " — " + std::string(text::first_line(a->out.text))) + "\n";
    }
  r += std::string(test ? "## 达门槛 (" : "## 入库 (") + std::to_string(c.adopted) + ")\n\n" + (in.empty() ? "(无)\n" : in) + "\n";
  r += "## 未入库的提交 (" + std::to_string(c.submitted - c.adopted) + ")\n\n" + (out.empty() ? "(无)\n" : out);
  const std::vector<const Note *> filed = m.notes.filed(m.log.dir());
  for (const NoteKind k : kVals<NoteKind>) {
    std::string s;
    int n = 0;
    for (const Note *x : filed)
      if (x->kind == k) {
        ++n;
        s += "\n### " + x->id + " " + x->title() + " (" + StepTag(x->step) + (x->ref.empty() ? "" : ", 附议 " + x->ref) + ")\n\n" + x->body();
      }
    r += "\n## " + std::string(def(k).cn()) + " (" + std::to_string(n) + ")\n" + (s.empty() ? "\n(无)\n" : s);
  }
  return r;
}

// =============================================================================
// 会话目录 Journal 与存过的会话
// =============================================================================
namespace {

// 摘下的结构化结果: 只留 Res::save 给的 (原件随台面变, 不跨线程)
struct Kept final : Res {
  json saved;
  explicit Kept(json j) : saved(std::move(j)) {}
  json save() const override { return saved; }
};

// 一份存档 (快照): 会话目录 + 日志头 + 存档 (timeline 栏待填) + 载入菜单的一行 + 时间线
struct Draft {
  disk::Key key;
  std::string head;
  json session;
  Summary brief;
  std::vector<Step> timeline;
};

void write_draft(Draft &d) {
  d.session["timeline"] = d.timeline;
  disk::write(disk::AgentChatSession, d.key, d.session.dump());
  disk::write(disk::AgentChatBrief, d.key, json(d.brief).dump(2));
  std::string md = d.head;
  for (size_t i = 0; i < d.timeline.size(); ++i)
    md += fmt_step(d.timeline, i);
  disk::write(disk::AgentChatLog, d.key, md);
}

} // namespace

// 落盘线程: 槽里只留最新一份, 写完一份再取下一份; 析构时槽里的照写完再退
struct Journal::Writer {
  std::mutex mu;
  std::condition_variable cv;
  std::optional<Draft> next;
  bool busy = false, stop = false;
  std::thread th{[this] { loop(); }};

  ~Writer() {
    {
      std::lock_guard<std::mutex> lock(mu);
      stop = true;
    }
    cv.notify_all();
    th.join();
  }
  void put(Draft d) {
    {
      std::lock_guard<std::mutex> lock(mu);
      next = std::move(d);
    }
    cv.notify_all();
  }
  void wait() {
    std::unique_lock<std::mutex> lock(mu);
    cv.wait(lock, [&] { return !next && !busy; });
  }
  void loop() {
    for (;;) {
      Draft d;
      {
        std::unique_lock<std::mutex> lock(mu);
        cv.wait(lock, [&] { return stop || next; });
        if (!next)
          return;
        d = std::move(*next);
        next.reset();
        busy = true;
      }
      write_draft(d);
      {
        std::lock_guard<std::mutex> lock(mu);
        busy = false;
      }
      cv.notify_all();
    }
  }
};

Journal::Journal() : writer_(std::make_unique<Writer>()) {}
Journal::~Journal() = default;

void Journal::open(disk::Key key, std::string head) { key_ = std::move(key), dir_ = disk::path(disk::AgentChat, key_).string(), head_ = std::move(head); }

std::string Journal::system() const { return disk::read(disk::AgentChatSystem, key_); }

void Journal::system(const std::string &text) const { disk::write(disk::AgentChatSystem, key_, text); }

void Journal::report(const std::string &text) const { disk::write(disk::AgentChatReport, key_, text); }

void Journal::save(json session, Summary brief, Steps timeline) {
  assert(!timeline.empty() && session.at("timeline").is_null());
  std::vector<Step> tl(timeline.begin(), timeline.end());
  for (Step &sp : tl)
    if (sp.act && sp.act->out.res)
      sp.act->out.res = std::make_shared<Kept>(sp.act->out.res->save());
  writer_->put({key_, head_, std::move(session), std::move(brief), std::move(tl)});
}

void Journal::flush() { writer_->wait(); }

json SessionOf(const disk::Key &key) { return json::parse(disk::read(disk::AgentChatSession, key)); }

std::vector<Saved> SavedSessions(const Scope &sc) {
  std::vector<Saved> out;
  for (const bool test : {false, true})
    for (const disk::Key &k : disk::list(disk::AgentChat, catalog::key(sc, test))) {
      if (!disk::exists(disk::AgentChatSession, k) || !disk::exists(disk::AgentChatBrief, k))
        continue;
      out.push_back({.key = k, .dir = disk::path(disk::AgentChat, k).string(), .brief = json::parse(disk::read(disk::AgentChatBrief, k)).get<Summary>()});
    }
  std::sort(out.begin(), out.end(), [](const Saved &a, const Saved &b) { return a.key.stamp > b.key.stamp; });
  return out;
}

} // namespace GUI::Agent
