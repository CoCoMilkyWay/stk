// Output — 见头文件
#include "gui/task_agent/Output.hpp"
#include "gui/task_agent/Prompt.hpp"
#include "gui/task_agent/tools/All.hpp"
#include "gui/task_agent/tools/Feed.hpp"

#include "disk/Disk.hpp"

#include <cassert>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <optional>
#include <vector>

namespace GUI::Agent {

namespace {

using json = nlohmann::ordered_json;

void put(const std::filesystem::path &p, const std::string &s) {
  std::filesystem::create_directories(p.parent_path());
  std::ofstream f(p, std::ios::binary | std::ios::trunc);
  assert(f && "输出样例写不开");
  f << s;
}

// 一行 JSON, 键值与项之间带空格 (样例里的调用写法)
std::string inline_json(const json &j) {
  std::string s;
  if (j.is_object()) {
    for (const auto &[k, v] : j.items())
      s += (s.empty() ? "" : ", ") + json(k).dump() + ": " + inline_json(v);
    return "{" + s + "}";
  }
  if (j.is_array()) {
    for (const json &v : j)
      s += (s.empty() ? "" : ", ") + inline_json(v);
    return "[" + s + "]";
  }
  return j.dump();
}

// 回复里的调用参数: 组工具带 op 在前
std::string call_json(Tool t, const json &args) {
  json a = json::object();
  if (def(t).grouped())
    a["op"] = std::string(def(t).op());
  for (const auto &[k, v] : args.items())
    a[k] = v;
  return inline_json(a);
}

// 结果落在这个模式上: 结局 (标题末尾) = 模式名, 或正常模式做成且不带结局
bool landed(const ModeDef &md, const ToolOut &o) { return o.verdict == md.cn || (md.kind == Kind::Normal && o.ok && o.verdict.empty()); }

} // namespace

struct Output::Impl : Drill {
  Gate gate;
  bool gpu = false, running = false;
  std::vector<Mode> queue;
  size_t at = 0;
  std::vector<std::optional<size_t>> got = std::vector<std::optional<size_t>>(kNum<Mode>); // 模式 → 时间线下标
  std::vector<std::string> args = std::vector<std::string>(kNum<Mode>);                    // 模式 → 调用参数 (JSON)
  std::string msg;

  void next() {
    const Mode m = queue[at++];
    const Draw d = sample(m);
    Call c;
    std::vector<std::string> errs;
    [[maybe_unused]] const bool ok = CallOf(d.tool, d.args, "args", c, errs);
    assert(ok && "随机输入须过参数表");
    args[static_cast<size_t>(m)] = call_json(d.tool, d.args);
    got[static_cast<size_t>(m)] = timeline.size();
    run(std::move(c), d.gate ? Gate{*d.gate} : gate, gpu, d.hollow);
  }

  void write() {
    const std::filesystem::path root = disk::path(disk::RunAgentTools, {});
    std::filesystem::remove_all(root);
    put(root / "tools.md", "# Agent 工具\n\n" + ToolsTable(true, true));
    for (const Box b : kVals<Box>) {
      const std::filesystem::path dir = root / def(b).id;
      Tab t{{"文件", "模式", "内容"}, {}};
      std::string calls, fold;
      int k = 0;
      for (const Mode m : kVals<Mode>) {
        const ModeDef &md = def(m);
        if (md.box() != b || md.kind == Kind::Help)
          continue;
        char name[96];
        std::snprintf(name, sizeof(name), "%02d_%s.md", ++k, md.id);
        t.rows.push_back({"`" + std::string(name) + "`", md.cn, md.what});
        std::string body;
        if (md.kind == Kind::Fold) {
          body = fold.empty() ? "(没有可折叠的调用)\n" : fold;
        } else if (const std::optional<size_t> &i = got[static_cast<size_t>(m)]; !i || !timeline[*i].act->span.ended()) {
          body = "(本作用域造不出这个模式: 没跑完)\n";
        } else if (const Act &a = *timeline[*i].act; !landed(md, a.out)) {
          body = "(本作用域造不出这个模式: 随机输入 `" + args[static_cast<size_t>(m)] + "` 落成了" + (a.out.verdict.empty() ? std::string("正常结果") : a.out.verdict) + ")\n";
        } else {
          body = ResultText(a, static_cast<int>(*i) + 1);
          body.pop_back(); // 末尾的空行只在消息里隔开下一节
          calls += "- `" + std::string(name) + "`: `" + args[static_cast<size_t>(m)] + "`\n";
          if (md.fold)
            fold += (fold.empty() ? "" : "\n") + FoldText(a, static_cast<int>(*i) + 1) + "\n";
        }
        put(dir / name, body);
      }
      Page pg;
      pg.table(std::move(t));
      put(dir / "README.md", BoxDoc(b) + "\n## 示例返回\n\n" + pg.text() + "\n调用:\n" + calls);
    }
    msg = "已写到 " + root.string();
  }
};

Output::Output() : impl_(std::make_unique<Impl>()) {}
Output::~Output() = default;

void Output::start(const SharedData &data, const Scope &sc, const Gate &gate, bool gpu) {
  Impl &o = *impl_;
  assert(!o.running);
  o.desk.bind(data, sc, true);
  if (!o.notes.loaded(true))
    o.notes.load(true);
  o.flush();
  o.timeline.clear();
  o.gate = gate, o.gpu = gpu, o.at = 0, o.running = true, o.msg.clear();
  o.got.assign(kNum<Mode>, std::nullopt), o.args.assign(kNum<Mode>, {});
  o.queue.clear();
  for (const bool first : {true, false})
    for (const Mode m : kVals<Mode>)
      if (Sampled(m) && def(m).kind != Kind::Help && (def(m).box() == Box::EvalFactor) == first)
        o.queue.push_back(m);
}

void Output::update() {
  Impl &o = *impl_;
  if (!o.running)
    return;
  o.pump_act();
  if (o.asking()) {
    AutoAnswer(As<Tool::AskHuman>(*o.timeline.back().act)->asked);
    o.answer_act();
  }
  if (o.acting() || o.lab.busy())
    return;
  if (o.at < o.queue.size()) {
    o.next();
    return;
  }
  o.write();
  o.running = false;
}

bool Output::busy() const { return impl_->running; }

std::string Output::status() const {
  const Impl &o = *impl_;
  if (o.running)
    return "输出样例 " + std::to_string(o.at) + " / " + std::to_string(o.queue.size()) + (o.at ? " · " + std::string(def(o.queue[o.at - 1]).id) : "");
  return o.msg;
}

} // namespace GUI::Agent
