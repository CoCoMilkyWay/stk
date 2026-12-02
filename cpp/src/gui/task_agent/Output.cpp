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
#include <random>
#include <vector>

namespace GUI::Agent {

namespace {

void put(const std::filesystem::path &p, const std::string &s) {
  std::filesystem::create_directories(p.parent_path());
  std::ofstream f(p, std::ios::binary | std::ios::trunc);
  assert(f && "输出样例写不开");
  f << s;
}

} // namespace

struct Output::Impl : Rig {
  std::mt19937_64 rng{std::random_device{}()};
  Gate gate, cur;
  bool gpu = false, running = false;
  std::vector<Mode> queue;
  size_t at = 0;
  std::vector<std::optional<size_t>> got = std::vector<std::optional<size_t>>(kNum<Mode>); // 模式 → 时间线下标
  std::vector<std::string> args = std::vector<std::string>(kNum<Mode>);                    // 模式 → 调用参数 (JSON)
  std::string msg;

  void next() {
    const Mode m = queue[at++];
    Feed f{desk, desk.ctx(), desk.results(), gate, timeline, step() + 1, rng};
    const Draw d = SampleOf(m, f);
    Call c;
    std::vector<std::string> errs;
    [[maybe_unused]] const bool ok = CallOf(d.tool, d.args, "args", c, errs);
    assert(ok && "随机输入须过参数表");
    args[static_cast<size_t>(m)] = d.args.dump();
    got[static_cast<size_t>(m)] = timeline.size();
    timeline.push_back({.act = Act{.call = std::move(c)}});
    cur = d.gate ? Gate{*d.gate} : gate;
    Seat s = seat(cur, {}, true, gpu);
    s.hollow = d.hollow;
    open_act(s);
  }

  void write() {
    const std::filesystem::path root = disk::path(disk::RunAgentTools, {});
    std::filesystem::remove_all(root);
    put(root / "tools.md", "# Agent 工具\n\n" + ToolsTable(true));
    for (const Box b : kVals<Box>) {
      const std::filesystem::path dir = root / def(b).id;
      Tab t{{"文件", "模式", "内容"}, {}};
      std::string calls, fold;
      int k = 0;
      for (const Mode m : kVals<Mode>) {
        const ModeDef &md = def(m);
        if (md.box != b || md.kind == Kind::Help)
          continue;
        char name[96];
        std::snprintf(name, sizeof(name), "%02d_%s.md", ++k, md.id);
        t.rows.push_back({"`" + std::string(name) + "`", md.cn, md.what});
        std::string body;
        if (md.kind == Kind::Fold) {
          body = fold.empty() ? "(没有可折叠的调用)\n" : fold;
        } else if (const std::optional<size_t> &i = got[static_cast<size_t>(m)]; i && timeline[*i].act && timeline[*i].act->span.ended()) {
          const Act &a = *timeline[*i].act;
          body = ResultText(a, static_cast<int>(*i) + 1);
          calls += "- `" + std::string(name) + "`: `" + args[static_cast<size_t>(m)] + "`\n";
          if (md.fold)
            fold += (fold.empty() ? "" : "\n") + FoldText(a, static_cast<int>(*i) + 1) + "\n";
        } else {
          body = "(本作用域造不出这个模式)\n";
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
      if (Sampled(m) && def(m).kind != Kind::Help && (def(m).box == Box::EvalFactor) == first)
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
