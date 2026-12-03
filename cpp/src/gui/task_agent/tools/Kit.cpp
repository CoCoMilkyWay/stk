// Kit — 见头文件
#include "gui/task_agent/tools/Kit.hpp"
#include "gui/task_agent/Config.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/All.hpp" // IWYU pragma: keep (kSpecs 经 AGENT_TOOLS 展开探各结果类型的 load)

#include "gui/engine/File.hpp"
#include "gui/engine/Load.hpp"
#include "gui/engine/services/FactorsService.hpp"

#include <cassert>
#include <utility>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

// =============================================================================
// 账本: 时间线的纯折叠
// =============================================================================
Tally TallyOf(Steps ss, double now) {
  Tally t;
  for (const Step &sp : ss) {
    t.llm_s += sp.span.len(now), t.usage += sp.reply.usage;
    if (!sp.act || !sp.act->span.began())
      continue;
    const Act &a = *sp.act;
    ++t.calls[a.call.tool], t.act_s += a.span.len(now);
    if (!a.span.ended())
      continue;
    t.fails[a.call.tool] += !a.out.ok;
    if (a.out.fx.verdict)
      ++t.verdicts[*a.out.fx.verdict];
    t.submitted += !a.out.fx.submitted.empty(), t.adopted += !a.out.fx.adopted.empty();
  }
  return t;
}

std::string Tally::by_cat() const {
  std::string s;
  for (const Cat k : kVals<Cat>)
    if (const int x = n(k); x > 0)
      s += (s.empty() ? "" : " · ") + std::string(def(k).cn) + " " + std::to_string(x);
  return s;
}

bool Finished(Steps ss) {
  for (size_t i = ss.size(); i-- > 0;) {
    if (const std::optional<Act> &a = ss[i].act; a && a->span.ended() && a->out.fx.finish)
      return true;
    if (ss[i].span.began())
      return false;
  }
  return false;
}

namespace {

// 开拍了的调用的账本作用里取一项 (非空的; 作用开拍即有, 在跑的也算)
template <class F>
std::set<std::string> effects(Steps ss, F &&f) {
  std::set<std::string> out;
  for (const Step &sp : ss)
    if (const std::optional<Act> &a = sp.act; a && a->span.began())
      if (const std::string &x = f(a->out.fx); !x.empty())
        out.insert(x);
  return out;
}

} // namespace

std::set<std::string> AdoptedOf(Steps ss) {
  return effects(ss, [](const Effect &e) -> const std::string & { return e.adopted; });
}
std::set<std::string> StagedOf(Steps ss) {
  return effects(ss, [](const Effect &e) -> const std::string & { return e.staged; });
}

// =============================================================================
// 工具实现表 (AGENT_TOOLS 唯一展开): 四形一律包成 开拍 (Call, Seat) → Prep; 存档复原按结果类型探 R::load
// =============================================================================
namespace {

using OpenFn = Prep (*)(const Call &, Seat &);
using RestoreFn = ResPtr (*)(const Call &, const json &, Seat &);

// Sync / Human: 当场交出 (Human 交的是问卷)
template <SyncSig *F>
Prep now(const Call &c, Seat &s) {
  return {F(c, s), {}};
}

// Pure: 备料 = 带上调用, 收尾 = 搬进结果
template <PureSig *F>
Prep pure(const Call &c, Seat &) {
  return {nullptr, [c](Bay &bay) -> Commit { return [r = F(c, bay)](ResPtr &o, Desk &) { o = r; }; }};
}

template <Form K, auto F>
constexpr OpenFn open_of() {
  if constexpr (K == Form::Pure)
    return &pure<F>;
  else if constexpr (K == Form::Lab)
    return F;
  else
    return &now<F>;
}

template <class R>
constexpr RestoreFn restore_of() {
  if constexpr (requires(const Call &c, const json &j, Seat &s) { R::load(c, j, s); })
    return &R::load;
  else
    return nullptr;
}

struct Spec {
  OpenFn open;
  RestoreFn restore;
};

#define AGENT_TOOL_SPEC(T, id, cn, F, B, Fn, A, R) Spec{open_of<Form::F, &Fn>(), restore_of<R>()},
constexpr Per<Tool, Spec> kSpecs{{{AGENT_TOOLS(AGENT_TOOL_SPEC)}}};
#undef AGENT_TOOL_SPEC

void clip(std::string &s) {
  const size_t n = text::chars(s), cut = text::fwd(s, 0, static_cast<size_t>(kOutChars));
  if (cut == s.size())
    return;
  s.resize(cut);
  s += "\n…(截断: 共 " + std::to_string(n) + " 字, 只给前 " + std::to_string(kOutChars) + " 字; 缩小范围或分几次看)\n";
}

// 收尾: 时段封口 (含末段), 结果按此刻重排后成文 (原文超 kOutChars 先改表不对齐, 仍超再截断; 折叠 = 调用一行 [— gist] + 逐行关键数 [+ 原文])
void seal(Act &a, double t) {
  if (!a.laps.empty())
    a.laps.back().span.end(t);
  a.span.end(t);
  ToolOut &o = a.out;
  assert(o.res && "收尾时恒有结果");
  Res &r = *o.res;
  r.redo();
  static_cast<Outcome &>(o) = r;
  o.text = r.pg.text();
  if (text::chars(o.text) > static_cast<size_t>(kOutChars))
    o.text = r.pg.text(false);
  clip(o.text);
  o.fold = a.call.text() + (r.gist.empty() ? "" : " — " + r.gist);
  for (const std::string &k : r.keys)
    o.fold += "\n- " + k;
  if (r.keep)
    o.fold += "\n\n" + o.text.substr(0, o.text.find_last_not_of('\n') + 1);
}

Act &last(std::vector<Step> &tl) {
  assert(!tl.empty() && tl.back().act);
  return *tl.back().act;
}

} // namespace

ResPtr Fail(std::string text, std::string why) {
  if (why.empty())
    why = text::why(text);
  auto r = std::make_shared<Res>();
  r->ok = false;
  r->pg.line(std::move(text));
  r->verdict = "没做成", r->gist = "没做成: " + why, r->title = std::move(why);
  return r;
}

// =============================================================================
// 统一调用底座 Rig: open → pump / answer → 收尾; abort 随时作废
// =============================================================================
const Act *Rig::acting() const {
  const Step *sp = timeline.empty() ? nullptr : &timeline.back();
  return sp && sp->act && !sp->act->span.ended() ? &*sp->act : nullptr;
}

bool Rig::asking() const {
  const Act *a = acting();
  return a && a->span.running() && def(a->call.tool).form == Form::Human;
}

Seat Rig::seat(const Gate &gate, std::string_view session, bool gpu) { return {desk, notes, gate, step(), std::string(session), gpu}; }

void Rig::bind(const SharedData &data, const Scope &sc, bool test) {
  assert(!lab.busy());
  flush();
  desk.bind(data, sc, test);
  refreshed_.clear();
  if (!notes.loaded(test))
    notes.load(test);
}

bool Rig::refresh() {
  if (refreshing_)
    return true;
  std::vector<std::string> files;
  for (std::string &f : desk.stale())
    if (refreshed_.insert(f).second)
      files.push_back(std::move(f));
  if (files.empty())
    return false;
  assert(!lab.busy());
  refreshing_ = true;
  lab.send({.batch = true, .env = desk.env(), .task = [files = std::move(files)](Bay &b) -> Commit {
              const Engine::FactorScope &fsc = b.env.fsc;
              const Engine::Lease lease(b.flow);
              if (!lease)
                return {};
              for (const std::string &f : files) {
                if (b.cancelled())
                  return {};
                std::vector<Engine::FactorRow> rows;
                Engine::ScanFactorFile(fsc.dir, f, *fsc.ft, rows);
                Engine::RunFactor(fsc, b.flow, rows);
              }
              return [](ResPtr &, Desk &d) { d.rescan(); };
            }});
  return true;
}

void Rig::flush() {
  if (doomed.empty() || lab.busy())
    return;
  for (const std::string &f : doomed)
    desk.discard(f);
  doomed.clear();
}

bool Rig::open_act(Seat &s) {
  Act &a = last(timeline);
  a.span.begin(now());
  const ToolMeta &m = def(a.call.tool);
  Prep p = kSpecs[a.call.tool].open(a.call, s);
  a.out.res = std::move(p.res);
  if (!p.task && m.form != Form::Human) {
    seal(a, now());
    return true;
  }
  if (a.out.res) { // 纯后台的结果在收尾时才到
    a.out.res->redo();
    a.out.fx = a.out.res->fx;
  }
  if (p.task)
    lab.send({.batch = m.batch(), .env = m.scope() ? desk.env() : nullptr, .task = std::move(p.task)});
  return false;
}

bool Rig::pump_act() {
  const double t = now();
  while (std::optional<Lab::Tick> k = lab.poll()) {
    if (refreshing_) {
      if (k->step != LabStep::End)
        continue;
      refreshing_ = false;
      if (ResPtr none; k->out) {
        k->out(none, desk);
      } else { // 取消了: 已算完的照收, 没算的下回再交
        desk.rescan();
        refreshed_.clear();
      }
      continue;
    }
    if (timeline.empty() || !timeline.back().act)
      continue;
    Act &a = *timeline.back().act;
    if (!a.span.running() || !def(a.call.tool).lab())
      continue;
    if (k->step == LabStep::End) {
      assert(k->out && "在跑的调用没被取消, 后台须交回收尾");
      k->out(a.out.res, desk);
      seal(a, t);
      flush();
      return true;
    }
    if (!a.laps.empty())
      a.laps.back().span.end(t);
    a.laps.push_back({k->step, {}});
    a.laps.back().span.begin(t);
  }
  flush();
  return false;
}

void Rig::answer_act() {
  assert(asking());
  seal(last(timeline), now());
}

void Rig::abort_act() {
  Act &a = last(timeline);
  assert(a.span.running());
  lab.cancel();
  if (!a.out.fx.staged.empty())
    doomed.push_back(a.out.fx.staged);
  if (ResPtr &r = a.out.res; !r || !r->abort())
    r = Fail("研究员取消了这个调用, 没做完", "研究员取消");
  seal(a, now());
  assert(!a.out.ok && "作废后记没做成");
  flush();
}

void Rig::restore(const json &saved, Seat &s) {
  assert(saved.size() == timeline.size());
  for (size_t i = 0; i < timeline.size(); ++i)
    if (std::optional<Act> &a = timeline[i].act; a && saved[i].at("act").contains("res")) {
      const RestoreFn fn = kSpecs[a->call.tool].restore;
      assert(fn && "存了结果的工具须给 load");
      a->out.res = fn(a->call, saved[i].at("act").at("res"), s);
      a->out.res->redo();
    }
}

} // namespace GUI::Agent
