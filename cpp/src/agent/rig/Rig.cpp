#include "agent/rig/Rig.hpp"
#include "agent/base/Config.hpp"
#include "agent/base/Text.hpp"
#include "lib/disk/Disk.hpp" // need

#include <cassert>
#include <utility>

namespace agent {

using json = nlohmann::ordered_json;

// ============================================================================
// 时间线 JSON 契约 (读写严格成对)
// ============================================================================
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
  if (const json &m = j.at("mode"); !m.is_null()) { // 工具里没有这个模式 (模式表改过) = 存档读不回
    const std::string id = m.get<std::string>();
    for (const Mode x : kVals<Mode>)
      if (def(x).box() == def(a.call.tool).box && id == def(x).id)
        o.mode = x;
    disk::need(o.mode.has_value(), "会话存档: 工具里没有这个模式");
  }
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

// ============================================================================
// 账本: 时间线的纯折叠
// ============================================================================
Tally tally_of(Steps ss, double now) {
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
    t.submitted += !a.out.fx.submitted.empty(), t.adopted += a.out.fx.adopted;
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

bool finished(Steps ss) {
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

std::set<std::string> adopted_of(Steps ss) {
  static const std::string kNone;
  return effects(ss, [](const Effect &e) -> const std::string & { return e.adopted ? e.submitted : kNone; });
}
std::set<std::string> staged_of(Steps ss) {
  return effects(ss, [](const Effect &e) -> const std::string & { return e.staged; });
}

namespace {

void clip(std::string &s) {
  const size_t n = base::str::chars(s), cut = base::str::fwd(s, 0, static_cast<size_t>(kOutChars));
  if (cut == s.size())
    return;
  s.resize(cut);
  s += "\n…(截断: 共 " + std::to_string(n) + " 字, 只给前 " + std::to_string(kOutChars) + " 字; 缩小范围或分几次看)\n";
}

// 收尾: 时段封口 (含末段), 结果按此刻重排后定模式 (没给 = 本工具的 fail) 并成文 (表不补位; 超 kOutChars 截断; 折叠 = 调用一行 [— gist] + 逐行关键数 [+ 原文])
void seal(Act &a, double t) {
  if (!a.laps.empty())
    a.laps.back().span.end(t);
  a.span.end(t);
  ToolOut &o = a.out;
  assert(o.res && "收尾时恒有结果");
  Res &r = *o.res;
  r.redo();
  assert((r.mode || !r.ok) && "做成的结果须给模式");
  static_cast<Outcome &>(o) = r;
  if (!o.mode)
    o.mode = mode_in(def(a.call.tool).box, "fail");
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

ResPtr fail(std::string text, std::string why) {
  if (why.empty())
    why = text::why(text);
  auto r = std::make_shared<Res>();
  r->ok = false;
  r->pg.line(std::move(text));
  r->gist = "没做成: " + why, r->title = std::move(why);
  return r;
}

// ============================================================================
// 统一调用底座 Rig: open → pump / answer → 收尾; abort 随时作废
// ============================================================================
const Act *Rig::acting() const {
  const Step *sp = timeline.empty() ? nullptr : &timeline.back();
  return sp && sp->act && !sp->act->span.ended() ? &*sp->act : nullptr;
}

bool Rig::asking() const {
  const Act *a = acting();
  return a && a->span.running() && def(a->call.tool).form == Form::Human;
}

Seat Rig::seat(const Gate &gate, std::string_view session, bool gpu) { return {desk, notes, gate, step(), std::string(session), gpu}; }

void Rig::bind(const Ground &g, const Scope &sc, bool test) {
  assert(!lab.busy());
  flush();
  desk.bind(g, sc, test);
  refreshed_.clear();
  if (!notes.loaded(test))
    notes.load(test);
}

bool Rig::refresh() {
  if (refreshing_)
    return true;
  LabTask task = desk.recalc(refreshed_);
  if (!task)
    return false;
  assert(!lab.busy());
  refreshing_ = true;
  lab.send({.batch = true, .env = desk.env(), .task = std::move(task)});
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
  Prep p = open_tool(a.call, s);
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
      if (k->out) {
        k->out(nullptr, desk);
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
      a.out.res = k->out(std::move(a.out.res), desk);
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
    r = fail("研究员取消了这个调用, 没做完", "研究员取消");
  seal(a, now());
  assert(!a.out.ok && "作废后记没做成");
  flush();
}

void load_results(const json &saved, std::vector<Step> &timeline) {
  disk::need(saved.size() == timeline.size(), "存档: 时间线步数不符");
  for (size_t i = 0; i < timeline.size(); ++i)
    if (std::optional<Act> &a = timeline[i].act; a && saved[i].at("act").contains("res")) {
      const RestoreFn fn = restore_tool(a->call.tool);
      disk::need(fn != nullptr, "存档: 工具不存结果却存了");
      a->out.res = fn(a->call, saved[i].at("act").at("res"));
    }
}

void Rig::restore(Seat &s) {
  for (Step &sp : timeline)
    if (sp.act && sp.act->out.res) {
      sp.act->out.res->bind(s);
      sp.act->out.res->redo();
    }
}

} // namespace agent
