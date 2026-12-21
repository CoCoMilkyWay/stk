// Mine — 见头文件
#include "agent/app/session/Mine.hpp"
#include "agent/app/Config.hpp"
#include "agent/app/Text.hpp"
#include "agent/app/mind/Prompt.hpp"

#include <cassert>
#include <utility>
#include <vector>

namespace agent::app {

using json = nlohmann::ordered_json;

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Mine::Setup, sc, gate, ask, test, remote, remark)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Mine::Leg, llm, gpu, budget)

namespace {

// 整份存档 session.json (写 save ⇄ 读 load 同一结构); 时间线留原样 JSON (写时由 Journal 的快照填): 各调用的结构化结果由 Rig::restore 在当前台面上复原
struct Archive {
  Mine::Setup setup;
  Mine::Leg leg;
  std::string log_head;
  double elapsed = 0.0;
  std::string memo, reason;
  json timeline;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Archive, setup, leg, log_head, elapsed, memo, reason, timeline)

} // namespace

// =============================================================================
// 主循环纯函数 (只认时间线)
// =============================================================================
namespace {

// 停着时按继续会做什么
std::string hint_of(Steps timeline, bool done) {
  const Step &sp = timeline.back();
  const std::string n = std::to_string(timeline.size());
  if (!sp.span.began())
    return "发出第 " + n + " 条消息" + (done ? " (agent 已宣布挖完, 发出即让它接着挖)" : "");
  if (sp.act && !sp.act->span.ended())
    return "接着执行第 " + n + " 步的调用";
  return "发第 " + n + " 步的结果";
}

// 末尾 (待发的一条之前) 连着几步不合协议
int invalid_run(Steps timeline) {
  int n = 0;
  for (size_t i = timeline.size() - 1; i > 0 && !timeline[i - 1].error.empty(); --i)
    ++n;
  return n;
}

} // namespace

// =============================================================================
// Mine 主循环实现
// =============================================================================
void Mine::attach(const state::SharedData &data) {
  assert(!live() && idle());
  assert(catalog::ready(data, setup.sc, leg.gpu));
  bind(data, setup.sc, setup.test);
  told_ = -1;
}

void Mine::depart() { from_ = {sent(), now()}; }

int Mine::sent() const { return step() - static_cast<int>(!timeline.empty() && !timeline.back().span.began()); }

Budget::Left Mine::left() const { return leg.budget.left(sent() - from_.step, now() - from_.t); }

std::string Mine::try_open(const state::SharedData &data, Setup s, Leg l) {
  assert(!live() && idle());
  if (std::string miss = catalog::hold_miss(data, s.sc); !miss.empty())
    return miss;
  if (!catalog::ready(data, s.sc, l.gpu))
    return "作用域 " + catalog::label(s.sc) + " 的数据未就绪 (资产轴未扫或标签库未建)";
  if (std::string miss = catalog::open_miss(data, s.sc); !miss.empty())
    return miss;
  if (held())
    close();

  setup = std::move(s);
  take(std::move(l));
  attach(data);
  const Context &ctx = *desk.ctx();
  assert(!ctx.leaves.empty() && !ctx.ops.empty() && "开会话前已查过有开放的本层叶与算子 (catalog::open_miss)");
  system = std::make_shared<const std::string>(system_msg(ctx, setup.gate, setup.ask));
  disk::Key key = catalog::key(setup.sc, setup.test);
  key.stamp = disk::stamp_now();
  log.open(std::move(key), log_head(*this));
  log.system(*system);
  timeline.clear();
  memo.clear(), reason.clear(), report.clear();
  watch.run(0.0);
  held_ = true;
  depart();
  post({});
  advance();
  return {};
}

std::string Mine::opening() const {
  return setup.test ? test_msg(setup.ask, setup.remark) : first_msg(desk, notes_brief(notes, catalog::label(setup.sc)), setup.ask, setup.remark, left().text);
}

bool Mine::load(const state::SharedData &data, const disk::Key &key) {
  log.flush();
  Archive a;
  std::vector<Step> tl;
  std::string sys;
  if (!disk::load(disk::AgentChatSession, key, [&](const std::string &text) { // 读不回 → 整个会话目录已删
        a = json::parse(text).get<Archive>();
        a.timeline.get_to(tl);
        for (size_t i = 0; i < tl.size(); ++i)
          if (tl[i].act)
            disk::need(a.timeline[i].at("act").is_object(), "存档: 调用步缺 act");
        load_results(a.timeline, tl);
        disk::need(disk::exists(disk::AgentChatSystem, key), "存档: 缺 system.md");
        sys = disk::read(disk::AgentChatSystem, key);
        return !tl.empty(); // 开会话即发首条
      }))
    return false;
  setup = std::move(a.setup);
  leg = std::move(a.leg);
  leg.gpu = leg.gpu && catalog::gpu();
  log.open(key, std::move(a.log_head));
  system = std::make_shared<const std::string>(std::move(sys));
  attach(data);
  timeline = std::move(tl);
  Seat s = seat_of();
  restore(s);
  memo = std::move(a.memo);
  reason = std::move(a.reason);
  watch.hold(a.elapsed);
  held_ = true;
  if (!reason.empty())
    report = stop_report(*this);
  else if (asking()) // 没停下就退出了: 在等答的 ask_human 原样接着等, 其余末步作废重来
    halt("上次在等你答问题时退出了");
  else
    cut(step(), "上次没停稳就退出了, 末步作废重来");
  return true;
}

void Mine::resume(const state::SharedData &data, Leg l) {
  assert(phase() == Phase::Pause && idle() && !timeline.empty());
  flush();
  take(std::move(l));
  assert(catalog::ready(data, setup.sc, leg.gpu));
  watch.run(now());
  depart();
  reason.clear();
  mark(Beat::Resume, brain());
  advance();
}

void Mine::answer() {
  assert(phase() == Phase::Choose);
  answer_act();
  advance();
}

// 在收的回复 / 在跑的调用 (含等研究员答的 ask_human) 作废, 停下
void Mine::cancel() {
  assert(live());
  const Step &sp = timeline.back();
  if (!refreshing()) { // 在重算的由 pause 取消, 算完的照收
    if (!sp.span.ended())
      drop("按 停止 作废了在收的回复");
    else if (sp.act && sp.act->span.running())
      abort_act();
  }
  pause("按 停止");
}

void Mine::close() {
  assert(phase() == Phase::Pause && idle());
  flush();
  held_ = false;
}

void Mine::queue(std::string m) {
  assert(held() && !m.empty());
  memo += (memo.empty() ? "" : "\n\n") + m;
  save();
}

std::string Mine::unqueue() {
  assert(held());
  std::string m = std::move(memo);
  memo.clear();
  save();
  return m;
}

void Mine::save() {
  const Tally c = tally();
  log.save(json(Archive{setup, leg, log.head(), now(), memo, reason, nullptr}),
           Summary{.sc = setup.sc,
                   .test = setup.test,
                   .steps = sent(),
                   .cands = c.staged(),
                   .weights = c.n(Verdict::Weights),
                   .adopted = adopted_of(timeline),
                   .reason = reason,
                   .brain = brain(),
                   .remark = setup.remark,
                   .elapsed = now()},
           timeline);
}

// ---- 回退 ----
Mine::Loss Mine::loss(int k) const {
  assert(phase() == Phase::Pause && k >= 1 && k <= step());
  return {.steps = step() - k + 1, .files = static_cast<int>(staged_from(k).size()), .notes = static_cast<int>(notes.filed(log.dir(), k).size())};
}

void Mine::rewind(int k) {
  assert(phase() == Phase::Pause);
  cut(k, "回退到第 " + std::to_string(k) + " 条发出前, 继续即重发");
}

// 第 k 步起作废 (落的候选文件与提的全局记录一并删), 停在第 k 条发出前
void Mine::cut(int k, std::string why) {
  assert(held_ && idle() && k >= 1 && k <= step());
  flush();
  discard(k);
  timeline.resize(static_cast<size_t>(k));
  Step &sp = timeline.back();
  if (!sp.memo.empty())
    memo = sp.memo + (memo.empty() ? "" : "\n\n" + memo), sp.memo.clear();
  unsend();
  sp.marks.clear();
  told_ = -1;
  halt(std::move(why));
}

// 末步退回待发 (插话与日志笔留着)
void Mine::unsend() {
  Step &sp = timeline.back();
  sp = Step{.user = std::move(sp.user), .memo = std::move(sp.memo), .marks = std::move(sp.marks)};
}

std::set<std::string> Mine::staged_from(int k) const { return staged_of(Steps(timeline).subspan(static_cast<size_t>(k) - 1)); }

void Mine::discard(int k) {
  for (const std::string &f : staged_from(k))
    desk.discard(f);
  notes.drop(log.dir(), k);
}

Mine::Phase Mine::phase() const {
  if (!held_)
    return Phase::None;
  if (!reason.empty())
    return Phase::Pause;
  if (refreshing())
    return Phase::Prep;
  return !timeline.back().span.ended() ? Phase::Think : asking() ? Phase::Choose
                                                                 : Phase::Act;
}

std::string Mine::hint() const { return phase() != Phase::Pause ? std::string() : hint_of(timeline, finished(timeline)); }

// =============================================================================
// 主循环与双翼轮询
// =============================================================================
void Mine::update() {
  while (std::optional<Chat::Tick> t = mind([](auto &b) { return b.poll(); }))
    heard(std::move(*t));
  const bool prep = refreshing();
  while (pump_act())
    advance();
  if (prep && !refreshing() && live())
    advance();
}

// 大脑的一拍 (两形同一种 Tick): 思考 / 正文开始 / 重来 / 收齐
void Mine::heard(Chat::Tick t) {
  if (phase() != Phase::Think)
    return;
  Step &sp = timeline.back();
  const double now_s = now();
  switch (t.step) {
  case ChatStep::Think:
    sp.think.begin(now_s);
    break;
  case ChatStep::Write:
    sp.think.end(now_s), sp.write.begin(now_s);
    break;
  case ChatStep::Restart:
    sp.think = {}, sp.write = {};
    break;
  case ChatStep::End:
    sp.think.end(now_s), sp.write.end(now_s), sp.span.end(now_s);
    got(std::move(t.out));
    break;
  }
}

// 主循环: 推进到要等的地方 (大脑回复 / 后台调用 / 研究员答) 或停下
void Mine::advance() {
  for (;;) {
    Step &sp = timeline.back();
    if (!sp.span.began()) {
      if (refresh())
        return save();
      if (sp.user.empty())
        sp.user = opening();
      return send();
    }
    if (!sp.span.ended())
      return;
    if (sp.act && !sp.act->span.ended()) {
      if (sp.act->span.running())
        return;
      if (refresh())
        return save();
      Seat s = seat_of();
      if (!open_act(s))
        return save();
      continue;
    }
    const Budget::Left l = left();
    post(sp.act ? res_msg(*sp.act, step(), setup.test, l.text) : retry_msg(sp.error, step()));
    if (finished(timeline))
      return pause("agent 宣布挖完");
    if (invalid_run(timeline) >= kMaxRetries)
      return pause("连续 " + std::to_string(kMaxRetries) + " 条回复不合协议");
    if (l.out)
      return pause("本段预算用完 (还剩 " + l.text + ")");
  }
}

// 大脑交来一条 (内置模型的回复 / 外部 agent 交的调用, 同一种 Reply): 没收成即作废本条并停下; 收成的照收 (不合协议的无调用, error = 原因)
void Mine::got(llm::Reply r) {
  if (!r.ok()) {
    const std::string why = "回复失败 (" + std::string(def(r.end).id) + (r.error.empty() ? "" : ": " + r.error) + ")";
    drop(why, std::move(r));
    return pause(why);
  }
  CallCheck c = parse_call(r.text, setup.ask);
  Step &sp = timeline.back();
  sp.span.end(now());
  sp.reply = std::move(r);
  if (c.ok())
    sp.act = Act{.call = std::move(c.call)};
  else
    sp.error = std::move(c.error);
  advance();
}

Seat Mine::seat_of() { return seat(setup.gate, log.dir(), leg.gpu); }

std::string Mine::brain() const {
  return setup.remote ? std::string("外部 agent") : std::string(def(leg.llm.backend).name) + " / " + leg.llm.model;
}

// 大脑这回是否新开一段: 它已连着收到上一步 → 不新开 (有状态的大脑只取末条); 否则新开整份. 记下它已收到本步
bool Mine::fresh() {
  const bool f = told_ != step() - 1;
  told_ = step();
  return f;
}

void Mine::post(std::string user) { timeline.push_back({.user = std::move(user)}); }

void Mine::send() {
  Step &sp = timeline.back();
  assert(!sp.span.began());
  if (!memo.empty()) {
    sp.memo += (sp.memo.empty() ? "" : "\n\n") + memo;
    memo.clear();
  }
  sp.span.begin(now());
  const bool f = fresh();
  mind([&](auto &b) { b.send({leg.llm, system, turns_of(timeline), f}); });
  save();
}

// 本条的回复作废 (没收到 / 收到一半 / 回复失败; r = 收到的那条, 须非 Ok): 原文记进日志, 本条退回待发; 大脑那段对话不再算连着
void Mine::drop(std::string why, llm::Reply r) {
  assert(!r.ok());
  mark(Beat::Drop, std::move(why), std::move(r));
  unsend();
  told_ = -1;
}

void Mine::mark(Beat k, std::string line, llm::Reply r) {
  Step &sp = timeline.back();
  const LogAt at = !sp.reply.ok() ? LogAt::Sent : sp.act && sp.act->span.ended() ? LogAt::Done
                                                                                 : LogAt::Replied;
  sp.marks.push_back({at, k, std::move(line), text::local("%H:%M:%S"), std::move(r)});
}

void Mine::pause(std::string why) {
  assert(live() && !why.empty());
  mind([](auto &b) { b.cancel(); });
  lab.cancel();
  watch.hold(now());
  halt(std::move(why));
}

// 停在 why: 记一笔停下 + 停下报告 + 存档 (停下的唯一出口)
void Mine::halt(std::string why) {
  reason = std::move(why);
  report = stop_report(*this);
  mark(Beat::Pause, reason);
  log.report(report);
  save();
}

// 本段的运行选项: 外部 agent 驱动的会话没有内置模型
void Mine::take(Leg l) {
  leg = std::move(l);
  if (setup.remote)
    leg.llm = {};
}

} // namespace agent::app
