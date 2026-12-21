// Agent → Mine 页: 时间线 (与 agent 的全部交互, 一件一条)
#include "agent/gui/mine/Common.hpp"

#include "agent/app/tools/eval_factor/EvalFactor.hpp"
#include "agent/app/tools/registry/Registry.hpp"

namespace agent::gui::detail {

// ---- 时间线 = 与 agent 的全部交互, 一件一条 ----
// 条目: 工具调用 (agent 的回复 → 执行 → 交回的 prompt) 与流程 (开场 / 插话 / 不合协议 / 待发 · 等回复 / 停下 / 继续 / 作废回复), 同一种格式:
// 标题一行 = 英文名 · 中文名 · 思考用时 (agent 拿到上一条到交来本调用) · 执行用时 (本调用) · 一行结论, 一律折叠; 展开 = 底色略异的区块, 右端切换 展示 (人读的) / prompt (与 agent 往来的原文)
constexpr ImGuiTreeNodeFlags kNode = ImGuiTreeNodeFlags_SpanAvailWidth | ImGuiTreeNodeFlags_DrawLinesFull;
constexpr ImGuiTreeNodeFlags kEntry = kNode | ImGuiTreeNodeFlags_AllowOverlap;
constexpr size_t kCallChars = 96; // 调用原文在一行结论里的字数
constexpr float kTint = 0.10f;    // 展开区块的底色 = 条目色的这么多不透明度

// 两段用时的色: 思考 = 大脑 (紫) / 执行 = 系统 (蓝)
constexpr ImVec4 kColThink(0.72f, 0.6f, 0.9f, 0.85f), kColRun(0.5f, 0.7f, 0.95f, 0.85f);

// 流程条目的色 (工具条目用工具色; 待发 / 等回复用状态色)
constexpr ImVec4 kColStart(0.95f, 0.55f, 0.75f, 1.0f), kColMemo(0.95f, 0.85f, 0.35f, 1.0f), kColRetry(0.95f, 0.35f, 0.35f, 1.0f), kColBeat(0.9f, 0.9f, 0.9f, 1.0f),
    kColDrop(0.85f, 0.45f, 0.45f, 1.0f);
enum class Lane : uint8_t { Start,
                            Memo,
                            Retry,
                            Send,
                            Reply };
struct LaneDef {
  const char *id, *cn;
};
constexpr LaneDef kLanes[] = {{"start", "开场"}, {"memo", "插话"}, {"retry", "不合协议"}, {"send", "待发"}, {"reply", "等回复"}};
AGENT_ROWS(Lane, kLanes, Reply);
Cols cols_of() {
  Cols c;
  const auto fit = [](float &w, const char *s) { w = std::max(w, ImGui::CalcTextSize(s).x); };
  for (const agent::app::Tool t : agent::app::kVals<agent::app::Tool>)
    fit(c.id, app::def(t).id), fit(c.cn, app::def(t).cn);
  for (const agent::app::Beat b : agent::app::kVals<agent::app::Beat>)
    fit(c.id, app::def(b).id), fit(c.cn, app::def(b).cn);
  for (const Lane l : agent::app::kVals<Lane>)
    fit(c.id, app::def(l).id), fit(c.cn, app::def(l).cn);
  fit(c.took, "00m00s");
  return c;
}

struct Head {
  ImVec4 col; // 条目色: 英文名 / 中文名 / 展开底色
  const char *id, *cn;
  std::string think, run, line; // 思考用时 / 执行用时 / 一行结论 (空 = 不写)
  ImVec4 tone;                  // 结论的色 (状态)
  std::string tip;              // 悬浮看的全文 (空 = 无)
};

// 区块: 内容画在上层, 量出高后在下层铺底色 (内容里的表 / 图各用各的分层, 不相扰)
template <class F>
void tinted(const ImVec4 &col, F &&f) {
  const ImGuiStyle &st = ImGui::GetStyle();
  ImDrawList *dl = ImGui::GetWindowDrawList();
  ImDrawListSplitter split;
  split.Split(dl, 2);
  split.SetCurrentChannel(dl, 1);
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const float x1 = p0.x + ImGui::GetContentRegionAvail().x;
  ImGui::SetCursorPosY(ImGui::GetCursorPosY() + st.FramePadding.y);
  ImGui::Indent(st.FramePadding.x);
  ImGui::BeginGroup();
  f();
  ImGui::EndGroup();
  ImGui::Unindent(st.FramePadding.x);
  const float y1 = ImGui::GetItemRectMax().y + st.FramePadding.y;
  split.SetCurrentChannel(dl, 0);
  dl->AddRectFilled(p0, ImVec2(x1, y1), ImGui::GetColorU32(ImVec4(col.x, col.y, col.z, kTint)), st.FrameRounding);
  split.Merge(dl);
  ImGui::Dummy(ImVec2(0.0f, st.FramePadding.y));
}

// 一条: 标题行 (树节点) + 展开的区块 (按模式画 human() / prompt()). k = 右键回退到第几步 (0 = 不可回退); now = 当前一步 (点状态行跳到它)
template <class Human, class Prompt>
void entry(TaskAgentState &s, const agent::app::Mine &m, const Cols &c, const Head &h, int k, bool now, Human &&human, Prompt &&prompt) {
  const ImGuiStyle &st = ImGui::GetStyle();
  const float x0 = ImGui::GetCursorPosX(), right = x0 + ImGui::GetContentRegionAvail().x;
  const bool open = ImGui::TreeNodeEx("##e", kEntry);
  const ImGuiID id = ImGui::GetItemID();
  const bool editable = k > 0 && m.phase() == Phase::Pause && m.idle();
  if (ImGui::IsItemHovered() && !ImGui::IsPopupOpen("##rewind_menu")) {
    const std::string why = "右键: 从这一条重来 (丢这一步的回复与调用及其后各步, 继续即重发这条消息)";
    const std::string t = editable ? h.tip + (h.tip.empty() ? "" : "\n\n") + why : h.tip;
    if (!t.empty())
      tip_long(t);
  }
  if (editable && ImGui::BeginPopupContextItem("##rewind_menu")) {
    ImGui::TextDisabled("%s · 回退", agent::app::step_tag(k).c_str());
    if (ImGui::MenuItem(("从 " + agent::app::step_tag(k) + " 重来…").c_str()))
      s.rewind = {.k = k, .loss = m.loss(k), .open = true};
    ImGui::EndPopup();
  }
  if (s.jump && now)
    ImGui::SetScrollHereY(0.0f);
  const float sp = st.ItemInnerSpacing.x * 2.0f, x = x0 + ImGui::GetTreeNodeToLabelSpacing(), xl = x + c.id + c.cn + 2.0f * c.took + 4.0f * sp;
  ImGui::SameLine(x);
  ImGui::TextColored(h.col, "%s", h.id);
  ImGui::SameLine(x + c.id + sp);
  ImGui::TextColored(h.col, "%s", h.cn);
  ImGui::SameLine(x + c.id + c.cn + 2.0f * sp);
  ImGui::TextColored(kColThink, "%s", h.think.c_str());
  ImGui::SameLine(x + c.id + c.cn + c.took + 3.0f * sp);
  ImGui::TextColored(kColRun, "%s", h.run.c_str());
  constexpr const char *kModes[] = {"展示", "prompt"};
  const float modes = ImGui::CalcTextSize(kModes[0]).x + ImGui::CalcTextSize(kModes[1]).x + 4.0f * st.FramePadding.x + st.ItemSpacing.x;
  const float xr = open ? right - modes : right;
  ImGui::SameLine(xl);
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::PushClipRect(p, ImVec2(p.x + std::max(0.0f, xr - xl - sp), p.y + ImGui::GetTextLineHeight()), true);
  ImGui::TextColored(h.tone, "%s", h.line.c_str());
  ImGui::PopClipRect();
  if (!open)
    return;
  const bool raw = s.raw.contains(id);
  ImGui::SameLine(xr);
  for (int i = 0; i < 2; ++i) {
    if (i)
      ImGui::SameLine();
    const bool on = raw == (i == 1);
    ImGui::PushStyleColor(ImGuiCol_Button, ImGui::GetStyleColorVec4(on ? ImGuiCol_ButtonActive : ImGuiCol_FrameBg));
    if (ImGui::SmallButton(kModes[i]) && !on) {
      if (raw)
        s.raw.erase(id);
      else
        s.raw.insert(id);
    }
    ImGui::PopStyleColor();
  }
  tinted(h.col, [&] { raw ? prompt() : human(); });
  ImGui::TreePop();
}

// prompt 模式的一段原文: 标签 · 字数 + 复制, 文本框
void raw_part(const char *id, const std::string &label, const std::string &body, bool tail = false) {
  ImGui::PushID(id);
  ImGui::TextDisabled("%s · %s", label.c_str(), chars(body).c_str());
  copy_btn("复制", body);
  box(body.empty() ? std::string("(空)") : body, false, kBoxLines, tail);
  ImGui::PopID();
}

// agent 在第 i 步看到的完整上下文 (system 之外; 新开一段对话时整份给, 连着时只给本条): 照时间线现算, 展开时算一次 (时间线变了重算)
void ctx_block(TaskAgentState &s, const agent::app::Mine &m, size_t i) {
  const bool open = ImGui::TreeNodeEx("context", ImGuiTreeNodeFlags_None, "agent 看到的完整上下文 (远处折成结论; system 之外)");
  if (!open) {
    s.ctx.erase(i);
    return;
  }
  const app::Step &sp = m.timeline[i];
  const auto sig = std::tuple(m.timeline.size(), sp.span.t0, sp.user.size(), sp.memo.size());
  TaskAgentState::Ctx &c = s.ctx[i];
  if (c.body.empty() || c.sig != sig)
    c = {sig, app::llm::flat(turns_of(app::Steps(m.timeline).first(i + 1)))};
  copy_btn("复制##context", c.body);
  box(c.body, false, kBoxLines, false);
  ImGui::TreePop();
}

// 第 i 步与 agent 的往来 (prompt 模式): 回复用时与 token · 它看到的上下文 · 思考 · 回复原文 · 交回的 prompt (下一条消息, 含插话与下一步)
void exch(TaskAgentState &s, const agent::app::Mine &m, size_t i) {
  const app::Step &sp = m.timeline[i];
  const app::llm::Reply &r = sp.reply;
  std::string line = "回复用时 " + base::dur(sp.span.len(m.now())) + (sp.think.began() ? " (思考 " + base::dur(sp.think.len(m.now())) + ")" : "");
  if (r.usage.prompt > 0)
    line += " · token 输入 " + base::count(r.usage.prompt) + " (缓存 " + base::count(r.usage.cached) + ") / 输出 " + base::count(r.usage.completion);
  ImGui::TextDisabled("%s", line.c_str());
  ctx_block(s, m, i);
  if (!r.thinking.empty())
    raw_part("think", "思考", r.thinking);
  raw_part("reply", "回复", r.text);
  if (i + 1 == m.timeline.size()) {
    wrapped_dim(sp.act ? "调用做完即把结果交回" : "重交要求随下一条交回");
    return;
  }
  const app::Step &nx = m.timeline[i + 1];
  raw_part("back", std::string(nx.span.began() ? "交回的 prompt · " : "待交回的 prompt · ") + app::def(msg_of(m.timeline, i + 1)).cn + (nx.memo.empty() ? "" : " · 附插话"), text_of(nx));
}

// 调用用了多久 (后台分段的逐段写, 如 eval_factor 的 Search / Run)
std::string took(const agent::app::Act &a, double t) {
  if (a.laps.empty())
    return base::dur(a.span.len(t));
  std::string s;
  for (const agent::app::Lap &l : a.laps)
    s += (s.empty() ? "" : " · ") + std::string(app::def(l.step).name) + " " + base::dur(l.span.len(t));
  return s;
}

// 第 i 步的工具调用: 结论 = 结果的一行 (回测接结局色, 入库另标); 在问的 ask_human 展开即答题. 返回 = 按了交答案
bool call_entry(TaskAgentState &s, agent::app::Mine &m, const Frame &fr, size_t i) {
  const Names &adopted = fr.adopted;
  agent::app::Act &a = *m.timeline[i].act;
  const double t = m.now();
  const bool last = i + 1 == m.timeline.size(), edit = last && m.phase() == Phase::Choose;
  const agent::app::TrialRes *k = as<agent::app::Tool::EvalFactor>(a);
  const agent::app::ToolMeta &meta = app::def(a.call.tool);
  const std::string full = a.call.text(), call = app::text::head(full, kCallChars);
  const std::string what = app::text::flat(!a.out.title.empty() ? a.out.title : a.out.res ? a.out.res->title
                                                                                          : call);
  Head h{tool_col(a.call.tool), meta.id, meta.cn, base::dur(m.timeline[i].span.len(t)), a.span.began() ? base::dur(a.span.len(t)) : std::string(), what, color(state::TaskStatus::Kind::None),
         full + "\n\n思考 " + base::dur(m.timeline[i].span.len(t)) + " (agent 拿到上一条到交来本调用)" + (a.span.began() ? " · 执行 " + took(a, t) : std::string())};
  if (a.span.ended()) {
    if (!a.out.ok && a.out.title.empty())
      h.line = "没做成: " + std::string(app::text::first_line(a.out.text));
    if (k && adopted.count(k->st.res.name))
      h.line += " · 已入库";
    h.tone = color(k ? kind_of(adopted, k->st.res) : a.out.ok ? state::TaskStatus::Kind::None
                                                              : state::TaskStatus::Kind::Warn);
  } else if (edit) {
    h.line = "等你答 · " + what, h.tone = color(state::TaskStatus::Kind::Warn);
  } else if (a.span.running() && m.live()) {
    h.line = doing_text(a, s.lab_live.frac) + " · " + what, h.tone = color(state::TaskStatus::Kind::Busy);
  } else {
    h.run = m.live() ? "排队" : "未做", h.tone = color(state::TaskStatus::Kind::Muted);
  }
  bool start = false;
  entry(
      s, m, fr.cols, h, static_cast<int>(i) + 1, last,
      [&] {
        if (edit)
          start = edit_asked(as<agent::app::Tool::AskHuman>(a)->asked);
        else if (a.out.res)
          a.out.res->draw();
        else if (a.span.ended())
          box(a.out.text, false, kBoxLines, false);
        else
          wrapped_dim(h.line);
      },
      [&] { exch(s, m, i); });
  return start;
}

// 第 i 步的回复不合协议: 展示 = 不合之处; prompt = 原回复与交回的重交要求
void retry_entry(TaskAgentState &s, const agent::app::Mine &m, const Cols &c, size_t i) {
  const app::Step &sp = m.timeline[i];
  const Head h{kColRetry, app::def(Lane::Retry).id, app::def(Lane::Retry).cn, base::dur(sp.span.len(m.now())), "", std::string(app::text::first_line(sp.error)), color(state::TaskStatus::Kind::Error), sp.error};
  entry(s, m, c, h, static_cast<int>(i) + 1, i + 1 == m.timeline.size(), [&] { wrapped(color(state::TaskStatus::Kind::Error), sp.error); }, [&] { exch(s, m, i); });
}

// 末步还没交来回复: 待发 (停着, 按继续发出) / 等回复 (思考 / 正文随收随显)
void wait_entry(TaskAgentState &s, const agent::app::Mine &m, const Frame &fr, size_t i) {
  const Cols &c = fr.cols;
  const Flow &f = fr.flow;
  const app::Step &sp = m.timeline[i];
  const app::llm::Reply &live = s.chat_live.reply;
  const std::string sent = text_of(sp), kind = app::def(msg_of(m.timeline, i)).cn;
  if (!sp.span.began()) {
    const Head h{color(state::TaskStatus::Kind::Warn), app::def(Lane::Send).id, app::def(Lane::Send).cn, "", "", kind + " · " + chars(sent) + (m.live() ? "" : " · 按 继续 发出"),
                 color(state::TaskStatus::Kind::Warn), ""};
    entry(s, m, c, h, static_cast<int>(i) + 1, true, [&] { wrapped_dim("这条消息还没发给 agent (" + kind + "); 原文见 prompt"); }, [&] { raw_part("send", "待发的 prompt", sent); });
    return;
  }
  const Head h{color(f.stalled() ? state::TaskStatus::Kind::Warn : state::TaskStatus::Kind::Busy), app::def(Lane::Reply).id, app::def(Lane::Reply).cn, base::dur(f.since), "",
               doing(f) + (f.topic.empty() ? "" : " · " + f.topic), color(f.stalled() ? state::TaskStatus::Kind::Warn : state::TaskStatus::Kind::Busy), ""};
  const auto stream = [&] {
    if (!live.thinking.empty())
      raw_part("think", "思考", live.thinking, true);
    if (!live.text.empty())
      raw_part("text", "正文", live.text, true);
  };
  entry(
      s, m, c, h, static_cast<int>(i) + 1, true,
      [&] {
        if (live.thinking.empty() && live.text.empty())
          wrapped_dim(doing(f));
        stream();
      },
      [&] {
        ctx_block(s, m, i);
        raw_part("send", "发出的 prompt · " + kind + (sp.memo.empty() ? "" : " · 附插话"), sent);
        stream();
      });
}

// 开场: 系统提示 + 首条 (自检会话的首条; 本会话要求附在末尾)
void start_entry(TaskAgentState &s, const agent::app::Mine &m, const Cols &c) {
  const app::Step &sp = m.timeline.front();
  const agent::app::Mine::Setup &st = m.setup;
  assert(m.system && "开会话即有系统提示");
  const std::string scope = std::string(st.test ? "自检 · " : "") + app::catalog::label(st.sc) + " · 近 " + std::to_string(st.sc.years) + " 年 · " + m.brain();
  const Head h{kColStart, app::def(Lane::Start).id, app::def(Lane::Start).cn, "", "", scope + (st.remark.empty() ? "" : " · 要求: " + app::text::flat(st.remark)), color(state::TaskStatus::Kind::None),
               st.remark};
  entry(
      s, m, c, h, 1, false,
      [&] {
        wrapped(scope + " · " + (st.ask ? "可提问" : "不提问"));
        wrapped_dim("系统提示 " + chars(*m.system) + " · 首条 " + chars(sp.user) + "; 原文见 prompt");
        if (!st.remark.empty())
          wrapped("本会话要求: " + st.remark);
      },
      [&] {
        raw_part("system", "系统提示 (system)", *m.system);
        raw_part("first", std::string(st.test ? "自检首条" : "首条") + " (user)", sp.user);
      });
}

// 研究员插话: 随第 i 条消息发出
void memo_entry(TaskAgentState &s, const agent::app::Mine &m, const Cols &c, size_t i) {
  const std::string &memo = m.timeline[i].memo;
  const Head h{kColMemo, app::def(Lane::Memo).id, app::def(Lane::Memo).cn, "", "", app::text::flat(memo), color(state::TaskStatus::Kind::None), memo};
  entry(s, m, c, h, static_cast<int>(i) + 1, false, [&] { wrapped(memo); }, [&] { raw_part("memo", "附在消息末尾", agent::app::memo_text(memo)); });
}

// 停下汇总 (停着时末一笔停下的展示): 继续会做什么 + 计数 + 本会话有参数组的候选 (入库的在前, 再按 score (中位窗目标) 降序; 先列 kSummaryRows 个, 其余折起)
constexpr size_t kSummaryRows = 5;
void summary_block(const agent::app::Mine &m, const Frame &fr) {
  const app::Tally &c = fr.all;
  const Names &in = fr.adopted;
  std::vector<const app::Result *> hits;
  for (const app::Step &sp : m.timeline)
    if (const agent::app::TrialRes *k = sp.act ? as<agent::app::Tool::EvalFactor>(*sp.act) : nullptr; k && k->st.res.verdict == app::Verdict::Weights)
      hits.push_back(&k->st.res);
  std::stable_sort(hits.begin(), hits.end(), [&](const app::Result *a, const app::Result *b) {
    const bool ia = in.count(a->name) > 0, ib = in.count(b->name) > 0;
    return ia != ib ? ia : a->best()->score > b->best()->score;
  });
  wrapped(color(state::TaskStatus::Kind::Ready), m.reason + " · +" + base::dur(m.now()));
  wrapped_dim("按 继续 = " + m.hint() + "; 右键某一条的标题可回退到那一步; 关闭 = 放下这段 (已存盘, 可再载入)");
  ImGui::TextDisabled("%zu 步 · 调用 %d%s · 候选 %d · 有参数组 %d · 提交 %d · 入库 %d", m.timeline.size(), c.n(), c.n() ? (" (" + c.by_cat() + ")").c_str() : "", c.staged(),
                      c.n(app::Verdict::Weights), c.submitted, c.adopted);
  const auto row = [&](size_t i) {
    const app::Result &r = *hits[i];
    ImGui::Bullet();
    ImGui::TextColored(kit::theme::kAcc, "%s  %s", r.name.c_str(), r.name_cn.c_str());
    ImGui::SameLine();
    res_line(in, r);
  };
  for (size_t i = 0; i < std::min(hits.size(), kSummaryRows); ++i)
    row(i);
  if (hits.size() > kSummaryRows && ImGui::TreeNodeEx("more", kNode, "其余 %zu 个", hits.size() - kSummaryRows)) {
    for (size_t i = kSummaryRows; i < hits.size(); ++i)
      row(i);
    ImGui::TreePop();
  }
}

// 流程的一笔 (停下 / 继续 / 作废的回复): 展示 = 一行 (停着时末一笔停下 = 停下汇总); prompt = 日志里的一节 (作废的回复原文在这)
void beat_entry(TaskAgentState &s, const agent::app::Mine &m, const Frame &fr, int n, const agent::app::LogMark &x, bool cur) {
  const bool drop = x.kind == agent::app::Beat::Drop;
  const Head h{drop ? kColDrop : kColBeat, app::def(x.kind).id, app::def(x.kind).cn, "", "", app::text::flat(x.line),
               color(drop ? state::TaskStatus::Kind::Error : cur ? state::TaskStatus::Kind::Ready
                                                                 : state::TaskStatus::Kind::None),
               x.line};
  entry(
      s, m, fr.cols, h, 0, false,
      [&] {
        if (cur)
          summary_block(m, fr);
        else
          wrapped(h.tone, x.line);
      },
      [&] {
        raw_part("md", "日志里的一节", mark_log(n, x));
        if (cur)
          raw_part("report", "停下报告", m.report);
      });
}

// 停着时末一笔 (按画的次序: 各步 发出后的笔 → 本步 → 回复 / 调用后的笔) 若是停下, 它的位置 (步, 笔); 否则无
std::optional<std::pair<size_t, size_t>> pause_at(const agent::app::Mine &m) {
  if (m.phase() != Phase::Pause)
    return std::nullopt;
  for (size_t i = m.timeline.size(); i-- > 0;) {
    const std::vector<agent::app::LogMark> &ms = m.timeline[i].marks;
    std::optional<size_t> at;
    for (size_t j = 0; j < ms.size(); ++j)
      if (ms[j].at != agent::app::LogAt::Sent || !at || ms[*at].at == agent::app::LogAt::Sent)
        at = j;
    if (at)
      return ms[*at].kind == agent::app::Beat::Pause ? std::optional(std::pair(i, *at)) : std::nullopt;
  }
  return std::nullopt;
}

// 过程: 全会话的交互流, 一件一条; 一步一块 (culled: 视野外的步只占位, 末步恒画). 钉在底部时跟新内容走; 放开后右下角给 "回到最新". bottom = 底下留给插话栏的高
void timeline_panel(TaskAgentState &s, agent::app::Mine &m, const Frame &fr, bool to_end, float bottom) {
  ImGui::BeginChild("##flow", ImVec2(0, -bottom), false);
  const float y = ImGui::GetScrollY();
  if (to_end || y >= ImGui::GetScrollMaxY() - 2.0f)
    s.pinned = true;
  else if (y < s.flow_y - 0.5f)
    s.pinned = false;
  if (ImGui::IsWindowHovered(ImGuiHoveredFlags_ChildWindows) && ImGui::IsMouseClicked(ImGuiMouseButton_Left))
    s.pinned = false; // 点开合 = 在读: 不把读的地方拖走
  bool start = false;
  if (m.phase() == Phase::None) {
    ImGui::TextDisabled("选好作用域按 新建 (或载入存过的): 系统把规则与工具表打包发给 agent, 它每条回复交一个工具调用 (看数据 / 回测 / 提交), 系统执行后把结果交回");
  } else {
    const Cols &c = fr.cols;
    const std::optional<std::pair<size_t, size_t>> cur = pause_at(m);
    const size_t n = m.timeline.size();
    s.step_h.resize(n);
    for (size_t i = 0; i < n; ++i) {
      const app::Step &sp = m.timeline[i];
      const auto beats = [&](bool sent) {
        for (size_t j = 0; j < sp.marks.size(); ++j)
          if ((sp.marks[j].at == agent::app::LogAt::Sent) == sent) {
            ImGui::PushID(static_cast<int>(j));
            beat_entry(s, m, fr, static_cast<int>(i) + 1, sp.marks[j], cur == std::pair(i, j));
            ImGui::PopID();
          }
      };
      ImGui::PushID(static_cast<int>(i));
      culled(s.step_h[i], i + 1 == n, [&] {
        if (i == 0) {
          ImGui::PushID("start");
          start_entry(s, m, c);
          ImGui::PopID();
        }
        if (!sp.memo.empty()) {
          ImGui::PushID("memo");
          memo_entry(s, m, c, i);
          ImGui::PopID();
        }
        ImGui::PushID("sent");
        beats(true);
        ImGui::PopID();
        ImGui::PushID("main");
        if (sp.act)
          start |= call_entry(s, m, fr, i);
        else if (!sp.error.empty())
          retry_entry(s, m, c, i);
        else
          wait_entry(s, m, fr, i);
        ImGui::PopID();
        ImGui::PushID("after");
        beats(false);
        ImGui::PopID();
      });
      ImGui::PopID();
    }
  }
  if (start) {
    m.answer();
    s.pinned = true;
  }
  if (s.jump)
    s.jump = false, s.pinned = false;
  else if (s.pinned)
    ImGui::SetScrollHereY(1.0f);
  const bool behind = !s.pinned && ImGui::GetScrollY() < ImGui::GetScrollMaxY() - 2.0f;
  const ImVec2 corner(ImGui::GetWindowPos().x + ImGui::GetWindowWidth() - ImGui::GetStyle().ScrollbarSize, ImGui::GetWindowPos().y + ImGui::GetWindowHeight());
  s.flow_y = ImGui::GetScrollY();
  ImGui::EndChild();
  // 浮在时间线右下角 (单开子窗口: 叠在内容上也点得到); 点了下一帧钉回底部
  if (behind) {
    const ImGuiStyle &st = ImGui::GetStyle();
    const char *label = "回到最新";
    const ImVec2 size(ImGui::CalcTextSize(label).x + 2.0f * st.FramePadding.x, ImGui::GetFrameHeight());
    ImGui::SetCursorScreenPos(ImVec2(corner.x - size.x - st.WindowPadding.x, corner.y - size.y - st.WindowPadding.y));
    ImGui::BeginChild("##latest", size, ImGuiChildFlags_None, ImGuiWindowFlags_NoScrollbar | ImGuiWindowFlags_NoBackground);
    if (ImGui::Button(label))
      s.pinned = true;
    ImGui::EndChild();
  }
}

} // namespace agent::gui::detail
