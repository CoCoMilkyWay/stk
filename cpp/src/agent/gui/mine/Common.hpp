// Agent → Mine 页 (TabMine) 的内部件 (TabMine / mine/*.cpp 共用): 在收那步 Flow / 结局成文 / 一帧的会话折叠 Frame / 三页的数据 View + 各件入口
//   TabMine = 页签与布局; Session = 会话行; Now = 现在在干什么 + 工具用量条; Timeline = 时间线; Tables = 候选 / 全局记录 / 插话 / 回退; Refs = 特征 / 算子 / 工具表 + 本会话要求
#pragma once

#include "agent/app/Text.hpp"
#include "agent/app/session/Prompt.hpp"
#include "agent/app/tools/All.hpp"
#include "agent/gui/Common.hpp"
#include "agent/gui/TabMine.hpp"
#include "agent/gui/TaskAgent.hpp"
#include "base/text/Format.hpp"
#include "kit/table/Sheet.hpp" // sheet_sort / sheet_order: 候选表的表头排序
#include "kit/widget/Kit.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace agent::gui::detail {

// 作用域 (含开放的叶 / 算子; Mine 与 Tools 页共用一份) 锁着: Mine 页有会话, 或 Tools 页有调用在跑
inline bool scope_locked(const TaskAgentState &s) { return s.mine->held() || tools_busy(s); }

// 思考在想什么: 末个独占一行的 **小标题** / # 标题; 没有则 (live) 末个非空行的开头
constexpr size_t kTopicChars = 48;
inline std::string topic(std::string_view s, bool live) {
  std::string_view tail;
  for (size_t end = s.size(); end > 0;) {
    const size_t nl = s.rfind('\n', end - 1);
    const size_t b = nl == std::string_view::npos ? 0 : nl + 1;
    const std::string_view line = app::text::trim(s.substr(b, end - b));
    end = b == 0 ? 0 : nl;
    if (line.empty())
      continue;
    if (line.size() > 4 && line.starts_with("**") && line.ends_with("**"))
      return app::text::head(app::text::trim(line.substr(2, line.size() - 4)), kTopicChars);
    if (const size_t h = line.find_first_not_of('#'); h > 0 && h <= 6 && h < line.size() && line[h] == ' ')
      return app::text::head(app::text::trim(line.substr(h)), kTopicChars);
    if (tail.empty())
      tail = line;
  }
  return live ? app::text::head(tail, kTopicChars) : std::string();
}

// 在收那一步此刻的样子 (每帧量): 等首包 → 思考 → 正文; quiet = 多久没来新增量
constexpr double kQuietS = 20.0; // 静默超过这么久标黄
struct Flow {
  enum Stage : uint8_t { kIdle,
                         kWait,
                         kThink,
                         kWrite } stage = kIdle;
  double since = 0.0, quiet = 0.0, writing = 0.0; // 本条发出至今 / 距上个增量 / 正文已写
  std::string topic;
  bool remote = false; // 外部 agent 驱动: 只有等它交调用, 没有流
  bool stalled() const { return stage != kIdle && !remote && quiet > kQuietS; }
};
// 阶段由末步的 Span 定, 静默由镜像 s.chat_live 的增量量 (外部 agent: 恒为等)
inline Flow flow_of(TaskAgentState &s, const app::Mine &m) {
  Flow f;
  if (m.timeline.empty() || !m.timeline.back().span.running())
    return f;
  const app::Step &rd = m.timeline.back();
  if (m.remote()) {
    f.stage = Flow::kWait, f.remote = true, f.since = rd.span.len(m.now());
    return f;
  }
  const app::llm::Reply &live = s.chat_live.reply;
  const double t = m.now();
  const size_t n = live.thinking.size() + live.text.size();
  if (s.live_t < rd.span.t0)
    s.live_n = 0, s.live_t = rd.span.t0;
  if (n != s.live_n)
    s.live_n = n, s.live_t = t;
  f.since = rd.span.len(t);
  f.quiet = t - s.live_t;
  f.writing = rd.write.len(t);
  f.stage = rd.write.began() ? Flow::kWrite : rd.think.began() ? Flow::kThink
                                                               : Flow::kWait;
  if (f.stage == Flow::kThink)
    f.topic = topic(live.thinking, true);
  return f;
}
// 阶段一句 (进行时) + 用时 + 静默
inline std::string doing(const Flow &f) {
  std::string h = f.remote                  ? "等外部 agent 交调用… " + base::dur(f.since)
                  : f.stage == Flow::kWait  ? "等待首包… " + base::dur(f.since)
                  : f.stage == Flow::kThink ? "思考中… " + base::dur(f.since)
                                            : "输出中… " + base::dur(f.writing);
  if (f.stalled())
    h += " · 已 " + base::dur(f.quiet) + " 无新内容";
  return h;
}

// 在做的调用 (Act / Choose 中; 否则空)
inline const agent::app::Act *acting(const agent::app::Mine &m) { return m.phase() == Phase::Act || m.phase() == Phase::Choose ? m.acting() : nullptr; }

using Names = std::set<std::string>; // 入库的英文名

// 结局的颜色 (入库另标绿; agent 看不见的灰)
constexpr app::Per<app::Verdict, state::TaskStatus::Kind> kVerdictKinds{{{state::TaskStatus::Kind::Error, state::TaskStatus::Kind::Error, state::TaskStatus::Kind::None, state::TaskStatus::Kind::Muted, state::TaskStatus::Kind::Muted}}};
inline state::TaskStatus::Kind kind_of(const Names &in, const app::Result &r) {
  if (!r.visible)
    return state::TaskStatus::Kind::Muted;
  return r.verdict == app::Verdict::Weights && in.count(r.name) ? state::TaskStatus::Kind::Ready : kVerdictKinds[r.verdict];
}

// 结局两档 (同 Prompt 的 brief_of / detail_of): 一行 + 入库标记 / 多行 (去末换行)
inline std::string brief(const Names &in, const app::Result &r) { return brief_of(r) + (in.count(r.name) ? " · 已入库" : ""); }
inline std::string detail_text(const app::Result &r) {
  std::string s = detail_of(r);
  while (!s.empty() && s.back() == '\n')
    s.pop_back();
  return s;
}

// 一个候选文件的结局: 一行, 悬浮看全文
inline void res_line(const Names &in, const app::Result &r) {
  wrapped(color(kind_of(in, r)), brief(in, r));
  tip_long([&] { return detail_text(r); });
}

// 标题的列宽 (英文名 / 中文名 / 两段用时 各取最宽的, 各条对齐)
struct Cols {
  float id = 0.0f, cn = 0.0f, took = 0.0f; // took = 一段用时的宽
};

// 一帧的会话折叠 (帧首折一次, 各处只读): 账本 / 入库的 / 本会话落的候选 + 在收那步的样子 + 标题列宽
struct Frame {
  app::Tally all;
  Names adopted, staged;
  Flow flow;
  Cols cols;
};

// 特征 / 算子 / 候选 三页的数据 = 候选台 Desk (会话中候选随评估实时更新). 无会话时随作用域重绑; 绑不上 (该层无可搜持有期 / 评估在收尾) = 空表
// 全局记录不随作用域, 随候选台的候选目录 (自检的 / 正式的) 读
struct View {
  const agent::app::Context &ctx;
  const std::vector<app::Result> &results;
  const Names &adopted;
  const Names &staged; // 本会话落了文件的候选
  bool test;           // 候选与全局记录是自检会话的 (agent/test 目录)
  agent::app::Notes &notes;
  const agent::app::Desk &desk;
};

// ---- 各件入口 (实现: mine/Session.cpp · Now.cpp · Timeline.cpp · Tables.cpp · Refs.cpp) ----
void session_row(const state::SharedData &data, TaskAgentState &s, const app::Scope &active_sc);
ImVec4 tool_col(agent::app::Tool t);
void now_row(TaskAgentState &s, const agent::app::Mine &m, const Flow &f, const app::Tally &all);
Cols cols_of();
void timeline_panel(TaskAgentState &s, agent::app::Mine &m, const Frame &fr, bool to_end, float bottom);
View view_of(const state::SharedData &data, TaskAgentState &s, const app::Scope &sc, const Frame &fr);
void results_table(TaskAgentState &s, const View &v);
void notes_table(TaskAgentState &s, const View &v, agent::app::NoteKind k);
float memo_height(const agent::app::Mine &m);
void memo_bar(TaskAgentState &s, agent::app::Mine &m);
void rewind_modal(TaskAgentState &s, agent::app::Mine &m);
void leaves_panel(TaskAgentState &s, app::Scope &sc, const agent::app::Context &c, bool locked);
void ops_panel(TaskAgentState &s, app::Scope &sc, const agent::app::Context &c, bool locked);
void tools_panel(TaskAgentState &s);
void remark_panel(TaskAgentState &s, const agent::app::Mine &m);

} // namespace agent::gui::detail
