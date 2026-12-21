// Mine 页 — 见头文件; 内部件见 mine/Common.hpp
#include "agent/gui/TabMine.hpp"

#include "agent/gui/mine/Common.hpp"

namespace agent::gui {

using namespace detail;

// 会话换了 (不论哪个入口开的 / 载入的): 清上下文缓存 / prompt 模式 / 各步的高, 本会话要求折起, 过程页从头钉底 (不覆写 ui.json 的默认作用域)
void follow(TaskAgentState &s) {
  const agent::app::Mine &m = *s.mine;
  const std::string dir = m.held() ? m.log.dir() : std::string();
  if (dir == s.seen_dir)
    return;
  s.seen_dir = dir;
  s.ctx.clear(), s.raw.clear(), s.step_h.clear();
  if (dir.empty())
    return;
  s.msg.clear();
  s.fold_remark = true, s.pinned = true;
}

// 过程 (本会话要求 + 全宽时间线 + 插话栏) / 因子 (候选表) / 发现 · 反馈 · 特征申请 · 工具申请 (全局记录) / 特征 · 算子 (随作用域) / 工具 (固定); 过程之外不必开会话;
// 刚进 Choose 切回过程并滚到底 (问题在那); 回退确认框浮在页上. 大脑是大模型还是外部 agent, 这里都一样
void render_tab_mine(state::SharedData &data, TaskAgentState &s) {
  agent::app::Mine &m = *s.mine;
  app::Scope shown = m.held() ? m.setup.sc : s.opt.sc;
  app::Scope &sc = m.held() ? shown : s.opt.sc;
  scope_row(data, sc, s.pool_rows, m.desk, scope_locked(s));
  session_row(data, s, sc);
  follow(s);
  m.chat.live(s.chat_live);
  m.lab.live(s.lab_live);
  const Frame fr{.all = m.tally(), .adopted = adopted_of(m.timeline), .staged = staged_of(m.timeline), .flow = flow_of(s, m), .cols = cols_of()};
  now_row(s, m, fr.flow, fr.all);
  ImGui::Separator();
  const Phase ph = m.phase();
  const bool to_choose = ph == Phase::Choose && s.seen_phase != Phase::Choose;
  s.seen_phase = ph;
  if (!ImGui::BeginTabBar("##mine_tabs"))
    return;
  if (ImGui::BeginTabItem("过程###flow", nullptr, to_choose || s.jump ? ImGuiTabItemFlags_SetSelected : ImGuiTabItemFlags_None)) {
    remark_panel(s, m);
    timeline_panel(s, m, fr, to_choose, memo_height(m));
    memo_bar(s, m);
    ImGui::EndTabItem();
  }
  const View v = view_of(data, s, sc, fr);
  const std::string factors = "因子 (" + std::to_string(v.results.size()) + ")###factors";
  if (ImGui::BeginTabItem(factors.c_str())) {
    results_table(s, v);
    ImGui::EndTabItem();
  }
  for (const agent::app::NoteKind k : agent::app::kVals<agent::app::NoteKind>) {
    const std::string label = std::string(app::def(k).cn()) + " (" + std::to_string(v.notes.of(k).size()) + ")###" + app::def(k).id;
    if (ImGui::BeginTabItem(label.c_str())) {
      notes_table(s, v, k);
      ImGui::EndTabItem();
    }
  }
  const app::Open &leaves_open = sc.leaves_of(v.ctx.level);
  int leaves_n = 0, leaves_on = 0, ops_on = 0;
  for (const app::Leaf &l : v.ctx.all_leaves)
    if (sc.has(l.src))
      ++leaves_n, leaves_on += leaves_open.has(l.code);
  for (const agent::app::Op &o : v.ctx.all_ops)
    ops_on += sc.ops.has(o.name);
  const std::string leaves = "特征 (" + std::to_string(leaves_on) + "/" + std::to_string(leaves_n) + ")###leaves";
  const std::string ops = "算子 (" + std::to_string(ops_on) + "/" + std::to_string(v.ctx.all_ops.size()) + ")###ops";
  if (ImGui::BeginTabItem(leaves.c_str())) {
    leaves_panel(s, sc, v.ctx, scope_locked(s));
    ImGui::EndTabItem();
  }
  if (ImGui::BeginTabItem(ops.c_str())) {
    ops_panel(s, sc, v.ctx, scope_locked(s));
    ImGui::EndTabItem();
  }
  const std::string tools = "工具 (" + std::to_string(agent::app::kNum<agent::app::Tool>) + ")###tools";
  if (ImGui::BeginTabItem(tools.c_str())) {
    tools_panel(s);
    ImGui::EndTabItem();
  }
  ImGui::EndTabBar();
  rewind_modal(s, m);
}

} // namespace agent::gui
