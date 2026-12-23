// Mine 页 — 内部件见 mine/Common.hpp
#include "agent/gui/tab/TabMine.hpp"

#include "agent/gui/tab/mine/Common.hpp"

namespace agent::gui {

using namespace detail;

// 会话换了 (不论哪个入口开的 / 载入的): 清上下文缓存 / prompt 模式 / 各步的高, 本会话要求折起, 过程页从头钉底 (不覆写 ui.json 的默认作用域)
void follow(const app::Mine &m, TabMineState &ui) {
  const std::string dir = m.held() ? m.log.dir() : std::string();
  if (dir == ui.seen_dir)
    return;
  ui.seen_dir = dir;
  ui.ctx.clear(), ui.raw.clear(), ui.step_h.clear();
  if (dir.empty())
    return;
  ui.msg.clear();
  ui.fold_remark = true, ui.pinned = true;
}

// 过程 (本会话要求 + 全宽时间线 + 插话栏) / 因子 (候选表) / 发现 · 反馈 · 特征申请 · 工具申请 (全局记录) / 特征 · 算子 (随作用域) / 工具 (固定); 过程之外不必开会话;
// 刚进 Choose 切回过程并滚到底 (问题在那); 回退确认框浮在页上. 大脑是大模型还是外部 agent, 这里都一样
void render_tab_mine(state::SharedData &data, Workspace &workspace, bool tools_running, TabMineState &ui) {
  app::Mine &m = *workspace.mine;
  const auto scope_locked = [&] { return m.held() || tools_busy(workspace, tools_running); };
  agent::Scope shown = m.held() ? m.setup.sc : workspace.opt.sc;
  agent::Scope &sc = m.held() ? shown : workspace.opt.sc;
  scope_row(data, sc, ui.pools, m.desk, scope_locked());
  session_row(data, workspace, sc, tools_running, ui);
  follow(m, ui);
  m.chat.live(ui.chat_live);
  m.lab.live(ui.lab_live);
  const Frame fr{.all = m.tally(), .flow = flow_of(ui, m), .cols = cols_of()};
  now_row(ui, m, fr.flow, fr.all);
  ImGui::Separator();
  const Phase ph = m.phase();
  const bool to_choose = ph == Phase::Choose && ui.seen_phase != Phase::Choose;
  ui.seen_phase = ph;
  if (!ImGui::BeginTabBar("##mine_tabs"))
    return;
  if (ImGui::BeginTabItem("过程###flow", nullptr, to_choose || ui.jump ? ImGuiTabItemFlags_SetSelected : ImGuiTabItemFlags_None)) {
    remark_panel(ui, m);
    timeline_panel(ui, m, fr, to_choose, memo_height(m));
    memo_bar(ui, m);
    ImGui::EndTabItem();
  }
  const View v = view_of(data, m, sc, fr);
  const std::string factors = "因子 (" + std::to_string(v.results.size()) + ")###factors";
  if (ImGui::BeginTabItem(factors.c_str())) {
    results_table(ui, v);
    ImGui::EndTabItem();
  }
  for (const agent::NoteKind k : agent::kVals<agent::NoteKind>) {
    const std::string label = std::string(agent::def(k).cn()) + " (" + std::to_string(v.notes.of(k).size()) + ")###" + agent::def(k).id;
    if (ImGui::BeginTabItem(label.c_str())) {
      notes_table(ui, v, k);
      ImGui::EndTabItem();
    }
  }
  const agent::Open &leaves_open = sc.leaves_of(v.ctx.level);
  int leaves_n = 0, leaves_on = 0, ops_on = 0;
  for (const agent::Leaf &l : v.ctx.all_leaves)
    if (sc.has(l.src))
      ++leaves_n, leaves_on += leaves_open.has(l.code);
  for (const agent::Op &o : v.ctx.all_ops)
    ops_on += sc.ops.has(o.name);
  const std::string leaves = "特征 (" + std::to_string(leaves_on) + "/" + std::to_string(leaves_n) + ")###leaves";
  const std::string ops = "算子 (" + std::to_string(ops_on) + "/" + std::to_string(v.ctx.all_ops.size()) + ")###ops";
  if (ImGui::BeginTabItem(leaves.c_str())) {
    leaves_panel(ui, sc, v.ctx, scope_locked());
    ImGui::EndTabItem();
  }
  if (ImGui::BeginTabItem(ops.c_str())) {
    ops_panel(ui, sc, v.ctx, scope_locked());
    ImGui::EndTabItem();
  }
  const std::string tools = "工具 (" + std::to_string(agent::kNum<agent::Tool>) + ")###tools";
  if (ImGui::BeginTabItem(tools.c_str())) {
    tools_panel(ui);
    ImGui::EndTabItem();
  }
  ImGui::EndTabBar();
  rewind_modal(ui, m);
}

} // namespace agent::gui
