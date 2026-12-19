// Task Agent — 见头文件
#include "agent/gui/TaskAgent.hpp"
#include "agent/app/Prompt.hpp"
#include "agent/gui/TabConfig.hpp"
#include "agent/gui/TabMine.hpp"
#include "agent/gui/Tabs.hpp"
#include "disk/Json.hpp"
#include "kit/Task.hpp"
#include "state/SharedData.hpp"

#include "imgui.h"

#include <algorithm>
#include <cassert>
#include <cctype>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace agent::gui {

// ---- 模型嗅探 ----
std::string first_model(const TaskAgentState &s, Backend b) { return s.sniff.got[b].list.empty() ? std::string() : s.sniff.got[b].list.front().id; }
void sniff(TaskAgentState &s, Backend b) { s.sniff.start(b, net_of(s.opt, b)); }
bool model_ok(const TaskAgentState &s) {
  const Backend b = s.opt.backend;
  return !s.sniff.busy(b) && s.sniff.got[b].error.empty() && !s.opt.model.empty(); // 按当前连接方式嗅探成功且已选
}

// 回测上 GPU: 本机有且 Config 页选了
bool use_gpu(const TaskAgentState &s) { return app::catalog::gpu() && s.opt.gpu; }
// Tools 页有调用在跑 (含等研究员答)
bool tools_busy(const TaskAgentState &s) { return (s.tools_state && s.tools_state->busy()) || (s.output && s.output->busy()); }

namespace {

// 子行: Mine | Tools (主栏 "Tools/<类>/<工具>", 清单序即按类相邻, 一工具一行) | Config
enum TabIdx {
  kTabMine = 0,
  kTabTool0,
  kTabConfig = kTabTool0 + static_cast<int>(agent::app::kNum<agent::app::Tool>),
  kTabCount
};
bool is_tool_tab(int idx) { return idx >= kTabTool0 && idx < kTabConfig; }
agent::app::Tool tool_of(int idx) {
  assert(is_tool_tab(idx));
  return static_cast<agent::app::Tool>(idx - kTabTool0);
}
// 主栏子行名与各任务同为大驼峰: view_book → ViewBook, find.leaves → Find / Leaves (组工具多一层)
std::string pascal(std::string_view id) {
  std::string s;
  bool up = true;
  for (const char c : id) {
    const bool sep = c == '_' || c == '.';
    if (!sep)
      s += up ? static_cast<char>(std::toupper(static_cast<unsigned char>(c))) : c;
    up = sep;
  }
  return s;
}

// 收齐的嗅探结果进表; 嗅探成功而当前后端所选模型不在表里 → 取表首 (失败则留着所选, 重嗅成功再核)
void poll_sniff(TaskAgentState &s) {
  for (const Backend b : agent::app::kVals<Backend>) {
    if (!s.sniff.poll(b) || b != s.opt.backend || !s.sniff.got[b].error.empty())
      continue;
    const std::vector<app::llm::Model> &ms = s.sniff.got[b].list;
    if (std::none_of(ms.begin(), ms.end(), [&](const app::llm::Model &m) { return m.id == s.opt.model; }))
      s.opt.model = first_model(s, b);
  }
}

// ---- 选项落盘 (output/config/agent/ui.json) ----
// 无文件 = 默认值; 有文件即按字段清单读回 (形状或值域不合 → 删件用默认值, 见 disk::load_config)
void load_ui(TaskAgentState &s) {
  if (disk::load_json(disk::AgentUiFile, s.opt, [](const Options &o) { return o.proxy_port > 0 && o.proxy_port < 65536 && o.sc.years >= 1 && o.budget.steps >= 0 && o.budget.minutes >= 0; }))
    s.opt_saved = s.opt;
}
void save_ui(TaskAgentState &s) { disk::save_json(disk::AgentUiFile, s.opt, s.opt_saved); }

// 首帧 update (帧首全部任务先 update 再 draw): 原文自检, 建会话台与外部 agent 接口 (即监听), 读选项, 各后端嗅探模型
void ensure(TaskAgentState &s) {
  if (s.mine)
    return;
  app::check_texts();
  s.mine = std::make_unique<app::Mine>();
  s.remote = std::make_unique<app::Remote>();
  load_ui(s);
  s.sniff.cancel.store(false, std::memory_order_relaxed);
  for (const Backend b : agent::app::kVals<Backend>)
    sniff(s, b);
}
} // namespace

kit::TaskHandle create_agent_task() {
  auto state = std::make_shared<TaskAgentState>();

  kit::TaskHandle handle;
  handle.name = "Agent";
  handle.storage = state;
  handle.tabs = {"Mine"};
  for (const agent::app::Tool t : agent::app::kVals<agent::app::Tool>)
    handle.tabs.push_back(std::string("Tools/") + app::def(app::def(t).cat()).cn + "/" + (app::def(t).grouped() ? pascal(app::def(app::def(t).box).id) + "/" + pascal(app::def(t).op()) : pascal(app::def(t).id)));
  handle.tabs.push_back("Config");

  // 研究工具读特征库: 整个任务等流程就绪 (TaskState::ready) 才起 (会话台 / MCP 监听随首帧 update 建)
  handle.enabled = [](const state::SharedData &data, int) { return data.task_state.ready(); };

  // 每帧 (就绪后, 无论是否选中): 收嗅探结果; 推进会话 (含评估队列与会话日志); 收工作台的后台结果; 外部 agent 的 MCP 请求交会话 (开会话的规则取 Config 此刻的)
  handle.update = [state](state::SharedData &data) {
    if (!data.task_state.ready())
      return;
    TaskAgentState &s = *state;
    ensure(s);
    app::catalog::fit(data, s.opt.sc);
    poll_sniff(s);
    s.mine->update();
    if (s.tools_state)
      s.tools_state->update();
    if (s.output)
      s.output->update();
    s.remote->update(data, *s.mine, setup_of(s.opt), leg_of(s.opt, use_gpu(s)), tools_busy(s));
    follow(s);
    save_ui(s);
  };

  handle.status = [state](const state::SharedData &, int idx) -> state::TaskStatus {
    assert(idx >= 0 && idx < kTabCount);
    const TaskAgentState &s = *state;
    if (!s.mine)
      return {};
    if (idx == kTabConfig) {
      const Backend b = s.opt.backend;
      if (!has_key(b))
        return {state::TaskStatus::Kind::Warn, "no key"};
      if (s.sniff.busy(b))
        return {state::TaskStatus::Kind::Busy, "sniffing"};
      if (!s.sniff.got[b].error.empty())
        return {state::TaskStatus::Kind::Error, "sniff failed"};
      return s.opt.model.empty() ? state::TaskStatus{state::TaskStatus::Kind::Warn, "no model"} : state::TaskStatus{};
    }
    if (is_tool_tab(idx))
      return s.tools_state && s.tools_state->running() == tool_of(idx) ? state::TaskStatus{state::TaskStatus::Kind::Busy, "running"} : state::TaskStatus{};
    if (idx != kTabMine)
      return {};
    const agent::app::Mine &m = *s.mine;
    switch (m.phase()) {
    case Phase::None:
      return {};
    case Phase::Prep:
      return {state::TaskStatus::Kind::Busy, "refreshing"};
    case Phase::Think:
      return {state::TaskStatus::Kind::Busy, m.remote() ? "awaiting" : "asking"};
    case Phase::Act:
      return {state::TaskStatus::Kind::Busy, agent::app::step_tag(m.step()) + (m.acting() ? std::string(" ") + app::def(m.acting()->call.tool).id : std::string())};
    case Phase::Choose:
      return {state::TaskStatus::Kind::Warn, "unanswered"};
    case Phase::Pause:
      return {state::TaskStatus::Kind::Ready, "paused"};
    }
    assert(false && "未知会话阶段");
    return {};
  };

  handle.draw = [state](state::SharedData &data, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    TaskAgentState &s = *state;
    assert(s.mine && "帧首 update 已建");
    ImGui::BeginChild("AgentTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    switch (idx) {
    case kTabMine:
      render_tab_mine(data, s);
      break;
    case kTabConfig:
      render_tab_config(s);
      break;
    default:
      if (!s.tools_state)
        s.tools_state = std::make_unique<TabToolsState>();
      render_tab_tools(*s.tools_state, data, tool_of(idx), s.mine->held() ? s.mine->setup.sc : s.opt.sc, s.opt.gate, use_gpu(s), s.mine->live() || !s.mine->idle());
      break;
    }
    ImGui::EndChild();
    save_ui(s);
  };

  handle.destroy = [state]() {
    TaskAgentState &s = *state;
    s.sniff.quit();
    s.remote.reset(); // 析构: 停网络线程, 未答的请求随连接关掉
    s.tools_state.reset();
    s.output.reset();
    s.mine.reset(); // 析构: 对话线程取消并 join, 评估 worker stop
    s.seen_phase = Phase::None;
  };

  return handle;
}

} // namespace agent::gui
