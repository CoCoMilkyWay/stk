// TaskAgent — agent 挖因子的 GUI 入口 (左栏顶层任务, 与 Factors 页互不依赖); 只画, 会话逻辑在 agent/app/Mine.hpp (大脑 = 大模型或外部 agent, 同一个页)
//   Mine    表单三行: 作用域 (池 / 因子层 / 持有期; 有会话时锁定) / 会话 (新建 / 自检 / 样例 / 载入 (本作用域存过的会话) · 继续 / 交答案 / 停止 / 关闭 · MCP 地址) / 状态:
//           一行 "现在在干什么" (停着时 = 停下原因 + 继续会做什么) + 会话要点 (用时 / token / 调用 / 候选 / 入库; 悬浮看全);
//           页签 过程 = 本会话要求 (页顶折叠块, 可空; 随首条发出, 新建 / 自检 后自动折起, 有会话时只读) + 全宽调用流 (一步一行, 主体 = 调用 #<步>:
//           问题就地点选 / 候选的回测状态与结局 / 提交 / 全局记录 / 结果原文; 展开末尾附大脑那一侧: 发出的消息 (+ 插话) · agent 看到的上下文 (展开时现算) ·
//           思考 (收取中展开, 收完折叠成用时) · 回复原文; 文本自动换行, 每块可复制; 停着时右键一步的标题: 从这步重来, 确认框写明会丢什么) + 底部插话栏
//           (排队, 随下一条发出) /
//           因子 (候选目录, 列头排序, 本会话的标出, 点一行看思路 / 结局 / Search 日志) / 发现 · 反馈 · 特征申请 · 工具申请 (全局记录, 新到旧, 可逐条删) /
//           特征 / 算子 (本层全部叶 / 全部算子, 逐行勾开放给 agent 的: 默认全开, 全选 / 全清只动过滤出的行; 有会话时只读) / 工具 (发给 agent 的同一份表);
//           这几页不必开会话: 数据取候选台 Desk (会话中候选随评估实时更新; 无会话时随作用域重绑) 与 Rig::notes
//   Config  大脑后端 (Zhipu / Cursor / Devin), 直连或代理 / 模型 (嗅探), 评估后端, 预算 (每段的步数 / 分钟上限), 入库门槛, 提问, 提示词模板 (查看 / 编辑 / 保存)
//   选项 (作用域 + Config) 改了即写 output/config/agent/ui.json, 首次 draw 读回; 与项目只经候选台 agent/engine/lab/Desk.hpp 与右翼 Lab.hpp; 配置 agent/engine/base/Config.hpp
#include "agent/gui/task/TaskAgent.hpp"
#include "agent/app/Catalog.hpp"
#include "agent/app/Prompt.hpp"
#include "agent/gui/tab/TabConfig.hpp"
#include "agent/gui/tab/TabMine.hpp"
#include "agent/gui/tab/TabTools.hpp"
#include "agent/gui/tab/Workspace.hpp"
#include "lib/disk/Json.hpp"
#include "shared/app/SharedData.hpp"
#include "shared/gui/task/Task.hpp"

#include "imgui.h"
#include "nlohmann/json.hpp"

#include <cassert>
#include <cctype>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace agent::gui {

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(AgentOptions, sc, backend, model, via_proxy, proxy_host, proxy_port, gpu, budget, gate, ask, prompt)

namespace {

struct TaskAgentState {
  Workspace workspace;
  TabMineState mine_state;
  std::unique_ptr<TabToolsState> tools_state;
  TabConfigState config_state;

  bool tools_running() const { return tools_state && tools_state->busy(); }
};
// 子行: Mine | Tools (主栏 "Tools/<类>/<工具>", 清单序即按类相邻, 一工具一行) | Config
enum TabIdx {
  kTabMine = 0,
  kTabTool0,
  kTabConfig = kTabTool0 + static_cast<int>(agent::kNum<agent::Tool>),
  kTabCount
};
bool is_tool_tab(int idx) { return idx >= kTabTool0 && idx < kTabConfig; }
agent::Tool tool_of(int idx) {
  assert(is_tool_tab(idx));
  return static_cast<agent::Tool>(idx - kTabTool0);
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

// ---- 选项落盘 (output/config/agent/ui.json) ----
// 无文件 = 默认值; 有文件即按字段清单读回 (形状或值域不合 → 删件用默认值, 见 disk::load_json)
void load_ui(Workspace &s) {
  if (disk::load_json(disk::AgentUiFile, s.opt, [](const AgentOptions &o) { return o.proxy_port > 0 && o.proxy_port < 65536 && o.sc.years >= 1 && o.budget.steps >= 0 && o.budget.minutes >= 0; }))
    s.opt_saved = s.opt;
}
void save_ui(Workspace &s) { disk::save_json(disk::AgentUiFile, s.opt, s.opt_saved); }

// 首帧 update (帧首全部任务先 update 再 draw): 原文自检, 建会话台与外部 agent 接口 (即监听), 读选项, 各后端嗅探模型
void ensure(Workspace &s) {
  if (s.mine)
    return;
  app::check_texts();
  s.mine = std::make_unique<app::Mine>();
  s.remote = std::make_unique<app::Remote>();
  load_ui(s);
  s.sniff.cancel.store(false, std::memory_order_relaxed);
  for (const Backend b : agent::kVals<Backend>)
    sniff(s, b);
}
} // namespace

kit::TaskHandle create_agent_task() {
  auto state = std::make_shared<TaskAgentState>();

  kit::TaskHandle handle{.name = "Agent", .tabs = {"Mine"}};
  for (const agent::Tool t : agent::kVals<agent::Tool>)
    handle.tabs.push_back(std::string("Tools/") + agent::def(agent::def(t).cat()).cn + "/" + (agent::def(t).grouped() ? pascal(agent::def(agent::def(t).box).id) + "/" + pascal(agent::def(t).op()) : pascal(agent::def(t).id)));
  handle.tabs.push_back("Config");
  assert(handle.tabs.size() == kTabCount);

  // 研究工具读特征库: 整个任务等流程就绪 (TaskState::ready) 才起 (会话台 / MCP 监听随首帧 update 建)
  handle.enabled = [](const state::SharedData &data, int) { return data.task_state.ready(); };

  // 每帧 (就绪后, 无论是否选中): 收嗅探结果; 推进会话 (含评估队列与会话日志); 收工作台的后台结果; 外部 agent 的 MCP 请求交会话 (开会话的规则取 Config 此刻的)
  handle.update = [state](state::SharedData &data) {
    if (!data.task_state.ready())
      return;
    Workspace &s = state->workspace;
    ensure(s);
    app::catalog::fit(data, s.opt.sc);
    poll_sniff(s);
    s.mine->update();
    if (state->tools_state)
      state->tools_state->update();
    if (s.output)
      s.output->update();
    s.remote->update(data, *s.mine, setup_of(s.opt), leg_of(s.opt, use_gpu(s)), tools_busy(s, state->tools_running()));
    follow(*s.mine, state->mine_state);
    save_ui(s);
  };

  handle.status = [state](const state::SharedData &, int idx) -> state::TaskStatus {
    assert(idx >= 0 && idx < kTabCount);
    const Workspace &s = state->workspace;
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
      return state->tools_state && state->tools_state->running() == tool_of(idx) ? state::TaskStatus{state::TaskStatus::Kind::Busy, "running"} : state::TaskStatus{};
    if (idx != kTabMine)
      return {};
    const app::Mine &m = *s.mine;
    switch (m.phase()) {
    case Phase::None:
      return {};
    case Phase::Prep:
      return {state::TaskStatus::Kind::Busy, "refreshing"};
    case Phase::Think:
      return {state::TaskStatus::Kind::Busy, m.remote() ? "awaiting" : "asking"};
    case Phase::Act:
      return {state::TaskStatus::Kind::Busy, agent::step_tag(m.step()) + (m.acting() ? std::string(" ") + agent::def(m.acting()->call.tool).id : std::string())};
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
    Workspace &s = state->workspace;
    assert(s.mine && "帧首 update 已建");
    ImGui::BeginChild("AgentTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    switch (idx) {
    case kTabMine:
      render_tab_mine(data, s, state->tools_running(), state->mine_state);
      break;
    case kTabConfig:
      render_tab_config(s, state->config_state);
      break;
    default:
      if (!state->tools_state)
        state->tools_state = std::make_unique<TabToolsState>();
      render_tab_tools(data, tool_of(idx), s.mine->held() ? s.mine->setup.sc : s.opt.sc, s.opt.gate, use_gpu(s), s.mine->live() || !s.mine->idle(), *state->tools_state);
      break;
    }
    ImGui::EndChild();
    save_ui(s);
  };

  handle.destroy = [state]() {
    Workspace &s = state->workspace;
    s.sniff.quit();
    s.remote.reset(); // 析构: 停网络线程, 未答的请求随连接关掉
    state->tools_state.reset();
    s.output.reset();
    s.mine.reset(); // 析构: 对话线程取消并 join, 评估 worker stop
    state->mine_state.seen_phase = Phase::None;
  };

  return handle;
}

} // namespace agent::gui
