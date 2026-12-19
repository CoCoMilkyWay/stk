// Mine 页 — 版式见 agent/gui/TaskAgent.hpp; 共享台面 TaskAgentState 见 Tabs.hpp
#pragma once

namespace state {
struct SharedData;
}

namespace agent::gui {

struct TaskAgentState;

void follow(TaskAgentState &s); // 会话换了 (不论哪个入口开的 / 载入的): Mine 页跟上
void render_tab_mine(state::SharedData &data, TaskAgentState &s);

} // namespace agent::gui
