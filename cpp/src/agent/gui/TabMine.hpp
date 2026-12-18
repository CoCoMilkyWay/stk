// Mine 页 — 版式见 agent/gui/TaskAgent.hpp; 共享台面 Ui 见 Tabs.hpp
#pragma once

namespace state {
struct SharedData;
}

namespace agent::gui::tabs {

struct Ui;

void follow(Ui &s); // 会话换了 (不论哪个入口开的 / 载入的): Mine 页跟上
void RenderTabMine(state::SharedData &data, Ui &s);

} // namespace agent::gui::tabs
