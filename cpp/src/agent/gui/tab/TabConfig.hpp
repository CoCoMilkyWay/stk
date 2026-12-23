#pragma once

#include <optional>
#include <string>

namespace agent::gui {

struct Workspace;

struct TabConfigState {
  // Config 页提示词编辑: prompt_disk = 上次读 / 存的原文 (空 = 还没读; 与 prompt_text 不同 = 未保存)
  std::string prompt_text;
  std::optional<std::string> prompt_disk;
};

void render_tab_config(Workspace &workspace, TabConfigState &ui);

} // namespace agent::gui
