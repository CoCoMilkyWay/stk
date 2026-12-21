#pragma once

namespace shell::gui::iconbar {

void init(const char *backend); // backend = 渲染后端名 (帧率小标签的悬停里写)
void draw();
void cleanup();

} // namespace shell::gui::iconbar
