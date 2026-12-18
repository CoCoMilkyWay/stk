#pragma once

namespace shell::gui::iconbar {

void Init(const char *backend); // backend = 渲染后端名 (帧率小标签的悬停里写)
void Draw();
void Cleanup();

} // namespace shell::gui::iconbar
