#pragma once

namespace iconbar::gui {

void Init(const char *backend); // backend = 渲染后端名 (帧率小标签的悬停里写)
void Draw();
void Cleanup();

} // namespace iconbar::gui
