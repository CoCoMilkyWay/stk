#pragma once

namespace GUI::IconBar {

void Init(const char *backend); // backend = 渲染后端名 (帧率小标签的悬停里写)
void Draw();
void Cleanup();

} // namespace GUI::IconBar
