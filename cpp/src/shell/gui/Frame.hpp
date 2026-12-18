#pragma once
// ============================================================================
// Configuration: Frame rate limit
// ============================================================================
#include <cstddef>
constexpr float TARGET_FPS = 60.0; // 目标帧率 (控 CPU 占用)
constexpr float FRAME_TIME = 1.0 / TARGET_FPS;
constexpr float COMPUTE_TARGET_FPS = 5.0; // 计算中低帧率保活界面
constexpr float COMPUTE_FRAME_TIME = 1.0 / COMPUTE_TARGET_FPS;
constexpr bool HIGH_FPS_ON_EVENTS = false;       // true: auto boost FPS on mouse move, false: fixed low FPS
constexpr bool VSYNC_ENABLE = TARGET_FPS > 60.0; // Enable VSync only when FPS > 60
constexpr size_t WINDOW_WIDTH = 1700;
constexpr size_t WINDOW_HEIGHT = 775;
