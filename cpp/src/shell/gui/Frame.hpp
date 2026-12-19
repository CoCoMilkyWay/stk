#pragma once
// ============================================================================
// Configuration: Frame rate limit
// ============================================================================
#include <cstddef>

namespace shell::gui {

constexpr float kTargetFps = 60.0; // 目标帧率 (控 CPU 占用)
constexpr float kFrameTime = 1.0 / kTargetFps;
constexpr float kComputeTargetFps = 5.0; // 计算中低帧率保活界面
constexpr float kComputeFrameTime = 1.0 / kComputeTargetFps;
constexpr bool kHighFpsOnEvents = false;         // true: auto boost FPS on mouse move, false: fixed low FPS
constexpr bool kVsyncEnable = kTargetFps > 60.0; // Enable VSync only when FPS > 60
constexpr size_t kWindowWidth = 1700;
constexpr size_t kWindowHeight = 775;

} // namespace shell::gui
