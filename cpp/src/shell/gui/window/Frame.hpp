#pragma once
// ============================================================================
// Configuration: Frame rate limit
// ============================================================================
#include <cstddef>

namespace shell::gui {

inline constexpr float kTargetFps = 60.0; // 目标帧率 (控 CPU 占用)
inline constexpr float kFrameTime = 1.0 / kTargetFps;
inline constexpr float kComputeTargetFps = 5.0; // 计算中低帧率保活界面
inline constexpr float kComputeFrameTime = 1.0 / kComputeTargetFps;
inline constexpr bool kHighFpsOnEvents = false;         // true: auto boost FPS on mouse move, false: fixed low FPS
inline constexpr bool kVsyncEnable = kTargetFps > 60.0; // Enable VSync only when FPS > 60
inline constexpr size_t kWindowWidth = 1700;
inline constexpr size_t kWindowHeight = 775;

} // namespace shell::gui
