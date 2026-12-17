#include "gui/icon_bar/IconBar.hpp"
#include "gui/Config.hpp"
#include "gui/icon_bar/NetworkService.hpp"
#include "gui/util/Theme.hpp"
#include "imgui.h"
#include "misc/system_metrics.hpp"
#include <algorithm>
#include <array>
#include <chrono>

// ============================================================================
// Configuration Parameters
// ============================================================================
namespace IconBarConfig {
// Update intervals
constexpr int UPDATE_INTERVAL_MS = 500; // CPU, Memory update interval

// Smoothing
constexpr int SMOOTHING_WINDOW_MS = 2000; // 2-second smoothing window (2s / 500ms = 4 samples)
constexpr int HISTORY_SIZE = SMOOTHING_WINDOW_MS / UPDATE_INTERVAL_MS;
constexpr std::chrono::seconds NET_INTERVAL{5};

// Thresholds for color coding
namespace Thresholds {
// CPU (percentage)
constexpr float CPU_GREEN = 50.0f;
constexpr float CPU_YELLOW = 80.0f;

// Memory (percentage)
constexpr float MEM_GREEN = 70.0f;
constexpr float MEM_YELLOW = 90.0f;

// FPS
constexpr float FPS_GREEN = 55.0f;
constexpr float FPS_YELLOW = 30.0f;
} // namespace Thresholds
} // namespace IconBarConfig

namespace GUI::IconBar {
namespace {

namespace sysmon = misc::sysmon;

// 2 秒滑动平均。采样间隔固定, 所以定长环形缓冲就是精确的时间窗, 且不用分配。
class Smoothed {
public:
  explicit Smoothed(float initial) : average(initial) { samples.fill(initial); }

  void push(float value) {
    samples[index] = value;
    index = (index + 1) % IconBarConfig::HISTORY_SIZE;
    float sum = 0.0f;
    for (float sample : samples)
      sum += sample;
    average = sum / IconBarConfig::HISTORY_SIZE;
  }

  float average;

private:
  std::array<float, IconBarConfig::HISTORY_SIZE> samples = {};
  int index = 0;
};

// Icon bar for compact status display
class Panel {
private:
  // CPU / 内存来自共享采集层 (misc/system_metrics), FPS 由本地帧计数得到
  Smoothed fps{60.0f};
  Smoothed cpu{0.0f};
  Smoothed mem{0.0f};
  std::chrono::steady_clock::time_point last_update;
  int frame_count = 0;

  using NetworkStatus = NetworkService::Status;
  NetworkService net{IconBarConfig::NET_INTERVAL};

public:
  explicit Panel(const char *backend) : last_update(std::chrono::steady_clock::now()), backend(backend) {}
  const char *backend;

  // 一排小胶囊 (网络 / CPU / 内存 / 帧率): 各一枚圆角淡底, 名淡、值按阈值着色; 底画在字下 (两层绘制通道)
  void Draw() {
    UpdateMetrics();
    ImDrawList *dl = ImGui::GetWindowDrawList();
    dl->ChannelsSplit(2);
    ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(0.0f, 0.0f));
    const auto chip = [&](bool first, auto &&body) {
      const float pad = ImGui::GetFontSize() * 0.3f;
      if (!first)
        ImGui::SameLine(0, pad * 1.2f);
      dl->ChannelsSetCurrent(1);
      ImGui::SetCursorPosX(ImGui::GetCursorPosX() + pad);
      ImGui::BeginGroup();
      body();
      ImGui::EndGroup();
      const ImVec2 a = ImGui::GetItemRectMin(), b = ImGui::GetItemRectMax();
      dl->ChannelsSetCurrent(0);
      dl->AddRectFilled(ImVec2(a.x - pad, a.y), ImVec2(b.x + pad, b.y), ImGui::GetColorU32(GUI::theme::kFrame), (b.y - a.y) * 0.5f);
    };
    chip(true, [&] { DrawNetworkIcon(); });
    chip(false, [&] { DrawCPUIcon(); });
    chip(false, [&] { DrawMemoryIcon(); });
    chip(false, [&] { DrawFPSIcon(); });
    ImGui::PopStyleVar();
    dl->ChannelsMerge();
  }

private:
  void UpdateMetrics() {
    ++frame_count;

    const auto now = std::chrono::steady_clock::now();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_update);
    if (elapsed.count() < IconBarConfig::UPDATE_INTERVAL_MS)
      return;

    // 与 Tools → System 页共用同一次采样; 面板开着时它已经按 100ms 刷过了, 这里直接读结果
    sysmon::Monitor &monitor = sysmon::Monitor::instance();
    monitor.poll(sysmon::Scope::Basic, std::chrono::milliseconds(IconBarConfig::UPDATE_INTERVAL_MS));
    const sysmon::Sample &sample = monitor.sample();

    fps.push(static_cast<float>(frame_count) * 1000.0f / static_cast<float>(elapsed.count()));
    cpu.push(sample.cpu_total_percent);
    mem.push(sample.mem_used_percent);

    frame_count = 0;
    last_update = now;
  }

  static constexpr ImVec4 GREEN = GUI::theme::kOk;
  static constexpr ImVec4 YELLOW = GUI::theme::kWarn;
  static constexpr ImVec4 RED = GUI::theme::kBad;

  // "越低越好"型指标 (CPU / 内存占用) 的统一画法。
  // 明细行走回调而不是现成的字符串: 不悬停时一个字节都不用格式化。
  template <typename DetailFn>
  static void DrawUsageIcon(const char *prefix, const char *title, float value,
                            float green_below, float yellow_below, DetailFn &&detail) {
    const ImVec4 color = value < green_below ? GREEN : (value < yellow_below ? YELLOW : RED);

    ImGui::TextDisabled("%s", prefix);
    ImGui::SameLine(0, 0);
    ImGui::TextColored(color, "%2.0f", std::min(value, 99.0f));

    if (ImGui::IsItemHovered()) {
      ImGui::BeginTooltip();
      ImGui::Text("%s: %.1f%% (2s avg)", title, value);
      detail();
      ImGui::Separator();
      ImGui::TextColored(GREEN, "Green:  < %.0f%%", green_below);
      ImGui::TextColored(YELLOW, "Yellow: %.0f-%.0f%%", green_below, yellow_below);
      ImGui::TextColored(RED, "Red:    > %.0f%%", yellow_below);
      ImGui::EndTooltip();
    }
  }

  void DrawCPUIcon() {
    DrawUsageIcon("C ", "CPU Usage", cpu.average,
                  IconBarConfig::Thresholds::CPU_GREEN, IconBarConfig::Thresholds::CPU_YELLOW, []() {
                    const sysmon::StaticInfo &info = sysmon::Monitor::instance().info();
                    ImGui::TextDisabled("%d logical / %d physical", info.logical_cores, info.physical_cores);
                    ImGui::TextDisabled("%s", info.cpu_model.c_str());
                  });
  }

  void DrawMemoryIcon() {
    DrawUsageIcon("M ", "Memory Usage", mem.average,
                  IconBarConfig::Thresholds::MEM_GREEN, IconBarConfig::Thresholds::MEM_YELLOW, []() {
                    const sysmon::Monitor &monitor = sysmon::Monitor::instance();
                    constexpr double GB = 1024.0 * 1024.0 * 1024.0;
                    ImGui::TextDisabled("%.1f / %.0f GB", monitor.sample().mem_used_bytes / GB,
                                        monitor.info().ram_total_bytes / GB);
                  });
  }

  void DrawNetworkIcon() {
    const NetworkStatus status = net.status();

    // Get color based on status
    ImVec4 color;
    const char *icon;

    switch (status) {
    case NetworkStatus::Good:
      color = GREEN;
      icon = "NET";
      break;
    case NetworkStatus::Medium:
      color = YELLOW;
      icon = "NET";
      break;
    case NetworkStatus::Bad:
      color = ImVec4(0.93f, 0.48f, 0.23f, 1.0f); // Orange
      icon = "NET";
      break;
    case NetworkStatus::Offline:
      color = RED;
      icon = "NET";
      break;
    default:
      color = GUI::theme::kDim;
      icon = "NET";
      break;
    }

    ImGui::TextColored(color, "%s", icon);

    if (ImGui::IsItemHovered()) {
      ImGui::BeginTooltip();
      ImGui::Text("Network: %s", GetStatusString(status));
      ImGui::Separator();

      for (size_t i = 0; i < kNetTargets.size(); ++i) {
        const NetTarget &t = kNetTargets[i];
        const int ping = net.ping[i].load(std::memory_order_relaxed);
        if (ping >= 0) {
          ImGui::Text("%s (%s): %d ms", t.name, t.host, ping);
        } else {
          ImGui::TextColored(RED, "%s (%s): Timeout", t.name, t.host);
        }
      }

      ImGui::Text("Best: %d ms", net.best());
      ImGui::Separator();
      ImGui::TextColored(GREEN, "Green:  < %dms", NetworkService::kGoodMs);
      ImGui::TextColored(YELLOW, "Yellow: %d-%dms", NetworkService::kGoodMs, NetworkService::kMediumMs);
      ImGui::TextColored(GUI::theme::kBad, "Orange: > %dms", NetworkService::kMediumMs);
      ImGui::TextColored(RED, "Red:    Offline");
      ImGui::EndTooltip();
    }
  }

  void DrawFPSIcon() {
    using namespace IconBarConfig::Thresholds;

    // FPS 与占用率相反: 越高越好, 所以阈值方向反过来
    const ImVec4 color = fps.average >= FPS_GREEN ? GREEN : (fps.average >= FPS_YELLOW ? YELLOW : RED);

    ImGui::TextDisabled("F ");
    ImGui::SameLine(0, 0);
    ImGui::TextColored(color, "%2.0f", std::min(fps.average, 99.0f));

    if (ImGui::IsItemHovered()) {
      ImGui::BeginTooltip();
      ImGui::Text("FPS: %.1f (2s avg)", fps.average);
      ImGui::TextDisabled("Window: %.0f x %.0f · %s", ImGui::GetIO().DisplaySize.x, ImGui::GetIO().DisplaySize.y, backend);
      ImGui::Separator();
      ImGui::TextColored(GREEN, "Green:  >= %.0f", FPS_GREEN);
      ImGui::TextColored(YELLOW, "Yellow: %.0f-%.0f", FPS_YELLOW, FPS_GREEN);
      ImGui::TextColored(RED, "Red:    < %.0f", FPS_YELLOW);
      ImGui::Separator();
      ImGui::TextDisabled("Configuration:");
      ImGui::Text("TARGET_FPS:   %.1f", TARGET_FPS);
      ImGui::Text("HIGH_FPS_ON_EVENTS: %s", HIGH_FPS_ON_EVENTS ? "Enabled" : "Disabled");
      ImGui::Text("VSYNC_ENABLE:  %s", VSYNC_ENABLE ? "Enabled" : "Disabled");
      ImGui::Separator();
      ImGui::TextDisabled("To modify: cpp/include/gui/Config.hpp");
      ImGui::EndTooltip();
    }
  }

  const char *GetStatusString(NetworkStatus status) {
    switch (status) {
    case NetworkStatus::Good:
      return "Good";
    case NetworkStatus::Medium:
      return "Medium";
    case NetworkStatus::Bad:
      return "Poor";
    case NetworkStatus::Offline:
      return "Offline";
    default:
      return "Unknown";
    }
  }
};

// Global icon bar instance
static Panel *g_icon_bar = nullptr;

} // namespace

void Init(const char *backend) {
  if (!g_icon_bar) {
    g_icon_bar = new Panel(backend);
  }
}

void Draw() {
  if (g_icon_bar) {
    g_icon_bar->Draw();
  }
}

void Cleanup() {
  if (g_icon_bar) {
    delete g_icon_bar;
    g_icon_bar = nullptr;
  }
}

} // namespace GUI::IconBar
