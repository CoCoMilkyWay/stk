#include "shell/gui/IconBar.hpp"
#include "base/Format.hpp"
#include "base/SysMon.hpp"
#include "imgui.h"
#include "kit/Theme.hpp"
#include "kit/Tip.hpp"
#include "shell/app/NetworkService.hpp"
#include "shell/gui/Frame.hpp"
#include <algorithm>
#include <array>
#include <chrono>
#include <string>

// ============================================================================
// 配置
// ============================================================================
namespace shell::gui::iconbar::config {
// 刷新间隔
constexpr int kUpdateIntervalMs = 500; // CPU / 内存刷新间隔

// 平滑
constexpr int kSmoothingWindowMs = 2000; // 2 秒平滑窗 (2s / 500ms = 4 个样本)
constexpr int kHistorySize = kSmoothingWindowMs / kUpdateIntervalMs;
constexpr std::chrono::seconds kNetInterval{5};

// 着色阈值
namespace thresholds {
// CPU (%)
constexpr float kCpuGreen = 50.0f;
constexpr float kCpuYellow = 80.0f;

// 内存 (%)
constexpr float kMemGreen = 70.0f;
constexpr float kMemYellow = 90.0f;

// FPS
constexpr float kFpsGreen = 55.0f;
constexpr float kFpsYellow = 30.0f;
} // namespace thresholds
} // namespace shell::gui::iconbar::config

namespace shell::gui::iconbar {
namespace {

namespace sysmon = base::sysmon;

// 2 秒滑动平均。采样间隔固定, 所以定长环形缓冲就是精确的时间窗, 且不用分配。
class Smoothed {
public:
  explicit Smoothed(float initial) : average(initial) { samples.fill(initial); }

  void push(float value) {
    samples[index] = value;
    index = (index + 1) % config::kHistorySize;
    float sum = 0.0f;
    for (float sample : samples)
      sum += sample;
    average = sum / config::kHistorySize;
  }

  float average;

private:
  std::array<float, config::kHistorySize> samples = {};
  int index = 0;
};

// 图标栏: 紧凑状态显示
class Panel {
private:
  // CPU / 内存来自共享采集层 (base/SysMon), FPS 由本地帧计数得到
  Smoothed fps{60.0f};
  Smoothed cpu{0.0f};
  Smoothed mem{0.0f};
  std::chrono::steady_clock::time_point last_update;
  int n_frames = 0;

  using NetworkStatus = app::NetworkService::Status;
  app::NetworkService net{config::kNetInterval};

public:
  explicit Panel(const char *backend) : last_update(std::chrono::steady_clock::now()), backend(backend) {}
  const char *backend;

  // 一排小胶囊 (网络 / CPU / 内存 / 帧率): 各一枚圆角淡底, 名淡、值按阈值着色; 底画在字下 (两层绘制通道)
  void draw() {
    update_metrics();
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
      dl->AddRectFilled(ImVec2(a.x - pad, a.y), ImVec2(b.x + pad, b.y), ImGui::GetColorU32(kit::theme::kFrame), (b.y - a.y) * 0.5f);
    };
    chip(true, [&] { draw_network_icon(); });
    chip(false, [&] { draw_cpu_icon(); });
    chip(false, [&] { draw_memory_icon(); });
    chip(false, [&] { draw_fps_icon(); });
    ImGui::PopStyleVar();
    dl->ChannelsMerge();
  }

private:
  void update_metrics() {
    ++n_frames;

    const auto now = std::chrono::steady_clock::now();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_update);
    if (elapsed.count() < config::kUpdateIntervalMs)
      return;

    // 与 Tools → System 页共用同一次采样; 面板开着时它已经按 100ms 刷过了, 这里直接读结果
    sysmon::Monitor &monitor = sysmon::Monitor::instance();
    monitor.poll(sysmon::Scope::Basic, std::chrono::milliseconds(config::kUpdateIntervalMs));
    const sysmon::Sample &sample = monitor.sample();

    fps.push(static_cast<float>(n_frames) * 1000.0f / static_cast<float>(elapsed.count()));
    cpu.push(sample.cpu_total_percent);
    mem.push(sample.mem_used_percent);

    n_frames = 0;
    last_update = now;
  }

  // 档色: 好 / 提醒 / 坏 (越低越好的读数按 below 两档阈值分)
  static ImVec4 grade(float value, float ok_below, float warn_below) { return value < ok_below ? kit::theme::kOk : value < warn_below ? kit::theme::kWarn
                                                                                                                                      : kit::theme::kBad; }

  // "越低越好"型指标 (CPU / 内存占用) 的统一画法: 名淡 + 值着档色; 悬停 = 读数卡 (标题 · 明细 · 档位注)
  // 明细走回调而不是现成的字符串: 不悬停时一个字节都不用格式化。
  template <typename DetailFn>
  static void draw_usage_icon(const char *prefix, const char *title, float value, float ok_below, float warn_below, DetailFn &&detail) {
    ImGui::TextDisabled("%s", prefix);
    ImGui::SameLine(0, 0);
    ImGui::TextColored(grade(value, ok_below, warn_below), "%2.0f", std::min(value, 99.0f));
    if (ImGui::IsItemHovered()) {
      kit::Card card{base::strf("%s %.1f%% (2 秒均)", title, value)};
      detail(card);
      card.note(base::strf("绿 < %.0f%%  ·  黄 %.0f–%.0f%%  ·  红 > %.0f%%", ok_below, ok_below, warn_below, warn_below)).show();
    }
  }

  void draw_cpu_icon() {
    draw_usage_icon("C ", "CPU 占用", cpu.average, config::thresholds::kCpuGreen, config::thresholds::kCpuYellow, [](kit::Card &c) {
      const sysmon::StaticInfo &info = sysmon::Monitor::instance().info();
      c.row("核数", base::strf("%d 逻辑 / %d 物理", info.logical_cores, info.physical_cores)).row("型号", info.cpu_model);
    });
  }

  void draw_memory_icon() {
    draw_usage_icon("M ", "内存占用", mem.average, config::thresholds::kMemGreen, config::thresholds::kMemYellow, [](kit::Card &c) {
      const sysmon::Monitor &monitor = sysmon::Monitor::instance();
      constexpr double kGb = 1024.0 * 1024.0 * 1024.0;
      c.row("已用", base::strf("%.1f / %.0f kGb", monitor.sample().mem_used_bytes / kGb, monitor.info().ram_total_bytes / kGb));
    });
  }

  void draw_network_icon() {
    const NetworkStatus status = net.status();
    ImGui::TextColored(status_color(status), "NET");
    if (ImGui::IsItemHovered()) {
      kit::Card card{base::strf("网络 %s", status_name(status))};
      for (size_t i = 0; i < app::kNetTargets.size(); ++i) {
        const app::NetTarget &t = app::kNetTargets[i];
        const int ping = net.ping[i].load(std::memory_order_relaxed);
        card.row(base::strf("%s (%s)", t.name, t.host), ping >= 0 ? base::strf("%d ms", ping) : std::string("超时"));
      }
      card.row("最快", base::strf("%d ms", net.best()))
          .note(base::strf("绿 < %d ms  ·  黄 %d–%d ms  ·  橙 > %d ms  ·  红 离线", app::NetworkService::kGoodMs, app::NetworkService::kGoodMs, app::NetworkService::kMediumMs,
                           app::NetworkService::kMediumMs))
          .show();
    }
  }

  void draw_fps_icon() {
    using namespace config::thresholds;
    // FPS 与占用率相反: 越高越好, 档色按负值走同一个 grade
    ImGui::TextDisabled("F ");
    ImGui::SameLine(0, 0);
    ImGui::TextColored(grade(-fps.average, -kFpsGreen, -kFpsYellow), "%2.0f", std::min(fps.average, 99.0f));
    if (ImGui::IsItemHovered())
      kit::Card{base::strf("帧率 %.1f (2 秒均)", fps.average)}
          .row("窗口", base::strf("%.0f × %.0f · %s", ImGui::GetIO().DisplaySize.x, ImGui::GetIO().DisplaySize.y, backend))
          .row("目标帧率", base::strf("%.1f", kTargetFps))
          .row("事件提帧", kHighFpsOnEvents ? "开" : "关")
          .row("垂直同步", kVsyncEnable ? "开" : "关")
          .note(base::strf("绿 ≥ %.0f  ·  黄 %.0f–%.0f  ·  红 < %.0f", kFpsGreen, kFpsYellow, kFpsGreen, kFpsYellow))
          .note("改配置: cpp/src/shell/gui/Frame.hpp")
          .show();
  }

  // 网络档: 好 绿 / 一般 黄 / 差 橙 (提醒与坏的中点) / 离线 红 / 未知 淡
  static ImVec4 status_color(NetworkStatus status) {
    using namespace kit::theme;
    switch (status) {
    case NetworkStatus::Good:
      return kOk;
    case NetworkStatus::Medium:
      return kWarn;
    case NetworkStatus::Bad:
      return ImVec4((kWarn.x + kBad.x) * 0.5f, (kWarn.y + kBad.y) * 0.5f, (kWarn.z + kBad.z) * 0.5f, 1.0f);
    case NetworkStatus::Offline:
      return kBad;
    default:
      return kDim;
    }
  }
  static const char *status_name(NetworkStatus status) {
    switch (status) {
    case NetworkStatus::Good:
      return "良好";
    case NetworkStatus::Medium:
      return "一般";
    case NetworkStatus::Bad:
      return "较差";
    case NetworkStatus::Offline:
      return "离线";
    default:
      return "未知";
    }
  }
};

namespace {

// 进程内一份
Panel *g_icon_bar = nullptr;

} // namespace

} // namespace

void init(const char *backend) {
  if (!g_icon_bar) {
    g_icon_bar = new Panel(backend);
  }
}

void draw() {
  if (g_icon_bar) {
    g_icon_bar->draw();
  }
}

void cleanup() {
  if (g_icon_bar) {
    delete g_icon_bar;
    g_icon_bar = nullptr;
  }
}

} // namespace shell::gui::iconbar
