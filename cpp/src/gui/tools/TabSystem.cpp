#include "gui/tools/TabSystem.hpp"
#include "base/SysMon.hpp"
#include "gui/kit/Columns.hpp" // head_row
#include "gui/kit/Kit.hpp"
#include "gui/kit/Palette.hpp" // ring / band_col
#include "imgui.h"
#include "implot.h"

#include <array>
#include <chrono>
#include <cstdio>
#include <span>
#include <string>
#include <vector>

namespace tools::gui {
namespace {

namespace sysmon = base::sysmon;

constexpr int HISTORY_SAMPLES = 100;
constexpr auto UPDATE_INTERVAL = std::chrono::milliseconds(100); // 曲线窗口 = 100 × 100ms = 10s
constexpr float PLOT_LABEL_X = 40.0f;
constexpr float PLOT_LABEL_Y = 95.0f;

namespace theme = kit::theme;

// 文字 = 主题四级 (名 次要 / 值 亮 / 注 淡 / 读数提示 点睛); 支持 / 不支持 = 好 / 半淡; 各曲线 = 行色环 (kit::ring)
constexpr ImVec4 kLabelCol = theme::kSub, kValueCol = theme::kHi, kDimCol = theme::kDim, kInfoCol = theme::kAcc;
constexpr ImVec4 kHaveCol = theme::kOk, kLackCol = theme::fade(theme::kDim, 0.5f);

// 占用 → 色: 闲 绿 → 满 红 (名次色同一条色相坡)
ImVec4 UsageColor(float percent) { return kit::band_col(percent * 0.01, 1.0f); }

float GiB(std::size_t bytes) { return static_cast<float>(bytes) / (1024.0f * 1024.0f * 1024.0f); }

// 环形历史: 写指针全局共用一个, 所有曲线共享同一条时间轴
using History = std::array<float, HISTORY_SAMPLES>;

struct Series {
  const char *name = nullptr;
  const float *data = nullptr;
  ImVec4 color;
  bool shaded = false;
};

} // namespace

struct SystemState::Panel {
  Panel() {
    const sysmon::StaticInfo &info = sysmon::Monitor::instance().info();
    cores_.resize(static_cast<std::size_t>(info.logical_cores));
    core_series_.reserve(cores_.size());
    for (std::size_t i = 0; i < cores_.size(); ++i) {
      char label[16];
      snprintf(label, sizeof(label), "CPU%zu", i);
      core_labels_.emplace_back(label);
    }
    for (std::size_t i = 0; i < cores_.size(); ++i) {
      core_series_.push_back({core_labels_[i].c_str(), cores_[i].data(), kit::ring(static_cast<int>(i)), false});
    }
  }

  void Draw() {
    sysmon::Monitor &monitor = sysmon::Monitor::instance();
    const auto now = std::chrono::steady_clock::now();
    if (now - last_update_ >= UPDATE_INTERVAL) {
      monitor.poll(sysmon::Scope::Full, UPDATE_INTERVAL);
      Record(monitor.sample());
      last_update_ = now;
    }

    RenderHardware(monitor.info());
    ImGui::Spacing();
    ImGui::Separator();
    ImGui::Spacing();
    RenderMonitoring(monitor.info(), monitor.sample());
  }

  // ==========================================================================
  // 历史数据
  // ==========================================================================
  void Reset() {
    for (History &h : cores_)
      h.fill(0.0f);
    for (History *h : {&mem_, &gpu_, &vram_, &net_rx_, &net_tx_, &disk_read_, &disk_write_, &disk_busy_})
      h->fill(0.0f);
    write_ = 0;
  }

  void Record(const sysmon::Sample &s) {
    for (std::size_t i = 0; i < cores_.size(); ++i)
      cores_[i][write_] = s.cpu_core_percent[i];
    mem_[write_] = s.mem_used_percent;
    gpu_[write_] = s.gpu_percent;
    vram_[write_] = s.vram_percent;
    net_rx_[write_] = s.net_rx_percent;
    net_tx_[write_] = s.net_tx_percent;
    disk_read_[write_] = s.disk_read_percent;
    disk_write_[write_] = s.disk_write_percent;
    disk_busy_[write_] = s.disk_busy_percent;
    write_ = (write_ + 1) % HISTORY_SAMPLES;
  }

  // ==========================================================================
  // 静态硬件信息
  // ==========================================================================
  static void Divider() {
    ImGui::SameLine(0, kit::em(0.5f));
    ImGui::TextColored(kDimCol, "·");
    ImGui::SameLine(0, kit::em(0.5f));
  }

  static void Labeled(const char *label, const std::string &value) {
    ImGui::TextColored(kLabelCol, "%s", label);
    ImGui::SameLine(0, kit::em(0.4f));
    ImGui::TextColored(kValueCol, "%s", value.c_str());
  }

  void RenderHardware(const sysmon::StaticInfo &info) {
    ImGui::BeginGroup();

    // 第一行: OS / 主机名 / CPU 型号
    Labeled("系统", info.os_name + " " + info.kernel_version);
    Divider();
    Labeled("主机", info.hostname);
    Divider();
    Labeled("CPU", info.cpu_model.empty() ? std::string("未知") : info.cpu_model);

    // 第二行: 核数 / 缓存 / 内存
    ImGui::TextColored(kLabelCol, "核数");
    ImGui::SameLine(0, kit::em(0.4f));
    ImGui::TextColored(kValueCol, "%s %s · %d 逻辑 (%d 物理)",
                       info.arch_name.c_str(), info.cpu_vendor.c_str(),
                       info.logical_cores, info.physical_cores);
    if (info.cache_l1d_kb > 0 || info.cache_l2_kb > 0 || info.cache_l3_kb > 0) {
      Divider();
      char cache[96];
      snprintf(cache, sizeof(cache), "L1d:%ldK L2:%ldK L3:%ldK",
               info.cache_l1d_kb, info.cache_l2_kb, info.cache_l3_kb);
      Labeled("缓存", cache);
    }
    Divider();
    char ram[32];
    snprintf(ram, sizeof(ram), "%.0fGB", GiB(info.ram_total_bytes));
    Labeled("内存", ram);

    // 第三行: GPU
    ImGui::TextColored(kLabelCol, "GPU");
    ImGui::SameLine(0, kit::em(0.4f));
    RenderGpuIdentity(info);

    ImGui::Spacing();
    ImGui::Separator();
    ImGui::Spacing();

    ImGui::TextColored(kLabelCol, "指令集");
    ImGui::SameLine(0, kit::em(0.4f));
    ImGui::TextColored(kDimCol, "x64 与 AArch64 两套, 本机架构的亮");
    RenderIsa(info);

    ImGui::EndGroup();
  }

  static void RenderGpuIdentity(const sysmon::StaticInfo &info) {
    if (!info.gpu_probed) {
      ImGui::TextColored(kDimCol, "探测中…");
      return;
    }
    if (info.gpu_vendor == sysmon::GpuVendor::None) {
      ImGui::TextColored(theme::kWarn, "无");
      return;
    }

    ImVec4 color = kValueCol;
    const char *tag = "";
    switch (info.gpu_vendor) {
    case sysmon::GpuVendor::NVIDIA:
      color = theme::kOk;
      tag = "[NV]";
      break;
    case sysmon::GpuVendor::AMD:
      color = theme::kBad;
      tag = "[AMD]";
      break;
    case sysmon::GpuVendor::Intel:
      color = theme::kGrab;
      tag = "[Intel]";
      break;
    default:
      break;
    }
    ImGui::TextColored(color, "%s", tag);
    ImGui::SameLine(0, kit::em(0.25f));
    ImGui::TextColored(kValueCol, "%s", info.gpu_name.c_str());
    if (info.vram_available) {
      ImGui::SameLine(0, kit::em(0.25f));
      ImGui::TextColored(kInfoCol, "(%.1fGB)", GiB(info.vram_total_bytes));
    }
    if (!info.gpu_usage_available) {
      ImGui::SameLine(0, kit::em(0.5f));
      ImGui::TextColored(theme::kWarn, "占用计数不可用");
    }
  }

  static void RenderIsa(const sysmon::StaticInfo &info) {
    const float CATEGORY_WIDTH = kit::em(4.5f);
    const float COMMENT_WIDTH = kit::em(12.5f);
    const float X64_POS = CATEGORY_WIDTH + COMMENT_WIDTH;
    const float ARM_POS = X64_POS + kit::em(19.0f);

    const bool is_x64 = info.arch == sysmon::CpuArch::X86_64;
    const bool is_arm = info.arch == sysmon::CpuArch::AArch64;

    const auto features = [](std::span<const sysmon::IsaFeature> list, bool current_arch) {
      bool first = true;
      for (const sysmon::IsaFeature &f : list) {
        if (!first)
          ImGui::SameLine(0, kit::em(0.25f));
        first = false;
        ImGui::TextColored(f.present && current_arch ? kHaveCol : kLackCol, "%s", f.name);
      }
    };

    for (const sysmon::IsaRow &row : info.isa) {
      const float start_x = ImGui::GetCursorPosX();
      ImGui::TextColored(kLabelCol, "%s", row.category);
      ImGui::SameLine(start_x + CATEGORY_WIDTH);
      ImGui::TextColored(kDimCol, "%s", row.comment);

      ImGui::SameLine(start_x + X64_POS);
      ImGui::TextColored(kLabelCol, "x64");
      ImGui::SameLine(0, kit::em(0.4f));
      features(row.x64, is_x64);

      ImGui::SameLine(start_x + ARM_POS);
      ImGui::TextColored(kLabelCol, "AArch64");
      ImGui::SameLine(0, kit::em(0.4f));
      features(row.arm, is_arm);
    }
  }

  // ==========================================================================
  // 动态监控
  // ==========================================================================
  void RenderMonitoring(const sysmon::StaticInfo &info, const sysmon::Sample &s) {
    ImGui::Columns(2, "MonitorLayout", true);
    ImGui::SetColumnWidth(0, kit::em(17.5f));
    RenderStats(info, s);
    ImGui::NextColumn();
    RenderPlots(info, s);
    ImGui::Columns(1);
  }

  static void StatRow(const char *name, bool available, float percent, const char *value) {
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::TextColored(available ? UsageColor(percent) : kDimCol, "%s", name);
    ImGui::TableSetColumnIndex(1);
    if (available) {
      char label[16];
      snprintf(label, sizeof(label), "%.1f%%", percent);
      ImGui::ProgressBar(percent * 0.01f, ImVec2(-1, 0), label);
    } else {
      ImGui::TextColored(kDimCol, "—");
    }
    ImGui::TableSetColumnIndex(2);
    ImGui::Text("%s", value);
  }

  void RenderStats(const sysmon::StaticInfo &info, const sysmon::Sample &s) {
    const float height = ImGui::GetContentRegionAvail().y;
    ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 0.0f));
    ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(4.0f, 0.0f));

    if (ImGui::BeginTable("StatsTable", 3,
                          ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_NoPadOuterX |
                              ImGuiTableFlags_Resizable | ImGuiTableFlags_NoSavedSettings,
                          ImVec2(0, height))) {
      ImGui::TableSetupColumn("项", ImGuiTableColumnFlags_WidthFixed, kit::em(3.75f));
      ImGui::TableSetupColumn("占用", ImGuiTableColumnFlags_WidthStretch);
      ImGui::TableSetupColumn("读数", ImGuiTableColumnFlags_WidthFixed, kit::em(5.6f));
      kit::head_row();

      char value[32];
      StatRow("CPU", true, s.cpu_total_percent, "全部核");
      for (std::size_t i = 0; i < cores_.size(); ++i)
        StatRow(core_labels_[i].c_str(), true, s.cpu_core_percent[i], "-");

      snprintf(value, sizeof(value), "%.1f/%.0fGB", GiB(s.mem_used_bytes), GiB(info.ram_total_bytes));
      StatRow("内存", true, s.mem_used_percent, value);

      if (info.gpu_vendor != sysmon::GpuVendor::None) {
        StatRow("GPU", info.gpu_usage_available, s.gpu_percent, "-");
        snprintf(value, sizeof(value), "%.1f/%.1fGB", GiB(s.vram_used_bytes), GiB(info.vram_total_bytes));
        StatRow("显存", info.vram_available, s.vram_percent, info.vram_available ? value : "-");
      }

      snprintf(value, sizeof(value), "%.1f Mb/s", s.net_rx_mbps);
      StatRow("下行", info.net_available, s.net_rx_percent, value);
      snprintf(value, sizeof(value), "%.1f Mb/s", s.net_tx_mbps);
      StatRow("上行", info.net_available, s.net_tx_percent, value);

      snprintf(value, sizeof(value), "读 %.0f 写 %.0f", s.disk_read_mbps, s.disk_write_mbps);
      StatRow("磁盘", info.disk_available, s.disk_busy_percent, info.disk_available ? value : "-");

      ImGui::EndTable();
    }
    ImGui::PopStyleVar(2);
  }

  // 所有曲线统一是 0..100 的百分比, 角标写清楚 100% 对应的物理量
  void RenderPlot(const char *id, ImVec2 size, const char *corner, std::span<const Series> series) const {
    if (!ImPlot::BeginPlot(id, size))
      return;
    ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_NoDecorations, ImPlotAxisFlags_NoDecorations);
    ImPlot::SetupAxisLimits(ImAxis_X1, 0, HISTORY_SAMPLES, ImGuiCond_Always);
    ImPlot::SetupAxisLimits(ImAxis_Y1, 0, 100, ImGuiCond_Always);
    ImPlot::SetupLegend(ImPlotLocation_NorthWest, ImPlotLegendFlags_None);

    for (const Series &s : series) {
      if (s.shaded) {
        ImPlot::PushStyleColor(ImPlotCol_Fill, ImVec4(s.color.x, s.color.y, s.color.z, 0.3f));
        ImPlot::PlotShaded(s.name, s.data, HISTORY_SAMPLES, 0.0, 1.0, 0.0, 0, write_);
        ImPlot::PopStyleColor();
      }
      ImPlot::PushStyleColor(ImPlotCol_Line, s.color);
      ImPlot::PlotLine(s.name, s.data, HISTORY_SAMPLES, 1.0, 0.0, 0, write_);
      ImPlot::PopStyleColor();
    }

    ImPlot::PlotText(corner, PLOT_LABEL_X, PLOT_LABEL_Y);
    ImPlot::EndPlot();
  }

  void RenderPlots(const sysmon::StaticInfo &info, const sysmon::Sample &s) const {
    const float width = ImGui::GetContentRegionAvail().x;
    const float height = ImGui::GetContentRegionAvail().y;
    const float MARGIN = kit::em(0.2f);

    RenderPlot("##CPUCores", ImVec2(width, height * 0.5f - MARGIN), "100%", core_series_);

    const bool show_gpu = info.gpu_usage_available;
    const bool show_vram = info.vram_available;
    const int count = 1 + (show_gpu ? 1 : 0) + (show_vram ? 1 : 0) +
                      (info.net_available ? 1 : 0) + (info.disk_available ? 1 : 0);
    const float small_w = (width - MARGIN * static_cast<float>(count - 1)) / static_cast<float>(count);
    const ImVec2 small(small_w, height * 0.5f - MARGIN);

    char corner[32];
    const Series ram[] = {{"内存", mem_.data(), kit::ring(0), true}};
    snprintf(corner, sizeof(corner), "%.0fGB", GiB(info.ram_total_bytes));
    RenderPlot("##RAM", small, corner, ram);

    if (show_gpu) {
      ImGui::SameLine();
      const Series gpu[] = {{"GPU", gpu_.data(), kit::ring(1), true}};
      RenderPlot("##GPU", small, "100%", gpu);
    }
    if (show_vram) {
      ImGui::SameLine();
      const Series vram[] = {{"显存", vram_.data(), kit::ring(2), true}};
      snprintf(corner, sizeof(corner), "%.1fGB", GiB(info.vram_total_bytes));
      RenderPlot("##VRAM", small, corner, vram);
    }
    if (info.net_available) {
      ImGui::SameLine();
      const Series net[] = {{"下行", net_rx_.data(), kit::ring(3), false},
                            {"上行", net_tx_.data(), kit::ring(4), false}};
      snprintf(corner, sizeof(corner), "%.0fMb/s", s.net_scale_mbps);
      RenderPlot("##Network", small, corner, net);
    }
    if (info.disk_available) {
      ImGui::SameLine();
      const Series disk[] = {{"忙", disk_busy_.data(), kit::ring(5), true},
                             {"读", disk_read_.data(), kit::ring(6), false},
                             {"写", disk_write_.data(), kit::ring(7), false}};
      snprintf(corner, sizeof(corner), "%.0fMB/s", s.disk_scale_mbps);
      RenderPlot("##DiskIO", small, corner, disk);
    }
  }

  // ==========================================================================
  std::vector<History> cores_;
  std::vector<std::string> core_labels_;
  std::vector<Series> core_series_;
  History mem_{}, gpu_{}, vram_{};
  History net_rx_{}, net_tx_{};
  History disk_read_{}, disk_write_{}, disk_busy_{};
  int write_ = 0;
  std::chrono::steady_clock::time_point last_update_{};
};

SystemState::SystemState() : panel(std::make_unique<Panel>()) {}
SystemState::~SystemState() = default;

void ShowSystem(SystemState &s) {
  s.panel->Reset();
  s.live = true;
}

void DrawSystem(SystemState &s) { s.panel->Draw(); }

} // namespace tools::gui
