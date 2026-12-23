#include "data/app/hub/DataHub.hpp"
#include "data/gui/tab/encode/Common.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/time/Date.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <atomic>

namespace data::gui::detail {

namespace theme = kit::theme;

namespace {

void stop_button(app::EncodeService &service) {
  const bool cancelling = service.cancelling();
  ImGui::BeginDisabled(cancelling);
  if (kit::tone(cancelling ? "停止中…" : "停止", theme::kBad, kit::btn_size()))
    service.request_cancel();
  ImGui::EndDisabled();
}

// Confirm 弹窗里三条前置条件共用的一行: 标签 + 状态 + (不满足时) 同行一个
// "风险自负"勾选. 勾上就地转绿 —— can_encode 立刻跟着放行, 不需要额外提示.
// ack == nullptr 表示这条没有旁路 (如 File Check 的 N/A 项).
void render_prereq_row(const char *name, bool ok, const char *status_label, bool *ack, const char *ack_id) {
  const bool bypassed = !ok && ack && *ack;

  // Checkbox 比纯文字行高一截 (frame padding) —— 对齐到 frame padding 才能
  // 让 bullet/文字与它同一基线, 不然这一行看起来比别的行多出一截间距.
  ImGui::AlignTextToFramePadding();
  ImGui::BulletText("%s", name);
  ImGui::SameLine(kit::em(10.0f));
  ImGui::TextColored((ok || bypassed) ? theme::kOk : theme::kBad, "%s", status_label);

  if (!ok && ack) {
    ImGui::SameLine();
    ImGui::Checkbox(ack_id, ack);
  }
}

} // namespace

void controls(app::DataHub &hub, TabEncodeState &ui, const asset::Asset &asset) {
  auto &encode_service = hub.encode_service;
  const auto &file_check_res = ui.file_check;
  bool start = false;
  if (ui.workers <= 0)
    ui.workers = base::exec::hw();

  // 在飞 (请求发出到交接收下), 不是进度面忙: 刚确认开跑那几帧 worker 还没摘请求, 全屏进度不能因此关掉
  const bool is_running = hub.encoding();
  // 开跑须同步 / 扫描都不在飞 (编码读 asset_info / items / 回测日历), 且共享数据未冻结 (特征计算在读日文件)
  const bool start_blocked = !hub.can_encode();

  if (kit::fold("编码", ImGuiTreeNodeFlags_DefaultOpen)) {
    ImGui::Indent();

    // 参数与启动挤在一行 — 平时只是看一眼, 不值得占三行
    const int max_workers = base::exec::hw();
    ImGui::SetNextItemWidth(kit::em(12.0f));
    ImGui::SliderInt("线程", &ui.workers, 1, max_workers);
    if (ImGui::IsItemHovered())
      kit::tip("编码线程数\n上限 %d (本机逻辑核)", max_workers);

    ImGui::SameLine(0.0f, kit::em(1.0f));
    ImGui::Checkbox("跳过已编", &ui.skip_existing);
    ImGui::SameLine(0.0f, kit::em(1.0f));

    if (is_running) {
      stop_button(encode_service);
      ImGui::SameLine();
      ImGui::TextColored(theme::kWarn, "编码中…");
    } else {
      // 归档核验不硬性挡住入口 — 未通过时在确认弹窗里要求"风险自负"勾选
      ImGui::BeginDisabled(start_blocked);
      if (kit::primary("开始", kit::btn_size())) {
        // 每次打开弹窗都要重新勾 —— 风险自负不跨会话累积
        ui.skip_file_check_ack = false;
        ui.skip_archive_exists_ack = false;
        ui.show_confirm_dlg = true;
      }
      ImGui::EndDisabled();
      if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled) && start_blocked)
        kit::tip("基本面同步 / 覆盖扫描 / 特征计算进行中");

      ImGui::SameLine();
      if (!file_check_res.ran)
        ImGui::TextColored(theme::kWarn, "归档未核验");
      else if (!file_check_res.dir_exists)
        ImGui::TextColored(theme::kDim, "无归档");
      else if (!file_check_res.passed())
        ImGui::TextColored(theme::kBad, "归档核验未通过");
      else
        ImGui::TextColored(theme::kOk, "归档核验通过");

      ImGui::SameLine();
      ImGui::TextDisabled("·");
      ImGui::SameLine();

      kit::text_phase(encode_service.phase.load(std::memory_order_acquire));
    }

    ImGui::Unindent();
  }

  // ==========================================================================
  // 确认弹窗
  // ==========================================================================

  if (ui.show_confirm_dlg) {
    ImGui::OpenPopup("确认编码");
    ImVec2 center = ImGui::GetMainViewport()->GetCenter();
    ImGui::SetNextWindowPos(center, ImGuiCond_Appearing, ImVec2(0.5f, 0.5f));
    ImGui::SetNextWindowSize(ImVec2(kit::em(38.0f), 0.0f));
  }

  if (ImGui::BeginPopupModal("确认编码", &ui.show_confirm_dlg, ImGuiWindowFlags_NoResize)) {
    ImGui::PushTextWrapPos(0.0f);
    ImGui::TextColored(theme::kWarn, "编码可能覆盖或损坏已有的库文件, 开始前最好把库备份到别处; 编码耗时很长, 请做好准备.");
    ImGui::PopTextWrapPos();

    // Encode 按天增量, 只编 archive 有的天 (无源缺口照常跳过) —— 两条
    // 硬性前置条件都留一个"风险自负"的旁路, 不是全有全无.
    bool can_encode = (asset.archive.exists || ui.skip_archive_exists_ack) &&
                      (file_check_res.passed() || ui.skip_file_check_ack);

    kit::section("前置条件");
    if (!file_check_res.ran) {
      render_prereq_row("归档核验", false, "未核验", &ui.skip_file_check_ack, "风险自负##skip_fc");
    } else if (!file_check_res.dir_exists) {
      render_prereq_row("归档核验", true, "不适用 (无归档)", nullptr, nullptr);
    } else if (file_check_res.passed()) {
      render_prereq_row("归档核验", true, "通过", nullptr, nullptr);
    } else {
      const std::string failed = "未通过 (" + std::to_string(file_check_res.findings.size()) + " 项)";
      render_prereq_row("归档核验", false, failed.c_str(), &ui.skip_file_check_ack, "风险自负##skip_fc");
    }
    render_prereq_row("归档路径", asset.archive.exists, asset.archive.exists ? "存在" : "不存在", &ui.skip_archive_exists_ack, "风险自负##skip_archive_exists");
    if (!can_encode)
      ImGui::TextColored(theme::kBad, "前置条件未满足, 不能编码");

    kit::section("参数");
    ImGui::BulletText("线程: %d", ui.workers);
    ImGui::BulletText("跳过已编: %s", ui.skip_existing ? "是" : "否");

    kit::section("路径");
    ImGui::BulletText("归档:");
    ImGui::SameLine();
    ImGui::TextColored(theme::kSub, "%s", asset.archive.path.c_str());
    ImGui::BulletText("逐笔:");
    ImGui::SameLine();
    ImGui::TextColored(theme::kSub, "%s", asset.orders.path.c_str());

    kit::section("区间");
    ImGui::BulletText("回测: %s ~ %s", base::dense(asset.backtest.start).c_str(), base::dense(asset.backtest.end).c_str());
    if (asset.archive.exists)
      ImGui::BulletText("归档: %s ~ %s", base::dense(asset.archive.min_date).c_str(), base::dense(asset.archive.max_date).c_str());
    if (asset.orders.exists)
      ImGui::BulletText("逐笔: %s ~ %s", base::dense(asset.orders.min_date).c_str(), base::dense(asset.orders.max_date).c_str());

    // 底栏: [开始] [取消] 靠右
    ImGui::Separator();
    const float bar_w = 2.0f * kit::em(kit::kBtnEm) + ImGui::GetStyle().ItemSpacing.x;
    ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.0f, ImGui::GetContentRegionAvail().x - bar_w));
    ImGui::BeginDisabled(!can_encode || start_blocked);
    if (kit::primary("开始", kit::btn_size())) {
      ui.show_confirm_dlg = false;
      ui.show_progress_fullscreen = true;
      start = true;
      ui.start_time = ImGui::GetTime();
    }
    ImGui::EndDisabled();
    ImGui::SameLine();
    if (ImGui::Button("取消", kit::btn_size()))
      ui.show_confirm_dlg = false;

    ImGui::EndPopup();
  }

  // ==========================================================================
  // 全屏进度 (编码在飞时)
  // ==========================================================================

  if (ui.show_progress_fullscreen && is_running) {
    ImGui::SetNextWindowPos(ImVec2(0, 0));
    ImGui::SetNextWindowSize(ImGui::GetIO().DisplaySize);
    if (ImGui::Begin("编码进度", nullptr, ImGuiWindowFlags_NoTitleBar | ImGuiWindowFlags_NoResize | ImGuiWindowFlags_NoMove | ImGuiWindowFlags_NoCollapse)) {
      // 居中一栏 (宽 kit::em(26)): 标题 · 交易日进度条 · 读数卡 · 停止
      const ImVec2 window_size = ImGui::GetWindowSize();
      const float col_w = kit::em(26.0f), col_x = (window_size.x - col_w) * 0.5f;
      const auto line = [&] { ImGui::SetCursorPosX(col_x); };
      ImGui::SetCursorPosY(window_size.y * 0.5f - kit::em(6.0f));

      line();
      ImGui::TextColored(theme::kAcc, "编码中…");

      // 交易日进度 (进度面: 已定案天数, 含秒回的天)
      const size_t days_done = encode_service.done.load(std::memory_order_relaxed);
      const size_t days_total = encode_service.total.load(std::memory_order_relaxed);
      const float dates_progress = days_total > 0 ? (float)days_done / days_total : 0.0f;
      line();
      ImGui::Text("交易日 %zu / %zu (%.1f%%)", days_done, days_total, dates_progress * 100.0f);
      line();
      ImGui::ProgressBar(dates_progress, ImVec2(col_w, 0.0f), "");

      ImGui::Dummy(ImVec2(0.0f, kit::em(0.5f)));
      // 条数只有跑过明细扫描才有值 (见 asset::Asset::orders), 没有就不占一行
      const double elapsed = ImGui::GetTime() - ui.start_time;
      if (asset.orders.backtest_orders > 0) {
        line();
        ImGui::TextDisabled("逐笔条数");
        ImGui::SameLine(col_x + kit::em(6.0f));
        ImGui::Text("%s", base::count(static_cast<double>(asset.orders.backtest_orders)).c_str());
      }
      line();
      ImGui::TextDisabled("用时");
      ImGui::SameLine(col_x + kit::em(6.0f));
      ImGui::Text("%s", base::dur(elapsed).c_str());
      line();
      ImGui::TextDisabled("速度");
      ImGui::SameLine(col_x + kit::em(6.0f));
      ImGui::Text("%.2f 天/秒", elapsed > 0.0 ? days_done / elapsed : 0.0);

      ImGui::Dummy(ImVec2(0.0f, kit::em(0.5f)));
      ImGui::SetCursorPosX(col_x + (col_w - kit::em(kit::kBtnEm)) * 0.5f);
      stop_button(encode_service);
    }
    ImGui::End();
  } else if (start) {
    hub.encode(ui.workers, ui.skip_existing);
  } else {
    ui.show_progress_fullscreen = false;
  }
}

} // namespace data::gui::detail
