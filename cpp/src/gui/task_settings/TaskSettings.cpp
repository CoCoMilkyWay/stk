#include "gui/task_settings/TaskSettings.hpp"
#include "api/bigquant/client.hpp"
#include "api/tushare/client.hpp"
#include "disk/Disk.hpp"
#include "fundamental/Spec.hpp"
#include "gui/Tasks.hpp"
#include "imgui.h"
#include "misc/cross_platform.hpp"
#include "shared/SharedData.hpp"
#include <algorithm>
#include <cassert>
#include <charconv>
#include <ctime>
#include <filesystem>
#include <iostream>
#include <ranges>
#include <string_view>

namespace GUI::Tasks {
namespace {

// Settings task - config management with auto-sync
class SettingsTask {
private:
  // 数值配置上次合法值: 失焦校验越界时回退用 (避免越界值进 cfg/落盘)
  double last_commission = 0, last_stamp = 0, last_transfer = 0, last_fixed_impact = 0, last_top = 0;

  // Date picker state
  struct DatePickerState {
    int year = 2025;
    int month = 1;
    int day = 1;
    bool is_open = false;
  };
  DatePickerState start_picker;

  // 比率按 "万 X" 显示 / 输入 (万 1 = 0.0001), 存储仍是比率
  static void InputWan(const char *id, double &ratio) {
    double wan = ratio * 1e4;
    if (ImGui::InputDouble(id, &wan, 0.0, 0.0, "%.2f"))
      ratio = wan / 1e4;
  }

  // Helper: Draw date picker
  bool DrawDatePicker(const char *label, const char *popup_id, char *date_buf, size_t buf_size, DatePickerState &state) {
    bool changed = false;

    // Input field with button
    ImGui::PushItemWidth(-100);
    ImGui::InputText(label, date_buf, buf_size, ImGuiInputTextFlags_CharsDecimal);
    if (ImGui::IsItemDeactivatedAfterEdit()) {
      changed = true;
    }
    ImGui::PopItemWidth();

    ImGui::SameLine();
    char btn_id[64];
    snprintf(btn_id, sizeof(btn_id), "\xef\x81\xb3##%s", popup_id); // Nerd Font calendar icon
    if (ImGui::Button(btn_id)) {
      // Parse date when opening popup
      if (strlen(date_buf) >= 10) {
        auto parts = std::string_view(date_buf) | std::views::split('-');
        auto it = parts.begin();
        std::from_chars((*it).data(), (*it).data() + std::ranges::distance(*it), state.year);
        ++it;
        std::from_chars((*it).data(), (*it).data() + std::ranges::distance(*it), state.month);
        ++it;
        std::from_chars((*it).data(), (*it).data() + std::ranges::distance(*it), state.day);
      }
      state.is_open = true;
      ImGui::OpenPopup(popup_id);
    }

    // Date picker popup
    if (ImGui::BeginPopup(popup_id)) {
      ImGui::Text("选择日期");
      ImGui::Separator();

      // Year and month selectors
      ImGui::SetNextItemWidth(100);
      ImGui::InputInt("年", &state.year, 1, 10);
      state.year = std::max(2000, std::min(2100, state.year));

      ImGui::SameLine();
      ImGui::SetNextItemWidth(80);
      ImGui::InputInt("月", &state.month, 1, 1);
      state.month = std::max(1, std::min(12, state.month));

      ImGui::Separator();

      // Calendar grid
      const char *weekdays[] = {"日", "一", "二", "三", "四", "五", "六"};

      // Days in month
      int days_in_month[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
      bool is_leap = (state.year % 4 == 0 && state.year % 100 != 0) || (state.year % 400 == 0);
      if (is_leap)
        days_in_month[1] = 29;
      int max_days = days_in_month[state.month - 1];

      // Calculate first weekday using Zeller's formula
      int y = state.year;
      int m = state.month;
      if (m < 3) {
        m += 12;
        y--;
      }
      int K = y % 100;
      int J = y / 100;
      int first_weekday = (1 + (13 * (m + 1)) / 5 + K + K / 4 + J / 4 - 2 * J) % 7;
      first_weekday = (first_weekday + 6) % 7; // Adjust: 0=Sun, 6=Sat

      // Draw weekday headers (use Dummy for spacing)
      ImGui::PushStyleColor(ImGuiCol_Text, ImVec4(0.7f, 0.7f, 0.7f, 1.0f));
      for (int i = 0; i < 7; i++) {
        ImGui::Button(weekdays[i], ImVec2(32, 0));
        if (i < 6)
          ImGui::SameLine(0, 2);
      }
      ImGui::PopStyleColor();

      ImGui::Separator();

      // Draw calendar
      int current_day = 1;
      for (int week = 0; week < 6 && current_day <= max_days; week++) {
        for (int dow = 0; dow < 7; dow++) {
          ImGui::PushID(week * 7 + dow);

          if (week == 0 && dow < first_weekday) {
            ImGui::Dummy(ImVec2(32, 0));
          } else if (current_day <= max_days) {
            char btn_label[16];
            snprintf(btn_label, sizeof(btn_label), "%2d", current_day);

            bool is_selected = (current_day == state.day);
            if (is_selected) {
              ImGui::PushStyleColor(ImGuiCol_Button, ImVec4(0.26f, 0.59f, 0.98f, 0.80f));
              ImGui::PushStyleColor(ImGuiCol_ButtonHovered, ImVec4(0.26f, 0.59f, 0.98f, 1.00f));
              ImGui::PushStyleColor(ImGuiCol_ButtonActive, ImVec4(0.06f, 0.53f, 0.98f, 1.00f));
            }

            if (ImGui::Button(btn_label, ImVec2(32, 0))) {
              state.day = current_day;
              snprintf(date_buf, buf_size, "%04d-%02d-%02d", state.year, state.month, state.day);
              changed = true;
              state.is_open = false;
              ImGui::CloseCurrentPopup();
            }

            if (is_selected) {
              ImGui::PopStyleColor(3);
            }

            current_day++;
          } else {
            ImGui::Dummy(ImVec2(32, 0));
          }

          ImGui::PopID();
          if (dow < 6)
            ImGui::SameLine(0, 2);
        }
      }

      ImGui::Separator();
      if (ImGui::Button("今天", ImVec2(80, 0))) {
        auto now = std::time(nullptr);
        std::tm tm_now = safe_localtime(&now);
        state.year = tm_now.tm_year + 1900;
        state.month = tm_now.tm_mon + 1;
        state.day = tm_now.tm_mday;
        snprintf(date_buf, buf_size, "%04d-%02d-%02d", state.year, state.month, state.day);
        changed = true;
        state.is_open = false;
        ImGui::CloseCurrentPopup();
      }
      ImGui::SameLine();
      if (ImGui::Button("关闭", ImVec2(80, 0))) {
        state.is_open = false;
        ImGui::CloseCurrentPopup();
      }

      ImGui::EndPopup();
    } else {
      state.is_open = false;
    }

    return changed;
  }

  void EnsureConfigReady(SharedData &data) {
    auto &ts = data.task_state.settings;
    if (ts.initialized) {
      return;
    }
    data.config.log_callback = [](const std::string &msg) {
      std::cout << msg << std::endl;
    };
    data.config.Initialize();
    ts.initialized = true;
    last_commission = data.config.fee.commission;
    last_stamp = data.config.fee.stamp;
    last_transfer = data.config.fee.transfer;
    last_fixed_impact = data.config.fee.impact;
    last_top = data.config.cost.top;
  }

  // 每帧维护 (无论选中): 状态标签 + 自动落盘 —— 切走 Settings 后 dirty 配置照样落盘
  void MaintainAutoSync(SharedData &data) {
    auto &ts = data.task_state.settings;
    Config &cfg = data.config;

    if (!ts.initialized) {
      ts.status = TaskState::Settings::Status::Initializing;
      return;
    }

    ts.status = cfg.dirty ? TaskState::Settings::Status::Syncing : TaskState::Settings::Status::Synced;

    cfg.AutoSync();
  }

  bool DrawPeriodSection(Config &cfg) {
    bool changed = false;
    if (ImGui::CollapsingHeader("回测日历起点 / 联网同步", ImGuiTreeNodeFlags_DefaultOpen)) {
      if (ImGui::BeginTable("period_table", 2,
                            ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Resizable |
                                ImGuiTableFlags_NoSavedSettings)) {
        ImGui::TableSetupColumn("Label", ImGuiTableColumnFlags_WidthFixed, 150);
        ImGui::TableSetupColumn("Value", ImGuiTableColumnFlags_WidthStretch);

        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("开始日期");
        if (ImGui::IsItemHovered()) {
          ImGui::SetTooltip("回测日历 (L2 编码 / Lob 库) 起始日 (YYYY-MM-DD).\n"
                            "末日由数据定: 编码到末个 L2 日, Lob 库到首个待编码日之前, all 库到分钟线与基本面都齐的末日.");
        }
        ImGui::TableNextColumn();
        if (DrawDatePicker("##start", "start_date_picker", cfg.start_date_buf, sizeof(cfg.start_date_buf), start_picker)) {
          cfg.start_date = misc::parse_ymd(cfg.start_date_buf);
          assert(cfg.start_date);
          changed = true;
        }

        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("同步基本面");
        if (ImGui::IsItemHovered()) {
          ImGui::SetTooltip("启动 / Update 时是否联网同步 BigQuant 日频表 + Tushare 基本面 parquet.\n"
                            "关闭 = 不拉基本面 (零配额); 本地 parquet 照常消费.");
        }
        ImGui::TableNextColumn();
        if (ImGui::Checkbox("##sync_fundamental", &cfg.sync_fundamental)) {
          changed = true;
        }

        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("同步分钟线");
        if (ImGui::IsItemHovered()) {
          ImGui::SetTooltip("基本面之后是否联网补齐 BigQuant 分钟线 bar1m (一日一条查询, 1 cell / ~100MB).\n"
                            "两项全关 = 只本地构建 AssetInfo (零网络), Audit 不可用.");
        }
        ImGui::TableNextColumn();
        if (ImGui::Checkbox("##sync_bar1m", &cfg.sync_bar1m)) {
          changed = true;
        }

        // 税佣 (比率; 标签是毛收益, 这里只供消费端事后扣)
        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("佣金 (双边)");
        if (ImGui::IsItemHovered())
          ImGui::SetTooltip("单位万 (万 1 = 0.0001); 买卖各扣一次. 标签 (LabelBar) 不含税佣, Inspect 图 1 事后扣");
        ImGui::TableNextColumn();
        ImGui::SetNextItemWidth(120);
        InputWan("万##commission", cfg.fee.commission);
        if (ImGui::IsItemDeactivatedAfterEdit()) {
          if (cfg.fee.commission >= 0.0 && cfg.fee.commission < 0.01) {
            last_commission = cfg.fee.commission;
            changed = true;
          } else {
            std::cout << "警告: 佣金越界 (须在 [万 0, 万 100)), 保留旧值" << std::endl;
            cfg.fee.commission = last_commission;
          }
        }

        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("印花税 (卖出)");
        if (ImGui::IsItemHovered())
          ImGui::SetTooltip("单位万 (现行万 5); 只卖出单边. 不分日期, 统一按现行标准");
        ImGui::TableNextColumn();
        ImGui::SetNextItemWidth(120);
        InputWan("万##stamp", cfg.fee.stamp);
        if (ImGui::IsItemDeactivatedAfterEdit()) {
          if (cfg.fee.stamp >= 0.0 && cfg.fee.stamp < 0.01) {
            last_stamp = cfg.fee.stamp;
            changed = true;
          } else {
            std::cout << "警告: 印花税越界 (须在 [万 0, 万 100)), 保留旧值" << std::endl;
            cfg.fee.stamp = last_stamp;
          }
        }

        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("过户费 (双边)");
        if (ImGui::IsItemHovered())
          ImGui::SetTooltip("单位万 (现行万 0.1); 买卖各扣一次");
        ImGui::TableNextColumn();
        ImGui::SetNextItemWidth(120);
        InputWan("万##transfer", cfg.fee.transfer);
        if (ImGui::IsItemDeactivatedAfterEdit()) {
          if (cfg.fee.transfer >= 0.0 && cfg.fee.transfer < 0.01) {
            last_transfer = cfg.fee.transfer;
            changed = true;
          } else {
            std::cout << "警告: 过户费越界 (须在 [万 0, 万 100)), 保留旧值" << std::endl;
            cfg.fee.transfer = last_transfer;
          }
        }

        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("固定冲击 (模拟)");
        if (ImGui::IsItemHovered())
          ImGui::SetTooltip("单位万 (20bp = 万 20); 不按金额变. 标签 exit 是分钟 VWAP 不含冲击, Lob 库建仓冲击按深度精确算 (lb_cost_*);\n"
                            "扣冲击时平仓侧统一扣这一常数 (做多卖出); 固定段 (因子没用 lob 叶时唯一的段) 建仓也按它");
        ImGui::TableNextColumn();
        ImGui::SetNextItemWidth(120);
        InputWan("万##fixed_impact", cfg.fee.impact);
        if (ImGui::IsItemDeactivatedAfterEdit()) {
          if (cfg.fee.impact >= 0.0 && cfg.fee.impact < 0.05) {
            last_fixed_impact = cfg.fee.impact;
            changed = true;
          } else {
            std::cout << "警告: 固定冲击越界 (须在 [万 0, 万 500)), 保留旧值" << std::endl;
            cfg.fee.impact = last_fixed_impact;
          }
        }

        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("盘口冲击封顶");
        if (ImGui::IsItemHovered())
          ImGui::SetTooltip("单位万 (1%% = 万 100). 盘口段的买 / 卖冲击 (lb_cost_*) 进账时逐格按此封顶: 深度吃穿 / 涨跌停成交的格原值可达百分之几,\n"
                            "会把净线整体砸穿 (过罚); 封顶后最多扣这么多, 可执行性另议. 两侧同封. Run / Inspect / 组合下次计算生效");
        ImGui::TableNextColumn();
        ImGui::SetNextItemWidth(120);
        InputWan("万##cost_top", cfg.cost.top);
        if (ImGui::IsItemDeactivatedAfterEdit()) {
          if (cfg.cost.top > 0.0 && cfg.cost.top <= 0.2) {
            last_top = cfg.cost.top;
            changed = true;
          } else {
            std::cout << "警告: 盘口冲击封顶越界 (须在 (万 0, 万 2000]), 保留旧值" << std::endl;
            cfg.cost.top = last_top;
          }
        }
        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("成本金额段");
        if (ImGui::IsItemHovered())
          ImGui::SetTooltip("固定 = 两侧量 × 固定冲击; 5w / 30w … = 盘口段 (Lob 库 L_1min 的买 / 卖冲击列, 分钟各层按行末分钟取, 日层无盘口段 → 固定),\n"
                            "评估域并入同池 Lob 库 (须已算, 落盘日取交集). Run / Inspect / 组合 / Agent 同一段, 下次计算生效");
        ImGui::TableNextColumn();
        ImGui::SetNextItemWidth(120);
        if (ImGui::BeginCombo("##cost_amt", amt_name(cfg.cost.amt).c_str())) {
          for (int a = 0; a < kAmtCount; ++a)
            if (ImGui::Selectable(amt_name(static_cast<AmtId>(a)).c_str(), cfg.cost.amt == a) && cfg.cost.amt != a) {
              cfg.cost.amt = static_cast<AmtId>(a);
              changed = true;
            }
          ImGui::EndCombo();
        }

        ImGui::EndTable();
      }
    }
    return changed;
  }

  bool DrawPathSection(Config &cfg) {
    bool changed = false;
    if (ImGui::CollapsingHeader("路径", ImGuiTreeNodeFlags_DefaultOpen)) {
      ImGui::TextWrapped("请尽量使用GPT分区 + XFS文件系统 以满足海量小文件的高性能读写需求");
      ImGui::Spacing();

      if (ImGui::BeginTable("path_table", 2,
                            ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Resizable |
                                ImGuiTableFlags_NoSavedSettings)) {
        ImGui::TableSetupColumn("Label", ImGuiTableColumnFlags_WidthFixed, 150);
        ImGui::TableSetupColumn("Value", ImGuiTableColumnFlags_WidthStretch);

        static const std::string repo = disk::root().string();
        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::AlignTextToFramePadding();
        ImGui::Text("Repository");
        if (ImGui::IsItemHovered()) {
          ImGui::SetTooltip("仓库根: 其下 output/ 的布局固定 (disk/Disk.hpp), 换盘用符号链接");
        }
        ImGui::TableNextColumn();
        ImGui::PushStyleColor(ImGuiCol_Text, ImVec4(0.6f, 0.8f, 1.0f, 1.0f));
        ImGui::TextWrapped("%s", repo.c_str());
        ImGui::PopStyleColor();

        auto draw_path_row = [&](const char *label, const char *tooltip, const char *input_id, char *buffer, size_t size, std::string &target) {
          ImGui::TableNextRow();
          ImGui::TableNextColumn();
          ImGui::AlignTextToFramePadding();
          ImGui::Text("%s", label);
          if (ImGui::IsItemHovered()) {
            ImGui::SetTooltip("%s", tooltip);
          }
          ImGui::TableNextColumn();
          ImGui::SetNextItemWidth(-1);
          ImGui::InputText(input_id, buffer, size);
          if (ImGui::IsItemDeactivatedAfterEdit()) {
            target = buffer;
            changed = true;
          }
        };

        draw_path_row("Archive Dir",
                      "L2原始CSV压缩包目录: YYYY/YYYYMM/YYYYMMDD.rar",
                      "##archive_dir",
                      cfg.archive_dir_buf,
                      sizeof(cfg.archive_dir_buf),
                      cfg.archive_dir);

        ImGui::EndTable();
      }
    }
    return changed;
  }

  bool DrawCsvSection(Config &cfg) {
    bool changed = false;
    if (ImGui::CollapsingHeader("L2原始数据", ImGuiTreeNodeFlags_DefaultOpen)) {
      if (ImGui::BeginTable("csv_table", 2,
                            ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Resizable |
                                ImGuiTableFlags_NoSavedSettings)) {
        ImGui::TableSetupColumn("Label", ImGuiTableColumnFlags_WidthFixed, 150);
        ImGui::TableSetupColumn("Value", ImGuiTableColumnFlags_WidthStretch);

        auto draw_csv_row = [&](const char *label, const char *tooltip, const char *input_id, char *buffer, size_t size, std::string &target) {
          ImGui::TableNextRow();
          ImGui::TableNextColumn();
          ImGui::AlignTextToFramePadding();
          ImGui::Text("%s", label);
          if (ImGui::IsItemHovered()) {
            ImGui::SetTooltip("%s", tooltip);
          }
          ImGui::TableNextColumn();
          ImGui::SetNextItemWidth(-1);
          ImGui::InputText(input_id, buffer, size);
          if (ImGui::IsItemDeactivatedAfterEdit()) {
            target = buffer;
            changed = true;
          }
        };

        draw_csv_row("Market Data CSV",
                     "3秒快照(tick)文件名",
                     "##csv_market",
                     cfg.csv_market_data_buf,
                     sizeof(cfg.csv_market_data_buf),
                     cfg.csv_market_data);
        draw_csv_row("Market Trade CSV",
                     "逐笔成交(trade)文件名",
                     "##csv_trade",
                     cfg.csv_market_trade_buf,
                     sizeof(cfg.csv_market_trade_buf),
                     cfg.csv_market_trade);
        draw_csv_row("Market Order CSV",
                     "逐笔委托(order)文件名",
                     "##csv_order",
                     cfg.csv_market_order_buf,
                     sizeof(cfg.csv_market_order_buf),
                     cfg.csv_market_order);

        ImGui::EndTable();
      }
    }
    return changed;
  }

  // 只读一行: 与 draw_xxx_row 同构 (Label/Tooltip/Value 三段), 只是 Value 用
  // TextDisabled 而不是 InputText —— 这些是编译期常量 (namespace config, 不
  // 进 settings.json), 标灰即表明"能看不能改".
  static void draw_readonly_row(const char *label, const char *tooltip, const std::string &value) {
    ImGui::TableNextRow();
    ImGui::TableNextColumn();
    ImGui::AlignTextToFramePadding();
    ImGui::Text("%s", label);
    if (ImGui::IsItemHovered()) {
      ImGui::SetTooltip("%s", tooltip);
    }
    ImGui::TableNextColumn();
    ImGui::TextDisabled("%s", value.c_str());
  }

  bool DrawDatabaseSection(Config &cfg) {
    bool changed = false;
    if (ImGui::CollapsingHeader("数据库配置", ImGuiTreeNodeFlags_DefaultOpen)) {
      ImGui::TextWrapped("encode 始终全市场日频, A 轴来自基本面股票全量 (注册表 output/data/fundamental/asset_axis.json);"
                         " 特征库在 Beta → Compute (all.bar) 与 Alpha → Compute (all.lob / 各池) 页计算.");
      ImGui::Spacing();

      auto readonly_table = [](const char *table_id, auto draw_rows) {
        if (ImGui::BeginTable(table_id, 2,
                              ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Resizable |
                                  ImGuiTableFlags_NoSavedSettings)) {
          ImGui::TableSetupColumn("Label", ImGuiTableColumnFlags_WidthFixed, 150);
          ImGui::TableSetupColumn("Value", ImGuiTableColumnFlags_WidthStretch);
          draw_rows();
          ImGui::EndTable();
        }
      };

      // 数据源凭据 (与官方 CLI / 控制台 token 同源, 永不回传)
      ImGui::SeparatorText("数据源凭据");
      readonly_table("db_credential_table", [] {
        draw_readonly_row("BigQuant AK", "Flight Basic Token 用户名", bigquant::kAk);
        draw_readonly_row("BigQuant SK", "Flight Basic Token 密码 (永不回传)", bigquant::kSk);
        draw_readonly_row("Tushare Token", "Tushare pro token (*_vip 接口需 5000+ 积分)", tushare::kToken);
      });

      // 数据源端点 (host / port / 超时 / 重试)
      ImGui::SeparatorText("数据源端点");
      readonly_table("db_endpoint_table", [] {
        draw_readonly_row("BigQuant Host", "数据面: 明文 gRPC + Arrow IPC RecordBatch, 零拷贝", bigquant::kHost);
        draw_readonly_row("BigQuant Port", "Arrow Flight (grpc+tcp)", std::to_string(bigquant::kPort));
        draw_readonly_row("gRPC Max Metadata", "SDK 默认 8KB 会被 JWT 撑爆 [bytes]", std::to_string(bigquant::kGrpcMaxMetadataSize));
        draw_readonly_row("Tushare Host", "明文 JSON POST, 三张事件表", tushare::kHost);
        draw_readonly_row("Tushare Port", "走 80, 省掉 SSL 依赖", std::to_string(tushare::kPort));
      });

      // 同步参数 (落地 output/data/fundamental/YYYY-MM/*.parquet)
      ImGui::SeparatorText("同步参数");
      readonly_table("db_sync_table", [] {
        draw_readonly_row("Sync Start", "数据同步起点, 与回测窗口语义不同, 不随其收窄", misc::dash(fundamental::kSyncStart));
        draw_readonly_row("Lookback Days", "月末仍在窗口内视为开放月 (兜服务端回填修订)", std::to_string(fundamental::kLookbackDays));
        draw_readonly_row("Dedup Window", "parquet mtime 距今 < 该值则本表跳过 [s]", std::to_string(fundamental::kDedupSeconds));
      });

      ImGui::Spacing();
      ImGui::TextDisabled("以上均为编译期常量 (各数据源 client / fundamental/Spec.hpp), 不进 settings.json");
    }
    return changed;
  }

  void DrawStatusFooter(const Config &cfg) const {
    ImGui::TextWrapped("File:");
    ImGui::TextDisabled("%s", cfg.filepath.c_str());

    ImGui::Spacing();
    ImGui::Separator();
    ImGui::Spacing();

    ImGui::Text("Status:");
    if (cfg.dirty) {
      ImGui::TextColored(ImVec4(1.0f, 0.5f, 0.0f, 1.0f), "Pending\nsave...");
    } else {
      ImGui::TextColored(ImVec4(0.0f, 1.0f, 0.0f, 1.0f), "Synced");
    }
  }

public:
  const char *GetName() const {
    return "Settings";
  }

  // 与 Draw/选中态解耦: 创建后立即落盘配置到内存, 让 Database 等任务的
  // Init 能在第一帧前拿到真实 backtest range (顺序见 Tasks.cpp::CreateAllTasks).
  void Init(SharedData &data) {
    EnsureConfigReady(data);
  }

  // 每帧 (无论选中): 状态标签 + AutoSync
  void Update(SharedData &data) {
    MaintainAutoSync(data);
  }

  // 任务行状态标签 (子行无)
  TaskStatus Status(const SharedData &data, int /*idx*/) const {
    switch (data.task_state.settings.status) {
    case TaskState::Settings::Status::Initializing:
      return {TaskStatus::Kind::Muted, "initializing"};
    case TaskState::Settings::Status::Syncing:
      return {TaskStatus::Kind::Busy, "syncing"};
    case TaskState::Settings::Status::Synced:
      return {TaskStatus::Kind::Ready, "done"};
    case TaskState::Settings::Status::None:
      break;
    }
    return {};
  }

  void Draw(SharedData &data, int /*idx*/) {
    Config &cfg = data.config;
    bool changed = false;

    // Left side: Config panel
    ImGui::BeginChild("ConfigPanel", ImVec2(800, 0), false);
    changed |= DrawPeriodSection(cfg);
    changed |= DrawPathSection(cfg);
    changed |= DrawCsvSection(cfg);
    changed |= DrawDatabaseSection(cfg);

    if (changed) {
      cfg.MarkDirty();
    }
    ImGui::EndChild();

    // Right side: Status bar
    ImGui::SameLine();
    ImGui::BeginChild("StatusPanel", ImVec2(200, 0), false);
    DrawStatusFooter(cfg);
    ImGui::EndChild();
  }
};

} // namespace

TaskHandle CreateSettingsTask() {
  auto instance = std::make_shared<SettingsTask>();

  TaskHandle handle;
  handle.name = instance->GetName();
  handle.storage = instance;
  handle.Init = [instance](SharedData &data) { instance->Init(data); };
  handle.Update = [instance](SharedData &data) { instance->Update(data); };
  handle.Status = [instance](const SharedData &data, int idx) { return instance->Status(data, idx); };
  handle.Draw = [instance](SharedData &data, int idx) { instance->Draw(data, idx); };
  handle.Destroy = [instance]() mutable { instance.reset(); };

  return handle;
}

} // namespace GUI::Tasks
