#include "data/engine/fund/Spec.hpp"
#include "data/gui/tab/sync/Common.hpp"
#include "imgui.h"
#include "lib/base/time/Date.hpp"
#include "lib/disk/Disk.hpp"
#include "shared/app/TaskStatus.hpp"
#include "shared/gui/theme/Theme.hpp"

#include <algorithm>
#include <cstdint>

namespace data::gui::detail {

namespace {

// 全部已核表的合计 (核对卡的读数)
struct AuditSum {
  std::size_t pend = 0, audited = 0, bad = 0, audited_m = 0, frozen_m = 0;
  std::int64_t repair = 0, full = 0;
  std::string updated;
};

AuditSum audit_sum(const app::SyncState &state) {
  AuditSum s;
  for (std::size_t i = 0; i < fund::kSpecs.size(); ++i) {
    if (!fund::audited(fund::kSpecs[i]))
      continue;
    const app::AuditStat &t = state.tables[i].audit;
    s.pend += t.frozen_months - std::min(t.audited_months, t.frozen_months);
    s.audited += t.audited() ? 1 : 0;
    s.bad += t.bad_days > 0 ? 1 : 0;
    s.audited_m += t.audited_months;
    s.frozen_m += t.frozen_months;
    s.repair += t.repair_cells;
    s.full += t.full_cells;
    s.updated = std::max(s.updated, t.updated);
  }
  return s;
}

// 进度条撑满本行余下 (色 = 进行中; total 0 = 不定进度)
void progress_bar(std::size_t done, std::size_t total, const char *overlay) {
  const float frac = total > 0 ? static_cast<float>(done) / static_cast<float>(total)
                               : -1.0f * static_cast<float>(ImGui::GetTime());
  ImVec4 c = kit::status_color(state::TaskStatus::Kind::Busy);
  c.w = 0.55f;
  ImGui::PushStyleColor(ImGuiCol_PlotHistogram, c);
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kHi);
  ImGui::ProgressBar(frac, ImVec2(-1.0f, 0.0f), overlay);
  ImGui::PopStyleColor(2);
}

// ---- 上: 同步 ⇄ 核对 两张卡 ----

// 操作行的钮宽: 两卡同一把尺 (宽钮 = 最长的钮名; 窄钮两个并排恰等于一个宽钮 → 两卡的进度条同一起点)
float btn_w(bool wide) {
  const ImGuiStyle &st = ImGui::GetStyle();
  const float w = ImGui::CalcTextSize("更新 (同步 + 重建)").x + 2.0f * st.FramePadding.x + em(1.0f);
  return wide ? w : (w - st.ItemSpacing.x) * 0.5f;
}

// 一张卡: 浅面板 (高随内容) + 左缘状态竖条 (与组头同一种标记)
template <class Body>
void card(const char *id, state::TaskStatus::Kind k, const Body &body) {
  kit::begin_box(id, kit::Tone::Light);
  body();
  const ImVec2 p = ImGui::GetWindowPos(), s = ImGui::GetWindowSize();
  const float r = em(0.35f);
  stripe(ImVec2(p.x + 1.0f, p.y + r), ImVec2(p.x + 1.0f + em(kStripeEm), p.y + s.y - r), k);
  kit::end_panel();
}

// 卡的标题行: 名 (节标题色) [状态] 注 (淡; 悬停 = tip_text)
void card_title(const char *name, const state::TaskStatus &st, const char *note, const char *tip_text) {
  ImGui::TextColored(kit::theme::kAcc, "%s", name);
  ImGui::SameLine(0.0f, em(0.8f));
  chip(st);
  ImGui::SameLine(0.0f, em(0.8f));
  ImGui::TextDisabled("%s", note);
  if (*tip_text && ImGui::IsItemHovered())
    kit::tip("%s", tip_text);
}

// 卡的读数: 3 行 × 两对 "名 值" (名淡; 名列定宽 = 四个汉字 → 两卡的值列上下对齐); 值由 val(i) 画, i = 行 × 2 + 对
template <class Val>
void kv_grid(const char *id, const char *const (&keys)[6], const Val &val) {
  if (!ImGui::BeginTable(id, 4, ImGuiTableFlags_SizingFixedFit))
    return;
  const float kw = ImGui::CalcTextSize("四个汉字").x;
  for (int c = 0; c < 4; ++c)
    ImGui::TableSetupColumn(nullptr, c % 2 ? ImGuiTableColumnFlags_WidthStretch : ImGuiTableColumnFlags_WidthFixed, c % 2 ? 1.0f : kw);
  for (int i = 0; i < 6; ++i) {
    if (i % 2 == 0)
      ImGui::TableNextRow();
    ImGui::TableNextColumn();
    ImGui::TextDisabled("%s", keys[i]);
    ImGui::TableNextColumn();
    val(i);
  }
  ImGui::EndTable();
}

void sync_card(const SyncFrame &frame, const state::TaskStatus &status) {
  const app::SyncState &s = frame.state;
  const bool own = !s.msg.empty() && !frame.run.audit_busy; // message 此刻归同步卡 (核对 / 修复时归核对卡)
  const char *msg = own ? s.msg.c_str() : "联网同步 → 重建 asset::Info";
  card_title("同步", status, msg, own ? msg : "");

  if (frame.run.sync_busy) {
    if (kit::tone("停止同步", theme::kBad, ImVec2(btn_w(true), 0.0f)))
      frame.act = {Act::Cancel, {}};
    if (ImGui::IsItemHovered())
      kit::tip("当前查询跑完即停, 余下同步任务跳过, 照常重建 asset::Info");
    ImGui::SameLine();
    progress_bar(frame.run.done, frame.run.total, phase_name(frame.run.phase));
  } else {
    ImGui::BeginDisabled(frame.disable_update);
    if (kit::primary("更新 (同步 + 重建)", ImVec2(btn_w(true), 0.0f)))
      frame.act = {Act::Update, {}};
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("先齐交易日历, 再纯本地水位判定 → 各道并行 (道内多路) 流水同步 → 重建 asset::Info\n"
               "已到水位时零网络, 秒级完成; 新浪当日不在其中 (Market 任务起后常驻轮询)");
  }

  static constexpr const char *kKeys[6] = {"资产", "交易日", "复权因子", "日历", "周配额", "上次构建"};
  const bool built = !s.last_update.empty();
  kv_grid("##sync_kv", kKeys, [&](int i) {
    switch (i) {
    case 0:
      built ? ImGui::Text("%s 只", base::thou(static_cast<double>(s.n_stocks)).c_str()) : na();
      break;
    case 1:
      built ? ImGui::Text("%s 天", base::thou(static_cast<double>(s.n_trading_days)).c_str()) : na();
      break;
    case 2:
      built ? ImGui::Text("%s 只", base::thou(static_cast<double>(s.n_factor_stocks)).c_str()) : na();
      break;
    case 3:
      (built && s.date_range_start) ? ImGui::Text("%s ~ %s", base::dash(s.date_range_start).c_str(), base::dash(s.date_range_end).c_str()) : na();
      break;
    case 4:
      if (s.quota_time.empty()) {
        ImGui::TextDisabled("未取到");
        if (ImGui::IsItemHovered())
          kit::tip("BigQuant 本周配额\n联网同步或核对时刷新");
        break;
      }
      {
        const double left = 1.0 - static_cast<double>(s.quota_used) / static_cast<double>(s.quota_weekly);
        ImGui::TextColored(left >= 0.5 ? theme::kOk : left >= 0.2 ? theme::kWarn
                                                                  : theme::kBad,
                           "剩余 %.1f%%", left * 100.0);
        if (ImGui::IsItemHovered())
          kit::tip("BigQuant 本周配额\n剩余 / 周配额\t%s / %s cells\n读于\t%s\n• 每周重置",
                   base::thou(static_cast<double>(s.quota_weekly - s.quota_used)).c_str(),
                   base::thou(static_cast<double>(s.quota_weekly)).c_str(), s.quota_time.c_str());
      }
      break;
    default:
      built ? ImGui::TextUnformatted(s.last_update.c_str()) : na();
      break;
    }
  });
}

// 核对卡的状态 (与 sync_status 对仗: 进行中 / 未扫 / 未核 / 有差异 / 一致)
state::TaskStatus audit_status(const SyncFrame &frame, const AuditSum &a) {
  using K = state::TaskStatus::Kind;
  return frame.run.audit_busy ? state::TaskStatus{K::Busy, frame.state.op == app::SyncOp::Repair ? "repairing" : "auditing"}
         : !frame.scanned     ? state::TaskStatus{K::Muted, "waiting"}
         : a.audited == 0     ? state::TaskStatus{K::Muted, "unaudited"}
         : a.bad              ? state::TaskStatus{K::Warn, std::to_string(a.bad) + " bad"}
                              : state::TaskStatus{K::Ready, "clean"};
}

void audit_card(const SyncFrame &frame, const AuditSum &a, const state::TaskStatus &st) {
  const app::SyncState &s = frame.state;
  const RunView &run = frame.run;
  static const std::string kTip = "远端 vs 本地冻结月: BigQuant 逐列指纹 · 巨潮每栏篇数\n逐表状态 <表>.json (逐月核对时刻 / 清点 + 不一致格原值)\n" +
                                  disk::path(disk::FundAudit).string();
  const char *note = run.audit_busy && !s.msg.empty() ? s.msg.c_str() : "远端 vs 本地冻结月";
  card_title("核对", st, note, run.audit_busy ? note : kTip.c_str());

  if (run.audit_busy && s.op == app::SyncOp::Audit) {
    if (kit::tone("停止核对", theme::kBad, ImVec2(btn_w(true), 0.0f)))
      frame.act = {Act::Cancel, {}};
  } else {
    ImGui::BeginDisabled(frame.disable_audit);
    if (kit::tone("全量核对", theme::kGrab, ImVec2(btn_w(false), 0.0f)))
      frame.act = {Act::AuditAll, {}};
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("全部表全部冻结月重核\n"
               "先逐月指纹扫描 (BigQuant: 行数 + 逐列内容; 巨潮: 每栏篇数), 不一致的月自动下钻定位到日\n"
               "各道并行 (道内多路, 表间轮转); 只报告不改盘; 开核先清空各表状态, 每单元核完即写回\n"
               "中断后用增量核对接着核\n"
               "单表核对见清单 \"操作\" 列; 同步 / 修复进行中 / 未开联网不可用");
    ImGui::SameLine();
    ImGui::BeginDisabled(frame.disable_audit || a.pend == 0);
    if (kit::tone("增量核对", theme::kGrab, ImVec2(btn_w(false), 0.0f)))
      frame.act = {Act::AuditIncr, {}};
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("增量: 跳过状态里已核的月, 只核新冻结 / 上次没跑完的\n"
               "待核\t%zu 表·月\n"
               "已核月的远端晚到回填测不出, 需要时用全量核对或单表核对",
               a.pend);
  }
  if (run.audit_busy) {
    ImGui::SameLine();
    const std::string o = run.total == 0 ? "规划中…" : base::strf("%s %s%s  %zu / %zu", s.op == app::SyncOp::Repair ? "修复" : "核对", s.table.empty() ? "全部表" : s.table.c_str(), s.incremental ? " (增量)" : "", run.done, run.total);
    progress_bar(run.done, run.total, o.c_str());
  }

  static constexpr const char *kKeys[6] = {"已核", "最近核对", "问题表", "本轮消耗", "修复共需", "全表重拉"};
  const bool spent = s.op != app::SyncOp::Sync && s.quota_start >= 0 && s.quota_weekly > 0;
  kv_grid("##audit_kv", kKeys, [&](int i) {
    if (!frame.scanned) {
      na();
      return;
    }
    switch (i) {
    case 0:
      ImGui::TextColored(a.audited_m >= a.frozen_m ? theme::kOk : theme::kWarn, "%zu / %zu 表·月", a.audited_m, a.frozen_m);
      break;
    case 1:
      a.updated.empty() ? na() : ImGui::TextUnformatted(a.updated.c_str());
      break;
    case 2:
      a.audited ? ImGui::TextColored(a.bad ? theme::kBad : theme::kOk, "%zu / %zu 表", a.bad, a.audited) : na();
      break;
    case 3:
      spent ? ImGui::Text("%s cells", base::count(static_cast<double>(s.quota_used - s.quota_start)).c_str()) : na();
      break;
    case 4:
      a.audited ? cells_text(a.repair, s.quota_weekly) : na();
      break;
    default:
      a.audited ? cells_text(a.full, s.quota_weekly) : na();
      break;
    }
  });
}

} // namespace

void sync_cards(const SyncFrame &frame, const state::TaskStatus &status) {
  kit::section("数据源", "BigQuant DAI · Tushare · 巨潮 · 新浪");
  if (ImGui::BeginTable("##cards", 2, ImGuiTableFlags_SizingStretchSame)) {
    ImGui::TableNextColumn();
    card("##sync_card", status.kind, [&] { sync_card(frame, status); });
    ImGui::TableNextColumn();
    const AuditSum a = frame.scanned ? audit_sum(frame.state) : AuditSum{};
    const state::TaskStatus ast = audit_status(frame, a);
    card("##audit_card", ast.kind, [&] { audit_card(frame, a, ast); });
    ImGui::EndTable();
  }
}

} // namespace data::gui::detail
