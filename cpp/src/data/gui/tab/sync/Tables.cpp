#include "data/engine/fund/Spec.hpp"
#include "data/gui/tab/sync/Common.hpp"
#include "imgui_internal.h"
#include "lib/base/time/Date.hpp"
#include "market/engine/quote/base/Quote.hpp"
#include "market/engine/quote/base/Timing.hpp"
#include "shared/app/TaskStatus.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/theme/Theme.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <iterator>
#include <string>
#include <variant>

namespace data::gui::detail {

namespace {

// 占比 p [%] 的色: 0 = 好, < 10 = 提醒, 其余 = 坏
ImVec4 pct_color(double p) {
  return p == 0.0 ? theme::kOk : p < 10.0 ? theme::kWarn
                                          : theme::kBad;
}

// ---- 下: 表清单 ----

const char *fetch_name(const fund::Spec &s) {
  if (s.shape == fund::Shape::Daily)
    return "逐日";
  const bool month = s.shape == fund::Shape::Month;
  if (s.snap == fund::Snap::Day)
    return month ? "月初" : "快照";
  if (!month)
    return "整刷";
  if (fund::from<fund::Cn>(s))
    return "翻页";
  const auto *bq = std::get_if<fund::Bq>(&s.src);
  return bq && bq->prune == fund::Prune::Partition ? "分区" : "条件";
}

// 列: 名 · 读法 (表头悬停; 空 = 不悬停) · 组 (0 定义 / 1 落盘 / 2 核对 / 3 说明; 落盘与核对铺表头底色)
struct Col {
  const char *name, *tip;
  int group;
};
constexpr Col kCols[] = {
    {"表", "", 0},
    {"增量键", "因果安全可见日列\n水位按它记, 每轮只拉该列大于水位的新行", 0},
    {"抓法", "每轮怎么取\n分区\tdate 分区裁剪\n条件\tSQL WHERE 事件列\n月初\t窗口内最早一天\n快照\t窗口内最新交易日\n整刷\t无 date 全量\n"
             "逐日\t一交易日一文件 (分片 = 天数)\n翻页\t逐日全市场分页 (一次 ≤ 3000 条, 超了按板块 / 代码两端 / 公司批拆)\n轮询\t常驻定时拉",
     0},
    {"就绪", "服务端当日数据完整的时点\n00:00\t提前排程\n09:00\t真盘前\n10:00\t盘前\n20:00\t盘后批\n24:00\t次日\n实时\t常驻轮询", 0},
    {"分片", "本地分片数\n• 月表 = 月数, 逐日表 = 天数, _meta = 单文件", 1},
    {"最新分片", "最新一片的月 (月表) / 日 (逐日表)", 1},
    {"体积", "", 1},
    {"最后落盘", "", 1},
    {"已核月", "已核 / 冻结 月", 2},
    {"问题天数", "问题天数占比 · 任一不一致的日 / (本地天数 + 远端独有天数)", 2},
    {"行差", "行差占比 (按本地总行数) · 远端比本地多 (+, 晚到回填) / 少 (−, 删除)", 2},
    {"修复流量", "重拉不一致分片的 BigQuant cells · 占周配额\n• 1 cell / 条查询: 月表每差异月整月覆盖一条, 分钟线每差异日一条; 巨潮不计配额", 2},
    {"全表流量", "重拉全部已核月的 BigQuant cells · 占周配额", 2},
    {"操作", "单表核对 / 修复\n• 核对 = 先清空该表状态, 再核其全部冻结月 (月级扫描 + 日级定位); 不改盘\n"
             "• 修复 = 重拉不一致分片 → 复核这些月 → 重建 asset::Info; 不可取消\n• 同步 / 核对 / 修复进行中或未开联网不可用",
     2},
    {"内容", "", 3},
};
constexpr int kNCols = static_cast<int>(std::size(kCols)), kColOps = kNCols - 2;

ImU32 group_bg(int g) {
  return g == 1 ? ImGui::GetColorU32(ImVec4(0.30f, 0.55f, 1.00f, 0.14f)) : g == 2 ? ImGui::GetColorU32(ImVec4(0.70f, 0.45f, 1.00f, 0.14f))
                                                                                  : 0;
}

// 各组的表同一 ID → ImGui 联动列宽 (全页列对齐); fit = 本帧按内容重定列宽
constexpr ImGuiTableFlags kTableFlags = kit::kSheetFlags | ImGuiTableFlags_Resizable | ImGuiTableFlags_NoSavedSettings;
bool begin_table(bool fit) {
  if (!ImGui::BeginTable("##fund_tables", kNCols, kTableFlags))
    return false;
  for (const Col &c : kCols)
    ImGui::TableSetupColumn(c.name, c.group == 3 ? ImGuiTableColumnFlags_WidthStretch : ImGuiTableColumnFlags_None);
  if (fit) {
    ImGuiTable *table = ImGui::GetCurrentTable();
    assert(table);
    ImGui::TableSetColumnWidthAutoAll(table);
  }
  return true;
}

struct RowMeta {
  std::string name, vd, fetch, ready, desc;
  bool meta_single = false;
};

RowMeta meta_of(const fund::Spec &spec) {
  char ready[16];
  std::snprintf(ready, sizeof(ready), "%02d:00", spec.avail_hour);
  return {spec.name, spec.vd, fetch_name(spec), ready, spec.desc, spec.shape == fund::Shape::Meta};
}

void audit_cells(const std::string &name, const app::AuditStat &a, const SyncFrame &frame) {
  const app::SyncState &s = frame.state;
  ImGui::TableNextColumn();
  ImGui::TextColored(a.audited_months >= a.frozen_months ? theme::kOk : theme::kWarn, "%zu / %zu", a.audited_months, a.frozen_months);
  if (ImGui::IsItemHovered())
    kit::tip("已核 / 冻结 月\n最近核对\t%s", a.audited() ? a.updated.c_str() : base::kNa);
  if (a.audited()) {
    ImGui::TableNextColumn();
    kit::text_right(tpl_w(kTplPct), pct_color(a.bad_pct()), base::strf("%.2f%%", a.bad_pct()));
    ImGui::SameLine();
    ImGui::TextDisabled("%zu / %lld", a.bad_days, static_cast<long long>(a.local_days + a.remote_only_days));

    ImGui::TableNextColumn();
    kit::text_right(tpl_w(kTplPct), pct_color(a.row_pct()), base::strf("%.2f%%", a.row_pct()));
    if (a.added || a.removed) {
      ImGui::SameLine();
      ImGui::TextDisabled("+%s / −%s", base::count(static_cast<double>(a.added)).c_str(), base::count(static_cast<double>(a.removed)).c_str());
    }

    ImGui::TableNextColumn();
    cells_text(a.repair_cells, s.quota_weekly);
    ImGui::TableNextColumn();
    cells_text(a.full_cells, s.quota_weekly);
  }

  ImGui::TableSetColumnIndex(kColOps);
  if (frame.run.audit_busy && s.table == name) {
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "%s %zu / %zu", s.op == app::SyncOp::Repair ? "修复中" : "核对中", frame.run.done, frame.run.total);
    return;
  }
  ImGui::BeginDisabled(frame.disable_audit);
  if (kit::tone(("核对##" + name).c_str(), theme::kGrab, ImVec2(0, 0), true))
    frame.act = {Act::AuditOne, name};
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("先清空这张表的状态, 再核其全部冻结月 (月级扫描 + 日级定位); 不改盘\n"
             "中断后用增量核对接着核\n"
             "同步 / 核对 / 修复进行中或未开联网不可用");
  if (a.bad_months == 0)
    return;
  ImGui::SameLine();
  ImGui::BeginDisabled(frame.disable_audit);
  if (kit::tone(("修复##" + name).c_str(), theme::kWarn, ImVec2(0, 0), true))
    frame.act = {Act::RepairOne, name};
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("重拉不一致分片 (%zu 天, 涉及 %zu 月) → 复核这些月 → 重建 asset::Info\n"
             "不可取消; 同步 / 核对 / 修复进行中或未开联网不可用",
             a.bad_days, a.bad_months);
}

// 一行: stat 空 = 尚未扫描; audit 空 = 该表不参与核对 (核对组留空)
void table_row(const RowMeta &m, const app::TableStat *stat, bool busy, const app::AuditStat *audit, const SyncFrame &frame) {
  ImGui::TableNextRow();
  if (busy) {
    ImVec4 c = kit::status_color(state::TaskStatus::Kind::Busy);
    c.w = 0.25f;
    ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, ImGui::GetColorU32(c));
  }
  const bool present = stat && stat->present;

  ImGui::TableNextColumn();
  ImGui::TextColored(stat && !present ? theme::kBad : ink(), "%s", m.name.c_str());
  ImGui::TableNextColumn();
  m.vd.empty() ? na() : ImGui::TextUnformatted(m.vd.c_str());
  ImGui::TableNextColumn();
  ImGui::TextUnformatted(m.fetch.c_str());
  ImGui::TableNextColumn();
  ImGui::TextUnformatted(m.ready.c_str());

  ImGui::TableNextColumn();
  if (!stat)
    kit::text_right(tpl_w(kTplShards), dim(), "…");
  else if (!present)
    kit::text_right(tpl_w(kTplShards), theme::kBad, "缺");
  else if (m.meta_single)
    kit::text_right(tpl_w(kTplShards), dim(), "_meta");
  else
    kit::text_right(tpl_w(kTplShards), ink(), std::to_string(stat->shards));

  ImGui::TableNextColumn();
  const base::Ymd last = present ? stat->last_at : 0;
  last % 100 ? ImGui::TextUnformatted(base::dash(last).c_str())
  : last     ? ImGui::TextUnformatted(base::dash_ym(base::ym_of(last)).c_str())
             : na();

  ImGui::TableNextColumn();
  present ? kit::text_right(tpl_w(kTplBytes), ink(), base::bytes(static_cast<double>(stat->bytes))) : kit::text_right(tpl_w(kTplBytes), dim(), base::kNa);

  ImGui::TableNextColumn();
  present && !stat->mtime.empty() ? ImGui::TextUnformatted(stat->mtime.c_str()) : na();

  if (audit)
    audit_cells(m.name, *audit, frame);

  ImGui::TableSetColumnIndex(kNCols - 1);
  ImGui::TextDisabled("%s", m.desc.c_str());
}

// 组头 (各组同形): 状态竖条 · 名 · [状态] 本轮 @ 时刻 · 说明 (右对齐到行尾); x = [状态] 的起点 (各组上下对齐)
constexpr float kGroupIndentEm = 0.6f; // 竖条 + 间隔
void group_head(const char *name, float x, const state::TaskStatus &st, const std::string &round, const std::string &time, const char *note) {
  ImGui::Dummy(ImVec2(0.0f, em(0.4f)));
  const ImVec2 p = ImGui::GetCursorScreenPos();
  stripe(p, ImVec2(p.x + em(kStripeEm), p.y + ImGui::GetTextLineHeight()), st.kind);
  ImGui::SetCursorScreenPos(ImVec2(p.x + em(kGroupIndentEm), p.y));
  ImGui::TextColored(kit::theme::kAcc, "%s", name);
  ImGui::SameLine(x);
  chip(st);
  if (!round.empty()) {
    ImGui::SameLine();
    ImGui::TextDisabled("%s", round.c_str());
  }
  if (!time.empty()) {
    ImGui::SameLine();
    ImGui::TextDisabled("@ %s", time.c_str());
  }
  ImGui::SameLine();
  ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(em(2.0f), ImGui::GetContentRegionAvail().x - ImGui::CalcTextSize(note).x));
  ImGui::TextDisabled("%s", note);
}

void lane_group(const app::SyncState &state, fund::Lane l, float x) {
  const app::LaneStat &s = state.lanes[l];
  using K = state::TaskStatus::Kind;
  state::TaskStatus st;
  switch (s.run) {
  case app::LaneRun::Idle:
    break;
  case app::LaneRun::Queued:
    st = {K::Muted, "waiting"};
    break;
  case app::LaneRun::Syncing:
    st = {K::Busy, "syncing"};
    break;
  case app::LaneRun::Done:
    st = {K::Ready, "done"};
    break;
  case app::LaneRun::Cancelled:
    st = {K::Muted, "cancelled"};
    break;
  }
  std::string round;
  if (s.run != app::LaneRun::Idle)
    round = s.total == 0 ? "已到水位" : base::strf("%zu / %zu · %s 行", s.done, s.total, base::count(static_cast<double>(s.rows)).c_str());
  group_head(fund::kLaneDefs[l].name, x, st, round, s.time, fund::kLaneDefs[l].desc);
}

// 当日一路的定义 (A 股 ⇄ 外盘, 下标 = market::quote::RouteId): 组名 / 表行名 / K 补根的说法 / 表行说明 / 快照节拍 [s] (盘中 / 盘外未收完) + 节拍的余话
struct RouteDef {
  const char *group, *name, *fill, *desc;
  int tick, idle;
  const char *rest;
  std::string text() const {
    const std::string t = tick == idle ? std::to_string(tick) + "s" : "盘中 " + std::to_string(tick) + "s / 盘外未收完 " + std::to_string(idle) + "s";
    return std::string(desc) + "; 快照 " + t + " 一轮" + rest;
  }
};
constexpr RouteDef kRouteDefs[market::quote::kRoutes] = {
    {"新浪 A 股", "live", "分钟 K 补根", "当日分钟 K (快照合成 + 分钟 K 补根) + 五档, 只存行情日一天, output/data/quote/",
     market::quote::timing::kStockTick, market::quote::timing::kStockIdle, ", 收完即停到下一段开"},
    {"新浪 外盘", "foreign", "各级 K", "外盘各级 K (1 / 5 / 15 / 30 / 60 分钟 + 日 K), 一品种一级一文件, 只并不删, 末次取到记 seen.bin, output/data/foreign/",
     market::quote::timing::kForeignTick, market::quote::timing::kForeignTick, " (只取在市的); K 按时段表到点才取"},
};
constexpr const char *kRouteNote = "Market 任务起后常驻轮询; 不在更新内, 不参与核对";

void route_group(const RouteDef &d, const market::quote::RouteStatus *q, float x) {
  if (!q) {
    group_head(d.group, x, {}, "未起 (Market 任务首次打开才起)", "", kRouteNote);
    return;
  }
  const market::quote::RouteCell k = q->sum();
  const char *idle = nullptr; // K 不取的缘由 (A 股: 等快照 / 不补)
  for (const market::quote::RouteRow &w : q->rows)
    for (const market::quote::RouteCell &c : w.cells)
      idle = c.idle ? c.idle : idle;
  // 色同状态行的表: 红 = 停滞 / 失败, 紫 = 在取, 黄 = 缺, 绿 = 齐
  using K = state::TaskStatus::Kind;
  const state::TaskStatus st = q->stalled() ? state::TaskStatus{K::Error, "stalled"}
                               : k.fail     ? state::TaskStatus{K::Error, std::to_string(k.fail) + " failed"}
                               : k.busy()   ? state::TaskStatus{K::Busy, "syncing"}
                               : k.lack     ? state::TaskStatus{K::Warn, std::to_string(k.lack) + " gaps"}
                                            : state::TaskStatus{K::Ready, "live"};
  const std::string round = idle ? std::string("只快照 (") + d.fill + ": " + idle + ")"
                                 : (k.fail ? "失败 " + std::to_string(k.fail) + " · " : std::string()) + (k.lack ? "缺 " + std::to_string(k.lack) + " · " : std::string()) +
                                       std::to_string(k.got) + " / " + std::to_string(k.n) + " · " + d.fill;
  char time[32] = "";
  if (q->date)
    std::snprintf(time, sizeof(time), "%02d-%02d %s", q->date / 100 % 100, q->date % 100, base::hm(q->sec / 60).c_str());
  group_head(d.group, x, st, round, time, kRouteNote);
}

// 组头 [状态] 的起点: 竖条 + 各组名最宽 + 1 字
float group_x() {
  float w = 0.0f;
  for (const fund::LaneDef &d : fund::kLaneDefs)
    w = std::max(w, ImGui::CalcTextSize(d.name).x);
  for (const RouteDef &d : kRouteDefs)
    w = std::max(w, ImGui::CalcTextSize(d.group).x);
  return ImGui::GetCursorPosX() + em(kGroupIndentEm) + w + em(1.0f);
}

} // namespace

void sync_tables(const SyncFrame &frame, bool fit, const market::quote::PerRoute<market::quote::RouteStatus> *routes) {
  const app::SyncState &state = frame.state;
  const std::size_t listed = fund::kSpecs.size();
  std::size_t present = 0;
  std::uint64_t total_bytes = 0;
  if (frame.scanned) {
    for (const app::TableStat &t : state.tables)
      if (t.present) {
        ++present;
        total_bytes += t.bytes;
      }
    kit::section("表", base::strf("已落盘 %zu / %zu 表  ·  %s", present, listed, base::bytes(static_cast<double>(total_bytes)).c_str()).c_str());
  } else {
    kit::section("表", base::strf("在册 %zu 表  ·  落盘状态待首轮扫描", listed).c_str());
  }
  if (ImGui::IsItemHovered())
    kit::tip("output/data/fund/\n• 随每轮更新 / 修复重扫");

  if (begin_table(fit)) {
    kit::head_row(kNCols, [](int c) { return kit::Head{kCols[c].name, kCols[c].tip, group_bg(kCols[c].group)}; });
    ImGui::EndTable();
  }

  const float gx = group_x();
  const auto writing = [&](const std::string &name) {
    return std::ranges::any_of(state.lanes, [&](const app::LaneStat &l) { return l.run == app::LaneRun::Syncing && std::ranges::find(l.cur, name) != l.cur.end(); });
  };
  for (std::size_t k = 0; k < fund::kLanes; ++k) {
    const fund::Lane l = fund::Lane(k);
    lane_group(state, l, gx);
    if (!begin_table(fit))
      continue;
    for (std::size_t i = 0; i < fund::kSpecs.size(); ++i) {
      const fund::Spec &spec = fund::kSpecs[i];
      if (fund::lane_of(spec) != l)
        continue;
      const app::TableStat *st = frame.scanned ? &state.tables[i] : nullptr;
      table_row(meta_of(spec), st, writing(spec.name), st && fund::audited(spec) ? &st->audit : nullptr, frame);
    }
    ImGui::EndTable();
  }

  for (int r = 0; r < market::quote::kRoutes; ++r) {
    const RouteDef &d = kRouteDefs[r];
    const market::quote::RouteStatus *q = routes ? &(*routes)[r] : nullptr;
    route_group(d, q, gx);
    if (!begin_table(fit))
      continue;
    app::TableStat t;
    if (q && q->disk.bytes) {
      t.present = true;
      t.shards = q->disk.files;
      t.last_at = q->date;
      t.bytes = q->disk.bytes;
      t.mtime = q->disk.saved ? app::short_time(q->disk.saved) : "";
    }
    table_row({d.name, "", "轮询", "实时", d.text()}, q ? &t : nullptr, q && q->sum().busy(), nullptr, frame);
    ImGui::EndTable();
  }
}

} // namespace data::gui::detail
