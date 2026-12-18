// Tab Sync - 数据源 (BigQuant / Tushare / 巨潮 / 新浪) 状态、同步与远端核对入口
// 数据落地 = output/data/fundamental/{YYYY-MM, _meta}/<表>.parquet + YYYY-MM/<表>/YYYY-MM-DD.parquet (Daily)
//          + output/data/quote/live.bin + output/data/foreign/<级>/<码>.bin
//
// 版式: 上 = 一对同形的卡 Sync ⇄ Audit (标题 [状态] 注 · 操作行 = 按钮 + 进度条 · 3 × 2 读数), 下 = 表清单.
// 表清单一道一组 (fundamental::kLaneDef: BigQuant 日频 / BigQuant 分钟线 / Tushare / 巨潮资讯) + 新浪两路各一组 (A 股 ⇄ 外盘), 组头同形 = 名 [状态] 本轮 @ 时刻 · 说明;
//   各组的表同一 ID (ImGui 同 ID 的表联动列宽) → 全页列对齐, 表头只在最上一份, 按 定义 / 落盘 / 核对 分组铺底色, 列的读法挂在表头悬停
//   (各道 = SyncState::lanes: Update 各道并行 / 修复只走该表的道; 新浪当日两路 = 各一份 RouteStatus, 常驻轮询).
// 静态元描述取自 fundamental::SPECS, 动态状态取自与 SPECS 等长同序的 SyncState::tables (O(1) 对齐, 帧内零 IO).
#include "gui/data/TabSync.hpp"

#include "app/data/StateManager.hpp"
#include "app/data/SyncService.hpp"
#include "base/Date.hpp"
#include "base/Format.hpp"
#include "data/fundamental/Spec.hpp"
#include "disk/Disk.hpp"
#include "gui/kit/Columns.hpp"
#include "gui/kit/Kit.hpp"
#include "gui/kit/Task.hpp"
#include "imgui.h"
#include "imgui_internal.h"
#include "market/quote/ForeignRoute.hpp"
#include "market/quote/StockRoute.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <iterator>
#include <mutex>
#include <string>
#include <utility>
#include <variant>

namespace data::gui {

namespace {

namespace theme = kit::theme;

float em(float k) { return ImGui::GetFontSize() * k; }
ImVec4 ink() { return ImGui::GetStyleColorVec4(ImGuiCol_Text); }
ImVec4 dim() { return ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled); }
void na() { ImGui::TextDisabled("%s", base::kNa); }

enum class Act : std::uint8_t { None,
                                Update,
                                Cancel,
                                AuditAll,
                                AuditIncr,
                                AuditOne,
                                RepairOne };

struct PendingAct {
  Act kind = Act::None;
  std::string table;
};

struct RunView {
  bool sync_busy = false;  // Sync 在跑
  bool audit_busy = false; // Audit / Repair 在跑
  base::Phase phase = base::Phase::Idle;
  std::size_t done = 0;
  std::size_t total = 0;
};

// 一帧的画面上下文 (锁内取一次, 各段同读; act = 本帧点了什么, 锁外执行)
struct Ctx {
  const app::SyncState &state;
  RunView rv;
  bool scanned, disable_update, disable_audit;
  PendingAct &act;
};

// 全部已核表的合计 (Audit 卡的读数)
struct AuditSum {
  std::size_t pend = 0, audited = 0, bad = 0, audited_m = 0, frozen_m = 0;
  std::int64_t repair = 0, full = 0;
  std::string updated;
};

AuditSum audit_sum(const app::SyncState &state) {
  AuditSum s;
  for (std::size_t i = 0; i < fundamental::SPECS.size(); ++i) {
    if (!fundamental::audited(fundamental::SPECS[i]))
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

// ---- 小件 ----

// 右对齐到样板串 tpl 的字宽 (定宽: 列宽恒 = 内容, 不随上帧列宽回涨)
constexpr const char *kTplShards = "0000000", *kTplBytes = "0000.0MB", *kTplPct = "100.00%", *kTplCells = "000.0K";
void text_right(const char *tpl, const ImVec4 &col, const char *s) {
  ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.0f, ImGui::CalcTextSize(tpl).x - ImGui::CalcTextSize(s).x));
  ImGui::TextColored(col, "%s", s);
}

// 占比 p [%] 的色: 0 = 好, < 10 = 提醒, 其余 = 坏
ImVec4 pct_color(double p) {
  return p == 0.0 ? theme::kOk : p < 10.0 ? theme::kWarn
                                          : theme::kBad;
}

// 配额 cells 一格: 数 (右对齐) + 占周配额 (≥ 100% 坏, ≥ 30% 提醒); 0 = 不需
void cells_text(std::int64_t cells, std::int64_t weekly) {
  if (cells == 0) {
    text_right(kTplCells, dim(), base::kNa);
    return;
  }
  text_right(kTplCells, ink(), base::count(static_cast<double>(cells)).c_str());
  if (weekly <= 0)
    return;
  const double p = 100.0 * static_cast<double>(cells) / static_cast<double>(weekly);
  ImGui::SameLine();
  ImGui::TextColored(p >= 100.0 ? theme::kBad : p >= 30.0 ? theme::kWarn
                                                          : dim(),
                     "%5.1f%%", p);
}

// 状态标签 [text] (色只由 Kind 定; None = 灰 [-])
void chip(const state::TaskStatus &st) {
  if (st.kind == state::TaskStatus::Kind::None)
    ImGui::TextDisabled("[-]");
  else
    ImGui::TextColored(kit::StatusColor(st.kind), "[%s]", st.text.c_str());
}

// 状态的标记色 (None = 淡)
ImVec4 status_ink(state::TaskStatus::Kind k) { return k == state::TaskStatus::Kind::None ? theme::kDim : kit::StatusColor(k); }

// 状态竖条 (卡左缘 / 组头之前同一种标记): [a, b] 屏幕坐标, 不占位, 不受窗口内边距裁剪
constexpr float kStripeEm = 0.2f;
void stripe(ImVec2 a, ImVec2 b, state::TaskStatus::Kind k) {
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->PushClipRect(a, b, false);
  dl->AddRectFilled(a, b, ImGui::GetColorU32(status_ink(k)), em(0.1f));
  dl->PopClipRect();
}

// 进度条撑满本行余下 (色 = 进行中; total 0 = 不定进度)
void progress_bar(std::size_t done, std::size_t total, const char *overlay) {
  const float frac = total > 0 ? static_cast<float>(done) / static_cast<float>(total)
                               : -1.0f * static_cast<float>(ImGui::GetTime());
  ImVec4 c = kit::StatusColor(state::TaskStatus::Kind::Busy);
  c.w = 0.55f;
  ImGui::PushStyleColor(ImGuiCol_PlotHistogram, c);
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kHi);
  ImGui::ProgressBar(frac, ImVec2(-1.0f, 0.0f), overlay);
  ImGui::PopStyleColor(2);
}

// ---- 上: Sync ⇄ Audit 两张卡 ----

// 操作行的钮宽: 两卡同一把尺 (宽钮 = 最长的钮名; 窄钮两个并排恰等于一个宽钮 → 两卡的进度条同一起点)
float btn_w(bool wide) {
  const ImGuiStyle &st = ImGui::GetStyle();
  const float w = ImGui::CalcTextSize("Update (sync + rebuild)").x + 2.0f * st.FramePadding.x + em(1.0f);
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
  ImGui::TextColored(kit::kHead, "%s", name);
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

void sync_card(const Ctx &cx, const state::TaskStatus &status) {
  const app::SyncState &s = cx.state;
  const bool own = !s.message.empty() && !cx.rv.audit_busy; // message 此刻归 Sync (核对 / 修复时归 Audit 卡)
  const char *msg = own ? s.message.c_str() : "联网同步 → 重建 AssetInfo";
  card_title("Sync", status, msg, own ? msg : "");

  if (cx.rv.sync_busy) {
    if (kit::tone("Cancel sync", theme::kBad, ImVec2(btn_w(true), 0.0f)))
      cx.act = {Act::Cancel, {}};
    if (ImGui::IsItemHovered())
      kit::tip("当前查询跑完即停, 余下同步任务跳过, 照常重建 AssetInfo");
    ImGui::SameLine();
    progress_bar(cx.rv.done, cx.rv.total, PhaseName(cx.rv.phase));
  } else {
    ImGui::BeginDisabled(cx.disable_update);
    if (kit::tone("Update (sync + rebuild)", theme::kAcc, ImVec2(btn_w(true), 0.0f)))
      cx.act = {Act::Update, {}};
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("先齐交易日历, 再纯本地水位判定 → 各道并行 (道内多路) 流水同步 → 重建 AssetInfo\n"
               "已到水位时零网络, 秒级完成; 新浪当日不在其中 (Market 任务起后常驻轮询)");
  }

  static constexpr const char *kKeys[6] = {"资产", "交易日", "复权因子", "日历", "周配额", "上次构建"};
  const bool built = !s.last_update.empty();
  kv_grid("##sync_kv", kKeys, [&](int i) {
    switch (i) {
    case 0:
      built ? ImGui::Text("%s 只", base::thou(static_cast<double>(s.stock_count)).c_str()) : na();
      break;
    case 1:
      built ? ImGui::Text("%s 天", base::thou(static_cast<double>(s.trading_days_count)).c_str()) : na();
      break;
    case 2:
      built ? ImGui::Text("%s 只", base::thou(static_cast<double>(s.factor_stock_count)).c_str()) : na();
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

// Audit 卡的状态 (与 SyncStatus 对仗: 进行中 / 未扫 / 未核 / 有差异 / 一致)
state::TaskStatus audit_status(const Ctx &cx, const AuditSum &a) {
  using K = state::TaskStatus::Kind;
  return cx.rv.audit_busy ? state::TaskStatus{K::Busy, cx.state.op == app::SyncOp::Repair ? "repairing" : "auditing"}
         : !cx.scanned    ? state::TaskStatus{K::Muted, "waiting"}
         : a.audited == 0 ? state::TaskStatus{K::Muted, "unaudited"}
         : a.bad          ? state::TaskStatus{K::Warn, std::to_string(a.bad) + " bad"}
                          : state::TaskStatus{K::Ready, "clean"};
}

void audit_card(const Ctx &cx, const AuditSum &a, const state::TaskStatus &st) {
  const app::SyncState &s = cx.state;
  const RunView &rv = cx.rv;
  static const std::string kTip = "远端 vs 本地冻结月: BigQuant 逐列指纹 · 巨潮每栏篇数\n逐表状态 <表>.json (逐月核对时刻 / 清点 + 不一致格原值)\n" +
                                  disk::path(disk::FundAudit).string();
  const char *note = rv.audit_busy && !s.message.empty() ? s.message.c_str() : "远端 vs 本地冻结月";
  card_title("Audit", st, note, rv.audit_busy ? note : kTip.c_str());

  if (rv.audit_busy && s.op == app::SyncOp::Audit) {
    if (kit::tone("Cancel audit", theme::kBad, ImVec2(btn_w(true), 0.0f)))
      cx.act = {Act::Cancel, {}};
  } else {
    ImGui::BeginDisabled(cx.disable_audit);
    if (kit::tone("Audit all", theme::kGrab, ImVec2(btn_w(false), 0.0f)))
      cx.act = {Act::AuditAll, {}};
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("全部表全部冻结月重核\n"
               "先逐月指纹扫描 (BigQuant: 行数 + 逐列内容; 巨潮: 每栏篇数), 不一致的月自动下钻定位到日\n"
               "各道并行 (道内多路, 表间轮转); 只报告不改盘; 每单元覆盖该表状态文件里的月, 只留最新状态\n"
               "单表核对见清单 \"操作\" 列; 同步 / 修复进行中 / 未开联网不可用");
    ImGui::SameLine();
    ImGui::BeginDisabled(cx.disable_audit || a.pend == 0);
    if (kit::tone("Audit incr", theme::kGrab, ImVec2(btn_w(false), 0.0f)))
      cx.act = {Act::AuditIncr, {}};
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("增量: 跳过状态里已核的月, 只核新冻结 / 上次没跑完的\n"
               "待核\t%zu 表·月\n"
               "已核月的远端晚到回填测不出, 需要时用 Audit all 或单表 audit",
               a.pend);
  }
  if (rv.audit_busy) {
    ImGui::SameLine();
    const std::string o = rv.total == 0 ? "规划中 ..." : base::strf("%s %s%s  %zu / %zu", s.op == app::SyncOp::Repair ? "修复" : "核对", s.table.empty() ? "全部表" : s.table.c_str(), s.incremental ? " (增量)" : "", rv.done, rv.total);
    progress_bar(rv.done, rv.total, o.c_str());
  }

  static constexpr const char *kKeys[6] = {"已核", "最近核对", "问题表", "本轮消耗", "修复共需", "全表重拉"};
  const bool spent = s.op != app::SyncOp::Sync && s.quota_start >= 0 && s.quota_weekly > 0;
  kv_grid("##audit_kv", kKeys, [&](int i) {
    if (!cx.scanned) {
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

// ---- 下: 表清单 ----

const char *fetch_name(const fundamental::Spec &s) {
  if (s.shape == fundamental::Shape::Daily)
    return "逐日";
  const bool month = s.shape == fundamental::Shape::Month;
  if (s.snap == fundamental::Snap::Day)
    return month ? "月初" : "快照";
  if (!month)
    return "整刷";
  if (fundamental::from<fundamental::Cn>(s))
    return "翻页";
  const auto *bq = std::get_if<fundamental::Bq>(&s.src);
  return bq && bq->prune == fundamental::Prune::Partition ? "分区" : "条件";
}

// 列: 名 · 读法 (表头悬停; 空 = 不悬停) · 组 (0 定义 / 1 落盘 / 2 核对 / 3 说明; 落盘与核对铺表头底色)
struct Col {
  const char *name, *tip;
  int grp;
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
    {"操作", "单表核对 / 修复\n• audit = 只核该表全部冻结月 (月级扫描 + 日级定位), 覆盖该表状态; 不改盘\n"
             "• repair = 重拉不一致分片 → 复核这些月 → 重建 AssetInfo; 不可取消\n• 同步 / 核对 / 修复进行中或未开联网不可用",
     2},
    {"内容", "", 3},
};
constexpr int kNCols = static_cast<int>(std::size(kCols)), kColOps = kNCols - 2;

ImU32 grp_bg(int g) {
  return g == 1 ? ImGui::GetColorU32(ImVec4(0.30f, 0.55f, 1.00f, 0.14f)) : g == 2 ? ImGui::GetColorU32(ImVec4(0.70f, 0.45f, 1.00f, 0.14f))
                                                                                  : 0;
}

// 各组的表同一 ID → ImGui 联动列宽 (全页列对齐); fit = 本帧按内容重定列宽
constexpr ImGuiTableFlags kTableFlags = kit::kSheetFlags | ImGuiTableFlags_Resizable | ImGuiTableFlags_NoSavedSettings;
bool begin_table(bool fit) {
  if (!ImGui::BeginTable("##fund_tables", kNCols, kTableFlags))
    return false;
  for (const Col &c : kCols)
    ImGui::TableSetupColumn(c.name, c.grp == 3 ? ImGuiTableColumnFlags_WidthStretch : ImGuiTableColumnFlags_None);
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

RowMeta meta_of(const fundamental::Spec &spec) {
  char ready[16];
  std::snprintf(ready, sizeof(ready), "%02d:00", spec.avail_hour);
  return {spec.name, spec.vd, fetch_name(spec), ready, spec.desc, spec.shape == fundamental::Shape::Meta};
}

void audit_cells(const std::string &name, const app::AuditStat &a, const Ctx &cx) {
  const app::SyncState &s = cx.state;
  ImGui::TableNextColumn();
  ImGui::TextColored(a.audited_months >= a.frozen_months ? theme::kOk : theme::kWarn, "%zu / %zu", a.audited_months, a.frozen_months);
  if (ImGui::IsItemHovered())
    kit::tip("已核 / 冻结 月\n最近核对\t%s", a.audited() ? a.updated.c_str() : base::kNa);
  if (a.audited()) {
    ImGui::TableNextColumn();
    text_right(kTplPct, pct_color(a.bad_pct()), base::strf("%.2f%%", a.bad_pct()).c_str());
    ImGui::SameLine();
    ImGui::TextDisabled("%zu / %lld", a.bad_days, static_cast<long long>(a.local_days + a.remote_only_days));

    ImGui::TableNextColumn();
    text_right(kTplPct, pct_color(a.row_pct()), base::strf("%.2f%%", a.row_pct()).c_str());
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
  if (cx.rv.audit_busy && s.table == name) {
    ImGui::TextColored(kit::StatusColor(state::TaskStatus::Kind::Busy), "%s %zu / %zu", s.op == app::SyncOp::Repair ? "修复中" : "核对中", cx.rv.done, cx.rv.total);
    return;
  }
  ImGui::BeginDisabled(cx.disable_audit);
  if (kit::tone(("audit##" + name).c_str(), theme::kGrab, ImVec2(0, 0), true))
    cx.act = {Act::AuditOne, name};
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("只核这张表的全部冻结月 (月级扫描 + 日级定位), 覆盖该表状态; 不改盘\n"
             "同步 / 核对 / 修复进行中或未开联网不可用");
  if (a.bad_months == 0)
    return;
  ImGui::SameLine();
  ImGui::BeginDisabled(cx.disable_audit);
  if (kit::tone(("repair##" + name).c_str(), theme::kWarn, ImVec2(0, 0), true))
    cx.act = {Act::RepairOne, name};
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("重拉不一致分片 (%zu 天, 涉及 %zu 月) → 复核这些月 → 重建 AssetInfo\n"
             "不可取消; 同步 / 核对 / 修复进行中或未开联网不可用",
             a.bad_days, a.bad_months);
}

// 一行: stat 空 = 尚未扫描; audit 空 = 该表不参与核对 (核对组留空)
void table_row(const RowMeta &m, const app::TableStat *stat, bool busy, const app::AuditStat *audit, const Ctx &cx) {
  ImGui::TableNextRow();
  if (busy) {
    ImVec4 c = kit::StatusColor(state::TaskStatus::Kind::Busy);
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
    text_right(kTplShards, dim(), "...");
  else if (!present)
    text_right(kTplShards, theme::kBad, "missing");
  else if (m.meta_single)
    text_right(kTplShards, dim(), "_meta");
  else
    text_right(kTplShards, ink(), std::to_string(stat->shards).c_str());

  ImGui::TableNextColumn();
  const base::Ymd last = present ? stat->last_at : 0;
  last % 100 ? ImGui::TextUnformatted(base::dash(last).c_str())
  : last     ? ImGui::TextUnformatted(base::dash_ym(base::ym_of(last)).c_str())
             : na();

  ImGui::TableNextColumn();
  present ? text_right(kTplBytes, ink(), base::bytes(static_cast<double>(stat->bytes)).c_str()) : text_right(kTplBytes, dim(), base::kNa);

  ImGui::TableNextColumn();
  present && !stat->mtime.empty() ? ImGui::TextUnformatted(stat->mtime.c_str()) : na();

  if (audit)
    audit_cells(m.name, *audit, cx);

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
  ImGui::TextColored(kit::kHead, "%s", name);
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

void lane_group(const app::SyncState &state, fundamental::Lane l, float x) {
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
    round = s.total == 0 ? "已到水位" : base::strf("%zu / %zu · %s rows", s.done, s.total, base::count(static_cast<double>(s.rows)).c_str());
  group_head(fundamental::kLaneDef[l].name, x, st, round, s.time, fundamental::kLaneDef[l].desc);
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
     market::quote::StockRoute::kTick, market::quote::StockRoute::kIdleTick, ", 收完即停到下一段开"},
    {"新浪 外盘", "foreign", "各级 K", "外盘各级 K (1 / 5 / 15 / 30 / 60 分钟 + 日 K), 一品种一级一文件, 只并不删, 末次取到记 seen.bin, output/data/foreign/",
     market::quote::ForeignRoute::kTick, market::quote::ForeignRoute::kTick, " (只取在市的); K 按时段表到点才取"},
};
constexpr const char *kRouteNote = "Market 任务起后常驻轮询; 不在 Update 内, 不参与 Audit";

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
  for (const fundamental::LaneDef &d : fundamental::kLaneDef)
    w = std::max(w, ImGui::CalcTextSize(d.name).x);
  for (const RouteDef &d : kRouteDefs)
    w = std::max(w, ImGui::CalcTextSize(d.group).x);
  return ImGui::GetCursorPosX() + em(kGroupIndentEm) + w + em(1.0f);
}

} // namespace

state::TaskStatus SyncStatus(const app::StateManager &sm, const app::SyncService &sync_service) {
  if (sync_service.busy()) {
    app::SyncOp op = app::SyncOp::Sync;
    {
      std::lock_guard lk(sync_service.mutex);
      op = sync_service.state.op;
    }
    return state::ProgressStatus(sync_service, op == app::SyncOp::Audit ? "auditing" : op == app::SyncOp::Repair ? "repairing"
                                                                                                                 : "syncing");
  }
  if (sm.syncing())
    return {state::TaskStatus::Kind::Busy, "syncing"};
  if (sm.get_state().asset_info_ready)
    return {state::TaskStatus::Kind::Ready, "done"};
  if (sm.get_state().sync_taken)
    return {state::TaskStatus::Kind::Error, "failed"};
  return {state::TaskStatus::Kind::Muted, "waiting"};
}

void RenderTabSync(
    app::StateManager &sm,
    app::SyncService &sync_service,
    const market::quote::PerRoute<market::quote::RouteStatus> *routes,
    SyncTabState &ui) {
  const state::TaskStatus status = SyncStatus(sm, sync_service);
  PendingAct act;

  {
    std::lock_guard lk(sync_service.mutex);
    const app::SyncState &state = sync_service.state;
    const bool busy = sync_service.busy();
    const Ctx cx{
        state,
        {
            busy && state.op == app::SyncOp::Sync,
            busy && state.op != app::SyncOp::Sync,
            sync_service.phase.load(std::memory_order_acquire),
            sync_service.done.load(std::memory_order_relaxed),
            sync_service.total.load(std::memory_order_relaxed),
        },
        state.tables.size() == fundamental::SPECS.size(),
        !sm.can_sync(),
        !sm.can_audit(),
        act,
    };

    kit::section("Data Sources", "BigQuant DAI · Tushare · 巨潮 · 新浪");
    if (ImGui::BeginTable("##cards", 2, ImGuiTableFlags_SizingStretchSame)) {
      ImGui::TableNextColumn();
      card("##sync_card", status.kind, [&] { sync_card(cx, status); });
      ImGui::TableNextColumn();
      const AuditSum a = cx.scanned ? audit_sum(state) : AuditSum{};
      const state::TaskStatus ast = audit_status(cx, a);
      card("##audit_card", ast.kind, [&] { audit_card(cx, a, ast); });
      ImGui::EndTable();
    }

    {
      const std::uint64_t ep = sync_service.epoch.load(std::memory_order_acquire);
      const double now = ImGui::GetTime();
      if (ui.fit_epoch != ep && (now - ui.fit_last_time >= 0.5 || !busy)) {
        ui.fit_epoch = ep;
        ui.fit_last_time = now;
        ui.fit_frames = 2;
      }
    }
    const bool fit = ui.fit_frames > 0;
    if (fit)
      --ui.fit_frames;

    const std::size_t listed = fundamental::SPECS.size();
    std::size_t present = 0;
    std::uint64_t total_bytes = 0;
    if (cx.scanned) {
      for (const app::TableStat &t : state.tables)
        if (t.present) {
          ++present;
          total_bytes += t.bytes;
        }
      kit::section("Tables", base::strf("已落盘 %zu / %zu 表  ·  %s", present, listed, base::bytes(static_cast<double>(total_bytes)).c_str()).c_str());
    } else {
      kit::section("Tables", base::strf("在册 %zu 表  ·  落盘状态待首轮扫描", listed).c_str());
    }
    if (ImGui::IsItemHovered())
      kit::tip("output/data/fundamental/\n• 随每轮 Update / Repair 重扫");

    if (begin_table(fit)) {
      kit::head_row(kNCols, [](int c) { return kit::Head{kCols[c].name, kCols[c].tip, grp_bg(kCols[c].grp)}; });
      ImGui::EndTable();
    }

    const float gx = group_x();
    const auto writing = [&](const std::string &name) {
      return std::ranges::any_of(state.lanes, [&](const app::LaneStat &l) { return l.run == app::LaneRun::Syncing && std::ranges::find(l.current, name) != l.current.end(); });
    };
    for (std::size_t k = 0; k < fundamental::kLanes; ++k) {
      const fundamental::Lane l = fundamental::Lane(k);
      lane_group(state, l, gx);
      if (!begin_table(fit))
        continue;
      for (std::size_t i = 0; i < fundamental::SPECS.size(); ++i) {
        const fundamental::Spec &spec = fundamental::SPECS[i];
        if (fundamental::lane_of(spec) != l)
          continue;
        const app::TableStat *st = cx.scanned ? &state.tables[i] : nullptr;
        table_row(meta_of(spec), st, writing(spec.name), st && fundamental::audited(spec) ? &st->audit : nullptr, cx);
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
      table_row({d.name, "", "轮询", "实时", d.text()}, q ? &t : nullptr, q && q->sum().busy(), nullptr, cx);
      ImGui::EndTable();
    }
  }

  switch (act.kind) {
  case Act::None:
    break;
  case Act::Cancel:
    sync_service.RequestCancel();
    break;
  case Act::Update:
    if (sm.can_sync())
      sm.refresh();
    break;
  case Act::AuditAll:
    if (sm.can_audit())
      sm.audit({}, false);
    break;
  case Act::AuditIncr:
    if (sm.can_audit())
      sm.audit({}, true);
    break;
  case Act::AuditOne:
    if (sm.can_audit())
      sm.audit(std::move(act.table), false);
    break;
  case Act::RepairOne:
    if (sm.can_audit())
      sm.repair(std::move(act.table));
    break;
  }
}

} // namespace data::gui
