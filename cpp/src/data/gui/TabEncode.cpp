// Tab Encode — L2 逐笔编码: 归档核验 ⇄ 修复 / 逐笔覆盖 / 编码 (确认弹窗 + 全屏进度) / 资产覆盖 (按资产 · 按日期)
#include "data/gui/TabEncode.hpp"
#include "base/Exec.hpp"
#include "base/Format.hpp"
#include "data/app/ArchiveService.hpp"
#include "data/app/DataHub.hpp"
#include "data/app/EncodeService.hpp"
#include "data/app/ScanService.hpp"
#include "data/asset/Asset.hpp"
#include "imgui.h"
#include "kit/Kit.hpp"
#include "kit/Task.hpp"

#include <algorithm>
#include <cassert>
#include <string>
#include <utility>
#include <vector>

namespace data::gui {

namespace {

namespace theme = kit::theme;

// Board 列表头的说明: 板块表逐行 (名 + 代码前缀)
const std::string &board_tip() {
  static const std::string tip = [] {
    std::string s = "板块\n由代码前缀判定:";
    for (int b = rule::kBoardNone + 1; b < rule::kBoardCount; ++b)
      s += std::string("\n") + rule::kBoardDefs[b].name + " " + rule::kBoardDefs[b].pre;
    return s;
  }();
  return tip;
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

// Archives / Orders 两个页签走同一段渲染, 差别只在取哪一组计数.
struct MissingDim {
  size_t asset::Asset::AssetStats::*count;
  std::vector<base::Ymd> asset::Asset::AssetStats::*sample;
};
constexpr MissingDim kArchiveDim{&asset::Asset::AssetStats::archive_missing, &asset::Asset::AssetStats::archive_missing_sample};
constexpr MissingDim kOrderDim{&asset::Asset::AssetStats::orders_missing, &asset::Asset::AssetStats::orders_missing_sample};

// 重建表格视图: 只留该维度确有缺失的资产 (资产序), 再按表头排序重排.
void rebuild_table_view(AssetTableView &view, const asset::Asset &asset, const MissingDim &dim) {
  view.rows.clear();
  for (size_t id = 0; id < asset.asset_stats.size(); ++id) {
    if (asset.asset_stats[id].*(dim.count) > 0)
      view.rows.push_back(id);
  }
  sheet_order(view.rows, view.sort, [&](size_t id) -> kit::SheetKey {
    const asset::Item &item = asset.items[id];
    switch (view.sort.col) {
    case 0:
      return item.asset_code;
    case 1:
      return item.asset_name;
    case 2:
      return rule::board_of(item.asset_code);
    default:
      return asset.asset_stats[id].*(dim.count);
    }
  });
  view.built = true;
  view.generation = asset.generation;
}

// 视图过期 (统计代数 / 表头排序变了) 就重建
void sync_table_view(AssetTableView &view, const asset::Asset &asset, const MissingDim &dim) {
  const kit::SheetSort so = kit::sheet_sort();
  if (view.built && view.generation == asset.generation && view.sort == so)
    return;
  view.sort = so;
  rebuild_table_view(view, asset, dim);
}

// 两个页签共用的缺失表. what = "归档" / "逐笔", 只用于文案.
void render_missing_table(const char *table_id, const asset::Asset &asset, AssetTableView &view,
                          const MissingDim &dim, const char *what) {
  size_t assets_affected = 0;
  size_t asset_days_missing = 0;
  for (const auto &st : asset.asset_stats) {
    const size_t n = st.*(dim.count);
    if (n > 0) {
      assets_affected++;
      asset_days_missing += n;
    }
  }

  ImGui::Text("缺失:");
  ImGui::SameLine();
  if (assets_affected == 0) {
    ImGui::TextColored(theme::kOk, "无 — 在市资产的每个交易日都有%s", what);
    return;
  }
  ImGui::TextColored(theme::kWarn, "%zu 只资产, %zu 资产日", assets_affected, asset_days_missing);
  ImGui::TextDisabled("已上市、未停牌的交易日里没有%s的", what);

  ImGui::Spacing();

  if (ImGui::BeginTable(table_id, 5,
                        ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_ScrollY |
                            ImGuiTableFlags_Sortable | ImGuiTableFlags_SizingFixedFit |
                            ImGuiTableFlags_Resizable | ImGuiTableFlags_NoSavedSettings,
                        ImVec2(0, kit::em(25.0f)))) {
    ImGui::TableSetupColumn("资产");
    ImGui::TableSetupColumn("简称");
    ImGui::TableSetupColumn("板块");
    ImGui::TableSetupColumn("缺失", ImGuiTableColumnFlags_DefaultSort |
                                        ImGuiTableColumnFlags_PreferSortDescending);
    ImGui::TableSetupColumn("日期", ImGuiTableColumnFlags_NoSort | ImGuiTableColumnFlags_WidthStretch);
    ImGui::TableSetupScrollFreeze(1, 1);

    const kit::Head heads[] = {{"资产", "资产代码\n格式: 代码.交易所 (如 600000.SH)"},
                               {"简称", "公司简称\n来源: 基本面 (cn_stock_instruments); 查不到就留空"},
                               {"板块", board_tip().c_str()},
                               {"缺失", "回测区间内缺失的交易日数\n分母是该资产已上市未退市且未停牌的交易日"},
                               {"日期", "缺失日期 (只列前若干个)"}};
    kit::head_row(5, [&](int c) { return heads[c]; });

    sync_table_view(view, asset, dim);

    for (const size_t id : view.rows) {
      const asset::Item &item = asset.items[id];
      const asset::Asset::AssetStats &stats = asset.asset_stats[id];
      const size_t missing = stats.*(dim.count);
      const std::vector<base::Ymd> &sample = stats.*(dim.sample);

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::TextUnformatted(item.code_ex().c_str());

      ImGui::TableNextColumn();
      if (item.asset_name.empty())
        ImGui::TextDisabled("%s", base::kNa);
      else
        ImGui::TextUnformatted(item.asset_name.c_str());

      ImGui::TableNextColumn();
      ImGui::TextUnformatted(rule::kBoardDefs[rule::board_of(item.asset_code)].name);

      ImGui::TableNextColumn();
      ImGui::TextColored(theme::kWarn, "%zu / %zu", missing, stats.expected_days);

      ImGui::TableNextColumn();
      std::string dates;
      for (const base::Ymd d : sample) {
        if (!dates.empty())
          dates += "  ";
        dates += base::dense(d);
      }
      if (missing > sample.size())
        dates += "  另 " + std::to_string(missing - sample.size()) + " 天";
      ImGui::TextUnformatted(dates.c_str());
    }

    ImGui::EndTable();
  }
}

// ============================================================================
// By Date — 把同一批缺口按日期归堆
// ============================================================================
//
// 按资产看缺口, 一天集体出事会摊成几百行"各缺一天", 看不出那是同一件事.
// 按日期看就一目了然, 再把原因拆开就知道该去修归档还是去查源数据.

// archive 只有"整天没有归档"这一种原因; orders 的原因要从编码器写在
// 当天日文件头里的账目取. 一个开关, 两张表共用代码.
enum class DateDim { Archive,
                     Orders };

struct DateRow {
  base::Ymd date = 0;
  size_t expected = 0; // 当天本该有产物的资产数
  size_t missing = 0;  // 其中没有的 — 排序键
  size_t no_archive = 0;
  size_t corrupt = 0;
  size_t invalid = 0;
  size_t todo = 0;                        // 缺口里账目解释不掉的部分 = 还没编到
  const orders::DayRecord *rec = nullptr; // 判据明细 (指进调用方持有的帧目录快照); 没编过这天就是 null
};

DateRow make_date_row(const orders::Catalog &orders, const asset::Asset &asset, size_t bidx, DateDim dim) {
  assert(asset.date_gaps.size() == asset.backtest.days.size() && bidx < asset.date_gaps.size() && "By Date: date_gaps 未与回测日历对齐");
  const base::Ymd date = asset.backtest.days[bidx].date;
  const asset::Asset::DateGap &gap = asset.date_gaps[bidx];
  DateRow row;
  row.date = date;
  row.expected = gap.expected;

  if (dim == DateDim::Archive) {
    row.missing = gap.archive_missing;
    return row;
  }

  row.missing = gap.orders_missing;
  row.no_archive = gap.archive_missing;
  if (const size_t didx = orders.day_idx(date); didx < orders.days.size()) {
    const orders::DayRecord &rec = orders.records[didx];
    row.rec = &rec;
    row.corrupt = rec.count(orders::Outcome::Corrupt);
    row.invalid = rec.count(orders::Outcome::Invalid);
  }

  // 账目的分母是归档里有委托文件的资产, 缺口的分母是"已上市未退市未停牌非墓碑"
  // 的日历口径 — 两者不严格相等, 所以这里是相减兜底而不是精确配平. 减不掉的
  // 那部分就是"有源、没出错、只是还没编到". 墓碑不在缺口里, 不参与解释.
  const size_t explained =
      row.no_archive + row.corrupt + row.invalid;
  row.todo = row.missing > explained ? row.missing - explained : 0;
  return row;
}

// 一列 = 一个原因. field 非空就是固定分类列, 否则按 bit 取判据命中数.
struct DateColumnSpec {
  const char *abbr;
  const char *desc;
  size_t DateRow::*field;
  size_t bit;
};

size_t column_value(const DateRow &row, const DateColumnSpec &spec) {
  if (spec.field)
    return row.*(spec.field);
  return row.rec ? row.rec->checks[spec.bit] : 0;
}

// 原因列只给"这批日期里真发生过"的出列 — 判据有十几条, 一次扫描通常只命中
// 三四条, 全列出来表宽得没法看.
std::vector<DateColumnSpec> build_date_columns(const DateTableView &view) {
  std::vector<DateColumnSpec> columns;
  auto add = [&columns](bool present, const char *abbr, const char *desc,
                        size_t DateRow::*field) {
    if (present)
      columns.push_back({abbr, desc, field, 0});
  };

  add(view.has_no_archive, "no_arc", "归档里没有这一天\n整天无源可编, 得先把包下下来",
      &DateRow::no_archive);
  add(view.has_unaccounted, "todo", "有归档、编码器也没报错, 只是还没编到\n跑一遍增量即可补齐",
      &DateRow::todo);
  add(view.has_corrupt, "corrupt", "源 CSV 坏行, 或归档流中途断掉\n数据源侧的问题, 得修包",
      &DateRow::corrupt);
  add(view.has_invalid, "invalid", "准入校验未过的资产数\n右边各列是它按判据的拆解 (一个资产可命中多条)",
      &DateRow::invalid);

  for (const size_t bit : view.check_columns) {
    const orders::CheckMeta &meta = orders::check_meta(bit);
    columns.push_back({meta.abbr, meta.desc, nullptr, bit});
  }
  return columns;
}

void rebuild_date_view(DateTableView &view, const asset::Asset &asset, const orders::Catalog &orders, DateDim dim) {
  view.rows.clear();
  view.check_columns.clear();
  view.has_no_archive = false;
  view.has_unaccounted = false;
  view.has_corrupt = false;
  view.has_invalid = false;

  size_t check_totals[orders::kCheckBitCount] = {};

  for (size_t bidx = 0; bidx < asset.date_gaps.size(); ++bidx) {
    const DateRow row = make_date_row(orders, asset, bidx, dim);
    if (row.missing == 0)
      continue;
    view.rows.push_back(bidx); // 行序 = 日期序

    if (dim == DateDim::Archive)
      continue; // 只有"缺失"一种原因, 不出原因列

    view.has_no_archive |= row.no_archive > 0;
    view.has_unaccounted |= row.todo > 0;
    view.has_corrupt |= row.corrupt > 0;
    view.has_invalid |= row.invalid > 0;
    if (row.rec)
      for (size_t bit = 0; bit < orders::kCheckBitCount; ++bit)
        check_totals[bit] += row.rec->checks[bit];
  }

  for (size_t bit = 0; bit < orders::kCheckBitCount; ++bit)
    if (check_totals[bit] > 0)
      view.check_columns.push_back(bit);

  // 只有日期与缺口两列可排 —— 原因列是动态的, 列号跟判据对不上号
  sheet_order(view.rows, view.sort, [&](size_t bidx) { return view.sort.col == 0 ? bidx : make_date_row(orders, asset, bidx, dim).missing; });

  view.built = true;
  view.generation = asset.generation;
}

void sync_date_view(DateTableView &view, const asset::Asset &asset, const orders::Catalog &orders, DateDim dim) {
  if (!view.built || view.generation != asset.generation)
    rebuild_date_view(view, asset, orders, dim);
}

void render_date_table(const char *table_id, const asset::Asset &asset, DateTableView &view,
                       DateDim dim, const char *what) {
  const std::shared_ptr<const orders::Catalog> orders = asset.catalog(); // 本帧同一份快照

  // 必须先于 BeginTable —— 列数是构造参数, 而哪些原因列存在要等视图建完才知道
  sync_date_view(view, asset, *orders, dim);

  size_t asset_days = 0;
  for (const size_t bidx : view.rows)
    asset_days += make_date_row(*orders, asset, bidx, dim).missing;

  ImGui::Text("有缺口的日子:");
  ImGui::SameLine();
  if (view.rows.empty()) {
    ImGui::TextColored(theme::kOk, "无 — 每个交易日在市资产都有%s", what);
    return;
  }
  ImGui::TextColored(theme::kWarn, "%zu 天, %zu 资产日", view.rows.size(), asset_days);

  const std::vector<DateColumnSpec> columns = build_date_columns(view);
  const int column_count = 2 + static_cast<int>(columns.size());

  if (!ImGui::BeginTable(table_id, column_count,
                         ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_ScrollY |
                             ImGuiTableFlags_Sortable | ImGuiTableFlags_SizingFixedFit |
                             ImGuiTableFlags_Resizable | ImGuiTableFlags_NoSavedSettings,
                         ImVec2(0, kit::em(20.0f))))
    return;

  // 默认排序只给 缺口, 且降序 —— 出事最多的那天排最前. 两列都标 DefaultSort
  // 的话 ImGui 首帧会挑列号小的那个 (日期升序), 把默认顺序顶掉.
  ImGui::TableSetupColumn("日期", ImGuiTableColumnFlags_PreferSortAscending);
  ImGui::TableSetupColumn("缺口", ImGuiTableColumnFlags_DefaultSort |
                                      ImGuiTableColumnFlags_PreferSortDescending);
  for (const auto &spec : columns)
    ImGui::TableSetupColumn(spec.abbr, ImGuiTableColumnFlags_NoSort);
  ImGui::TableSetupScrollFreeze(1, 1);

  kit::head_row(column_count, [&](int c) {
    return c == 0   ? kit::Head{"日期", "交易日 (YYYYMMDD)"}
           : c == 1 ? kit::Head{"缺口", "当天的缺口 / 当天本该有产物的资产数\n分母是已上市未退市、当日未停牌的资产 (北交所不计)"}
                    : kit::Head{columns[c - 2].abbr, columns[c - 2].desc};
  });

  // 排序规则只能在表内部问到; 变了就打掉视图, 下一帧连行带列一起重建
  if (const kit::SheetSort so = kit::sheet_sort(); so != view.sort) {
    view.sort = so;
    view.built = false;
  }

  for (const size_t bidx : view.rows) {
    const DateRow row = make_date_row(*orders, asset, bidx, dim);

    ImGui::TableNextRow();
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(base::dense(row.date).c_str());

    ImGui::TableNextColumn();
    ImGui::TextColored(theme::kWarn, "%zu / %zu", row.missing, row.expected);

    for (const auto &spec : columns) {
      ImGui::TableNextColumn();
      const size_t value = column_value(row, spec);
      if (value == 0)
        ImGui::TextDisabled("%s", base::kNa);
      else
        ImGui::Text("%zu", value);
    }
  }

  ImGui::EndTable();
}

} // namespace

state::TaskStatus encode_status(const app::DataHub &sm, const app::EncodeService &encode_service, const app::ScanService &scan_service) {
  if (encode_service.cancelling())
    return {state::TaskStatus::Kind::Busy, "cancelling"};
  if (encode_service.busy())
    return state::progress_status(encode_service, "encoding");
  if (sm.encoding())
    return {state::TaskStatus::Kind::Busy, "encoding"};
  if (scan_service.busy())
    return state::progress_status(scan_service, "scanning");
  if (sm.scanning())
    return {state::TaskStatus::Kind::Busy, "scanning"};
  switch (sm.get_state().coverage.status) {
  case app::CoverageStatus::Unchecked:
    return {state::TaskStatus::Kind::Muted, "waiting"};
  case app::CoverageStatus::Pending:
    return {state::TaskStatus::Kind::Warn, "pending"};
  case app::CoverageStatus::Done:
    return {state::TaskStatus::Kind::Ready, "done"};
  case app::CoverageStatus::NoData:
    return {state::TaskStatus::Kind::Error, "no data"};
  }
  assert(false && "unknown CoverageStatus");
  return {};
}

void render_tab_encode(const app::DataHub &sm, app::EncodeService &encode_service, app::ArchiveService &file_check_service,
                       const app::ScanService &scan_service, TabEncodeState &state, asset::Asset &asset) {
  if (auto r = file_check_service.handoff.take())
    state.file_check = std::move(*r);

  // Auto-detect max cores on first run
  if (state.num_workers <= 0)
    state.num_workers = base::exec::hw();

  // 在飞 (请求发出到交接收下), 不是进度面忙: 刚确认开跑那几帧 worker 还没摘请求, 全屏进度不能因此关掉
  const bool is_running = sm.encoding();
  // 开跑须同步 / 扫描都不在飞 (编码读 asset_info / items / 回测日历), 且共享数据未冻结 (特征计算在读日文件)
  const bool start_blocked = !sm.can_encode();
  // 这两个按引用接 —— 里面的缺失日期/错误文件列表是几千条
  // std::string, 逐帧整份复制就是逐帧几千次分配
  const auto &check_result = sm.get_state().coverage;
  const auto &file_check_result = state.file_check;
  const bool file_check_running = file_check_service.busy();
  const bool file_repair_running = file_check_service.repairing();
  const size_t repairable = file_check_result.repairable();

  // ========================================================================
  // 归档核验 (格式 / 结构 / 完整性 ⇄ 重打包修复)
  // ========================================================================

  // 结论直接写进折叠头 —— 这一节是一次性动作, 平时不需要展开占地方
  std::string file_check_label = "归档核验  ·  ";
  if (file_repair_running)
    file_check_label += "修复中…";
  else if (file_check_running)
    file_check_label += "核验中…";
  else if (!file_check_result.ran)
    file_check_label += "未核验";
  else if (!file_check_result.dir_exists)
    file_check_label += "无归档目录 (沿用已有逐笔)";
  else if (!file_check_result.tools_ok)
    file_check_label += "缺命令 (unrar / 7z / rar)";
  else if (file_check_result.passed())
    file_check_label += "通过 — " + std::to_string(file_check_result.valid) + " 个归档";
  else
    file_check_label += "未通过";
  file_check_label += "###FileCheck";

  if (kit::fold(file_check_label.c_str())) {
    ImGui::Indent();

    if (file_check_running) {
      ImGui::TextDisabled("后台运行中, 进度见终端");
    } else if (!file_check_result.findings.empty()) {
      for (size_t i = 0; i < archive::check::kIssueCount; ++i) {
        const auto issue = static_cast<archive::check::Issue>(i);
        const archive::check::IssueMeta &m = archive::check::meta(issue);
        if (const size_t n = file_check_result.count(issue))
          ImGui::BulletText("%s: %zu (%s) — %s", m.name, n, m.desc, m.fix);
      }
      ImGui::TextDisabled("(详细错误见终端)");
    }

    ImGui::BeginDisabled(file_check_running);
    if (kit::primary(file_check_running && !file_repair_running ? "核验中…" : "核验", kit::btn_size()))
      file_check_service.request({app::ArchiveOp::Check, asset.archive.path, {}});
    ImGui::SameLine();
    ImGui::BeginDisabled(repairable == 0);
    const std::string repair_label = file_repair_running ? "修复中…" : "修复 " + std::to_string(repairable);
    if (kit::tone((repair_label + "###FileRepair").c_str(), theme::kWarn, kit::btn_size()))
      file_check_service.request({app::ArchiveOp::Repair, asset.archive.path, file_check_result.findings});
    ImGui::EndDisabled();
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("重打包 Container / Solid / Structure 类归档: 非固实 RAR, 原地原子替换, 修完自动重核");
    ImGui::SameLine();
    ImGui::TextDisabled("核验 ⇄ 修复 归档的格式、结构与完整性");

    ImGui::Unindent();
  }

  // ========================================================================
  // 逐笔覆盖
  // ========================================================================

  if (kit::fold("逐笔覆盖", ImGuiTreeNodeFlags_DefaultOpen)) {
    ImGui::Indent();

    // 状态一行说完, 解释挂在 hover 上 —— 这些说明每次都一样, 常驻会把
    // 下面的表挤下去
    const state::TaskStatus status = encode_status(sm, encode_service, scan_service);
    ImGui::TextColored(kit::status_color(status.kind), "%s", status.text.c_str());
    if (!sm.scanning() && !sm.encoding()) {
      const char *hint = "";
      switch (check_result.status) {
      case app::CoverageStatus::Unchecked:
        hint = "基本面同步后自动核覆盖";
        break;
      case app::CoverageStatus::Pending:
        hint = "有些天有归档但还没编码 — 跑一遍编码";
        break;
      case app::CoverageStatus::Done:
        hint = "有归档的天都已编码; 无归档的缺口编码补不了";
        break;
      case app::CoverageStatus::NoData:
        hint = check_result.error_message.c_str();
        break;
      }
      if (ImGui::IsItemHovered())
        kit::tip("%s", hint);

      if (check_result.status == app::CoverageStatus::NoData) {
        ImGui::SameLine();
        ImGui::TextColored(kit::status_color(status.kind), "— %s", check_result.error_message.c_str());
      }

      // orders 有缺的天就给覆盖进度与明细: 待编 (黄) 与无源缺口 (灰, 只提示)
      if (!check_result.pending.empty() || !check_result.gaps.empty()) {
        ImGui::SameLine(0.0f, kit::em(1.5f));
        ImGui::Text("已覆盖 %zu / %zu 天 (%.1f%%)",
                    check_result.orders_coverage,
                    check_result.required_dates,
                    100.0 * check_result.orders_coverage / check_result.required_dates);
        ImGui::SameLine(0.0f, kit::em(1.5f));
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "待编 %zu 天", check_result.pending.size());
        ImGui::SameLine(0.0f, kit::em(0.75f));
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Muted), "无源 %zu 天", check_result.gaps.size());

        ImGui::SameLine(0.0f, kit::em(1.5f));
        if (kit::toggle_button("日期", state.show_missing_details))
          state.show_missing_details = !state.show_missing_details;
        if (state.show_missing_details) {
          kit::begin_panel("MissingDates", kit::Tone::Mid, ImVec2(0, kit::em(6.0f)));
          for (const auto &date : check_result.pending)
            ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s  (待编)", base::dense(date).c_str());
          for (const auto &date : check_result.gaps)
            ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Muted), "%s  (无源)", base::dense(date).c_str());
          kit::end_panel();
        }
      }
    }

    ImGui::Unindent();
  }

  // ========================================================================
  // 编码 (参数 + 开始 / 停止)
  // ========================================================================

  if (kit::fold("编码", ImGuiTreeNodeFlags_DefaultOpen)) {
    ImGui::Indent();

    // 参数与启动挤在一行 — 平时只是看一眼, 不值得占三行
    const int max_workers = base::exec::hw();
    ImGui::SetNextItemWidth(kit::em(12.0f));
    ImGui::SliderInt("线程", &state.num_workers, 1, max_workers);
    if (ImGui::IsItemHovered())
      kit::tip("编码线程数\n上限 %d (本机逻辑核)", max_workers);

    ImGui::SameLine(0.0f, kit::em(1.0f));
    ImGui::Checkbox("跳过已编", &state.skip_existing);
    ImGui::SameLine(0.0f, kit::em(1.0f));

    if (is_running) {
      const bool cancelling = encode_service.cancelling();
      ImGui::BeginDisabled(cancelling);
      if (kit::tone(cancelling ? "停止中…" : "停止", theme::kBad, kit::btn_size()))
        encode_service.request_cancel();
      ImGui::EndDisabled();
      ImGui::SameLine();
      ImGui::TextColored(theme::kWarn, "编码中…");
    } else {
      // 归档核验不硬性挡住入口 — 未通过时在确认弹窗里要求"风险自负"勾选
      ImGui::BeginDisabled(start_blocked);
      if (kit::primary("开始", kit::btn_size())) {
        // 每次打开弹窗都要重新勾 —— 风险自负不跨会话累积
        state.skip_file_check_ack = false;
        state.skip_archive_exists_ack = false;
        state.show_confirm_dialog = true;
      }
      ImGui::EndDisabled();
      if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled) && start_blocked)
        kit::tip("基本面同步 / 覆盖扫描 / 特征计算进行中");

      ImGui::SameLine();
      if (!file_check_result.ran)
        ImGui::TextColored(theme::kWarn, "归档未核验");
      else if (!file_check_result.dir_exists)
        ImGui::TextColored(theme::kDim, "无归档");
      else if (!file_check_result.passed())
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

  // ========================================================================
  // 确认弹窗
  // ========================================================================

  if (state.show_confirm_dialog) {
    ImGui::OpenPopup("确认编码");
    ImVec2 center = ImGui::GetMainViewport()->GetCenter();
    ImGui::SetNextWindowPos(center, ImGuiCond_Appearing, ImVec2(0.5f, 0.5f));
    ImGui::SetNextWindowSize(ImVec2(kit::em(38.0f), 0.0f));
  }

  if (ImGui::BeginPopupModal("确认编码", &state.show_confirm_dialog, ImGuiWindowFlags_NoResize)) {
    ImGui::PushTextWrapPos(0.0f);
    ImGui::TextColored(theme::kWarn, "编码可能覆盖或损坏已有的库文件, 开始前最好把库备份到别处; 编码耗时很长, 请做好准备.");
    ImGui::PopTextWrapPos();

    // Encode 按天增量, 只编 archive 有的天 (无源缺口照常跳过) —— 两条
    // 硬性前置条件都留一个"风险自负"的旁路, 不是全有全无.
    bool can_encode = (asset.archive.exists || state.skip_archive_exists_ack) &&
                      (file_check_result.passed() || state.skip_file_check_ack);

    kit::section("前置条件");
    if (!file_check_result.ran) {
      render_prereq_row("归档核验", false, "未核验", &state.skip_file_check_ack, "风险自负##skip_fc");
    } else if (!file_check_result.dir_exists) {
      render_prereq_row("归档核验", true, "不适用 (无归档)", nullptr, nullptr);
    } else if (file_check_result.passed()) {
      render_prereq_row("归档核验", true, "通过", nullptr, nullptr);
    } else {
      const std::string failed = "未通过 (" + std::to_string(file_check_result.findings.size()) + " 项)";
      render_prereq_row("归档核验", false, failed.c_str(), &state.skip_file_check_ack, "风险自负##skip_fc");
    }
    render_prereq_row("归档路径", asset.archive.exists, asset.archive.exists ? "存在" : "不存在", &state.skip_archive_exists_ack, "风险自负##skip_archive_exists");
    if (!can_encode)
      ImGui::TextColored(theme::kBad, "前置条件未满足, 不能编码");

    kit::section("参数");
    ImGui::BulletText("线程: %d", state.num_workers);
    ImGui::BulletText("跳过已编: %s", state.skip_existing ? "是" : "否");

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
      state.show_confirm_dialog = false;
      state.show_progress_fullscreen = true;
      state.trigger_start = true; // 交 TaskData 发起编码
      state.start_time = ImGui::GetTime();
    }
    ImGui::EndDisabled();
    ImGui::SameLine();
    if (ImGui::Button("取消", kit::btn_size()))
      state.show_confirm_dialog = false;

    ImGui::EndPopup();
  }

  // ========================================================================
  // 全屏进度 (编码在飞时)
  // ========================================================================

  if (state.show_progress_fullscreen && is_running) {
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
      const double elapsed = ImGui::GetTime() - state.start_time;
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
      const bool cancelling = encode_service.cancelling();
      ImGui::BeginDisabled(cancelling);
      if (kit::tone(cancelling ? "停止中…" : "停止", theme::kBad, kit::btn_size()))
        encode_service.request_cancel();
      ImGui::EndDisabled();

      ImGui::End();
    }
  } else if (state.show_progress_fullscreen && !is_running && !state.trigger_start) {
    // 编码结束 (trigger 未消费 = 本帧刚确认, TaskData 在本帧末发请求): 收起全屏进度
    state.show_progress_fullscreen = false;
  }

  // 全屏进度时不画资产覆盖
  if (!state.show_progress_fullscreen) {

    // ========================================================================
    // 资产覆盖 (归档 / 逐笔 按资产 · 按日期)
    // ========================================================================

    if (kit::fold("资产覆盖", ImGuiTreeNodeFlags_DefaultOpen)) {
      ImGui::Indent();

      // 统计由扫描的覆盖统计一次算好 (见 ScanService::run)
      const bool stats_ready = asset.asset_stats.size() == asset.items.size() && !asset.items.empty();

      if (!stats_ready) {
        ImGui::TextDisabled("等扫描…");
      } else if (ImGui::BeginTabBar("AssetSummaryTabs", ImGuiTabBarFlags_None)) {

        // 分母都是回测区间内的交易日 (日历为准), 不是各自库扫出来的天数 ——
        // 后者做分母的话, 缺的那些天连同分母一起消失, 永远是 100%.
        const size_t required_days = asset.backtest.days.size();

        // 一个库的抬头: 库路径 · 回测区间 (覆盖天数) · 已扫区间 [lo, hi] (scanned = 规模串, 空 = 库不存在)
        const auto header = [&](const std::string &path, size_t days_in_backtest, const std::string &scanned, base::Ymd lo, base::Ymd hi) {
          ImGui::TextDisabled("库路径");
          ImGui::SameLine(kit::em(5.0f));
          ImGui::TextColored(theme::kSub, "%s", path.c_str());
          ImGui::TextDisabled("回测区间");
          ImGui::SameLine(kit::em(5.0f));
          if (required_days > 0)
            ImGui::TextColored(theme::kAcc, "%s ~ %s (%zu / %zu 交易日, %.1f%%)", base::dense(asset.backtest.start).c_str(), base::dense(asset.backtest.end).c_str(),
                               days_in_backtest, required_days, 100.0 * days_in_backtest / required_days);
          else
            ImGui::TextDisabled("未配置");
          if (scanned.empty())
            return;
          ImGui::TextDisabled("已扫区间");
          ImGui::SameLine(kit::em(5.0f));
          ImGui::TextColored(theme::kAcc, "%s ~ %s (%s)", base::dense(lo).c_str(), base::dense(hi).c_str(), scanned.c_str());
          ImGui::Separator();
        };

        if (ImGui::BeginTabItem("归档")) {
          const size_t archive_days_in_backtest = asset.backtest.count([](const asset::Asset::BacktestDay &d) { return d.archive; });
          header(asset.archive.path, archive_days_in_backtest,
                 asset.archive.exists ? base::strf("%zu 个文件, %.2f GB", asset.archive.total_files, asset.archive.total_size_gb) : std::string(), asset.archive.min_date, asset.archive.max_date);
          if (asset.archive.exists)
            render_missing_table("archive_missing_table", asset, state.archive_view, kArchiveDim, "归档");
          else
            ImGui::TextColored(theme::kDim, "没有归档库");
          ImGui::EndTabItem();
        }

        if (ImGui::BeginTabItem("逐笔")) {
          header(asset.orders.path, asset.orders.backtest_order_days,
                 asset.orders.exists ? base::strf("%zu 只资产, %.2f GB", asset.orders.encoded_assets, asset.orders.orders_size_gb) : std::string(), asset.orders.min_date, asset.orders.max_date);
          if (asset.orders.exists)
            render_missing_table("order_missing_table", asset, state.order_view, kOrderDim, "逐笔");
          else
            ImGui::TextColored(theme::kDim, "没有逐笔库");
          ImGui::EndTabItem();
        }

        // 按日期 — 同一批缺口按日期归堆, 再按原因拆开
        if (ImGui::BeginTabItem("按日期")) {
          if (kit::fold("逐笔"))
            render_date_table("order_date_table", asset, state.order_date_view, DateDim::Orders, "逐笔");
          if (kit::fold("归档"))
            render_date_table("archive_date_table", asset, state.archive_date_view, DateDim::Archive, "归档");
          ImGui::EndTabItem();
        }

        ImGui::EndTabBar();
      }

      ImGui::Unindent();
    }
  }
}

} // namespace data::gui
