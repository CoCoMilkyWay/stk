#include "data/engine/orders/Day.hpp"
#include "data/gui/tab/encode/Common.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/base/time/Date.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <cassert>
#include <memory>
#include <vector>

namespace data::gui::detail {

namespace {

// archive 只有"整天没有归档"这一种原因; orders 的原因要从编码器写在
// 当天日文件头里的账目取. 一个开关, 两张表共用代码.
struct DateRow {
  base::Ymd date = 0;
  size_t expected = 0; // 当天本该有产物的资产数
  size_t missing = 0;  // 其中没有的 — 排序键
  size_t no_archive = 0;
  size_t corrupt = 0;
  size_t invalid = 0;
  size_t todo = 0;                     // 缺口里账目解释不掉的部分 = 还没编到
  const orders::DayRec *rec = nullptr; // 判据明细 (指进调用方持有的帧目录快照); 没编过这天就是 null
};

DateRow make_date_row(const orders::Catalog &orders, const asset::Asset &asset, size_t bidx, GapSource dim) {
  assert(asset.date_gaps.size() == asset.backtest.days.size() && bidx < asset.date_gaps.size() && "By Date: date_gaps 未与回测日历对齐");
  const base::Ymd date = asset.backtest.days[bidx].date;
  const asset::Asset::DateGap &gap = asset.date_gaps[bidx];
  DateRow row;
  row.date = date;
  row.expected = gap.expected;

  if (dim == GapSource::Archive) {
    row.missing = gap.archive_missing;
    return row;
  }

  row.missing = gap.orders_missing;
  row.no_archive = gap.archive_missing;
  if (const size_t didx = orders.day_idx(date); didx < orders.days.size()) {
    const orders::DayRec &rec = orders.recs[didx];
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
std::vector<DateColumnSpec> build_date_columns(const DateRows &view) {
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

void scan_dates(DateRows &view, const asset::Asset &asset, const orders::Catalog &orders, GapSource dim) {
  view.rows.clear();
  view.asset_days = 0;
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
    view.asset_days += row.missing;

    if (dim == GapSource::Archive)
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
}

} // namespace

void date_table(const char *table_id, const asset::Asset &asset, GapTable<DateRows> &table, GapSource dim, const char *what) {
  const std::shared_ptr<const orders::Catalog> orders = asset.catalog(); // 本帧同一份快照

  // 必须先于 BeginTable —— 列数是构造参数, 而哪些原因列存在要等视图建完才知道
  table.scan.update(asset.generation, [&](DateRows &view) { scan_dates(view, asset, *orders, dim); });
  const DateRows &view = table.scan.val;

  ImGui::Text("有缺口的日子:");
  ImGui::SameLine();
  if (view.rows.empty()) {
    ImGui::TextColored(kit::theme::kOk, "无 — 每个交易日在市资产都有%s", what);
    return;
  }
  ImGui::TextColored(kit::theme::kWarn, "%zu 天, %zu 资产日", view.rows.size(), view.asset_days);

  const std::vector<DateColumnSpec> columns = build_date_columns(view);
  const int n_columns = 2 + static_cast<int>(columns.size());

  if (!ImGui::BeginTable(table_id, n_columns,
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

  kit::head_row(n_columns, [&](int c) {
    return c == 0   ? kit::Head{"日期", "交易日 (YYYYMMDD)"}
           : c == 1 ? kit::Head{"缺口", "当天的缺口 / 当天本该有产物的资产数\n分母是已上市未退市、当日未停牌的资产 (北交所不计)"}
                    : kit::Head{columns[c - 2].abbr, columns[c - 2].desc};
  });

  // 只有日期与缺口两列可排, 排序不影响原因列。
  const auto &rows = sorted_rows(table, [&](size_t bidx, int col) {
    return col == 0 ? bidx : make_date_row(*orders, asset, bidx, dim).missing;
  });
  for (const size_t bidx : rows) {
    const DateRow row = make_date_row(*orders, asset, bidx, dim);

    ImGui::TableNextRow();
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(base::dense(row.date).c_str());

    ImGui::TableNextColumn();
    ImGui::TextColored(kit::theme::kWarn, "%zu / %zu", row.missing, row.expected);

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

} // namespace data::gui::detail
