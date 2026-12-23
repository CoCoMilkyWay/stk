// TabEncode — L2 归档 (CSV) → output/data/orders 编码面板
// 文件核查 ⇄ 修复 / 覆盖检查 / 编码 (worker 数可调)
#pragma once

#include "data/engine/archive/Check.hpp"
#include "lib/base/thread/Stage.hpp"
#include "shared/app/TaskStatus.hpp"
#include "shared/gui/table/Sort.hpp" // SheetSort

#include <cstdint>
#include <vector>

namespace data::app {
class DataHub;
} // namespace data::app

namespace data::asset {
struct Asset;
}

namespace data::gui {

// 两表共享扫描结果的口径, 行下标分别指向资产表 / 回测日历。
struct GapRows {
  std::vector<size_t> rows;
  size_t asset_days = 0;
};

// 日期表只列本批命中的原因, 列数须在 BeginTable 前确定。
struct DateRows : GapRows {
  // 出列的判据位 (data::orders::Check 的移位量). 固定的处置分类列不在此列.
  std::vector<size_t> check_columns;

  // 固定分类列出不出, 同样看这批日期里有没有发生过
  bool has_corrupt = false;
  bool has_invalid = false;
  bool has_no_archive = false;
  bool has_unaccounted = false;
};

template <class Rows>
struct GapTable {
  struct OrderKey {
    uint64_t gen;
    kit::SheetSort sort;
    bool operator==(const OrderKey &) const = default;
  };
  base::Stage<uint64_t, Rows> scan;
  base::Stage<OrderKey, std::vector<size_t>> order;
};

struct GapView {
  GapTable<GapRows> by_asset;
  GapTable<DateRows> by_date;
};

struct TabEncodeState {
  int workers = 0; // 0 = 本机逻辑核数
  bool skip_existing = true;
  bool show_missing_details = false;

  GapView archive, orders;

  // 编码弹窗态
  bool show_confirm_dlg = false;
  bool show_progress_fullscreen = false;
  bool skip_file_check_ack = false; // 未通过 File Check 时的"风险自负"确认

  // Encode 支持增量: 归档路径不存在时也能先编已有的部分, 慢慢补. "风险自负"确认解锁该前置条件.
  bool skip_archive_exists_ack = false;

  double start_time = 0.0; // 确认开跑时刻 (ImGui::GetTime), 全屏进度的耗时起点

  // 最近一次 File Check 结论 (ArchiveService 交接件, 本页帧首收)
  archive::check::Result file_check;
};

// Encode 状态标签 (左栏子行 / 状态头 / Coverage Check 共用): 取消 > 编码 > 扫描 > 覆盖结论
state::TaskStatus encode_status(const app::DataHub &hub);
void render_tab_encode(app::DataHub &hub, const asset::Asset &asset, TabEncodeState &ui);

} // namespace data::gui
